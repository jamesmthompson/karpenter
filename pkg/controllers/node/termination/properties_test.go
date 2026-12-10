/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package termination_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Termination properties", func() {
	var node *corev1.Node
	var nodeClaim *v1.NodeClaim
	var nodePool *v1.NodePool

	BeforeEach(func() {
		env.Clock.SetTime(time.Now())
		cloudProvider.Reset()
		recorder.Reset()
		*queue = lo.FromPtr(terminator.NewQueue(env.Clock, env.Client, recorder))
		nodePool = test.NodePool()
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Finalizers: []string{v1.TerminationFinalizer}}})
		node.Labels[v1.NodePoolLabelKey] = nodePool.Name
		cloudProvider.CreatedNodeClaims[node.Spec.ProviderID] = nodeClaim
	})

	AfterEach(func() {
		ExpectCleanedUp(ctx, env.Client)
		termination.NodesDrainedTotal.Reset()
	})

	nodeEvents := func(reason string) []events.Event {
		return lo.Filter(recorder.Events(), func(e events.Event, _ int) bool {
			_, isNode := e.InvolvedObject.(*corev1.Node)
			return isNode && e.Reason == reason
		})
	}
	reconcileNode := func() time.Duration {
		GinkgoHelper()
		return ExpectObjectReconciled(ctx, env.Client, terminationController, node).RequeueAfter
	}
	deleteNode := func() {
		GinkgoHelper()
		Expect(env.Client.Delete(ctx, node)).To(Succeed())
		node = ExpectNodeExists(ctx, env.Client, node.Name)
	}
	boundPod := func(opts ...test.PodOptions) *corev1.Pod {
		return test.Pod(append([]test.PodOptions{{
			NodeName:   node.Name,
			ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs},
			Phase:      corev1.PodRunning,
		}}, opts...)...)
	}

	Context("Requeue periods", func() {
		It("requeues after 1s while the drain waits out MinDrainTime", Label("P5.15"), func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			deleteNode()
			Expect(reconcileNode()).To(Equal(time.Second))
			env.Clock.Step(termination.MinDrainTime / 2)
			Expect(reconcileNode()).To(Equal(time.Second))
		})

		It("requeues after 1s and publishes FailedDraining on the node while pods remain to be evicted", Label("P5.15", "P0.23"), func() {
			labels := map[string]string{test.RandomName(): test.RandomName()}
			pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: labels, MaxUnavailable: &intstr.IntOrString{IntVal: 0}})
			pod := boundPod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: labels, OwnerReferences: defaultOwnerRefs}})
			ExpectApplied(ctx, env.Client, node, nodeClaim, pod, pdb)
			deleteNode()
			for range 3 {
				Expect(reconcileNode()).To(Equal(time.Second))
				ExpectObjectReconciled(ctx, env.Client, queue, pod)
				env.Clock.Step(termination.MinDrainTime)
			}
			Expect(nodeEvents(events.FailedDraining)).ToNot(BeEmpty())
			Expect(nodeEvents(events.FailedDraining)[0].Type).To(Equal(corev1.EventTypeWarning))
			ExpectNodeExists(ctx, env.Client, node.Name)
		})

		It("requeues after 1s and publishes AwaitingVolumeDetachment on the node while volumes stay attached", Label("P5.15", "P0.23"), func() {
			va := test.VolumeAttachment(test.VolumeAttachmentOptions{NodeName: node.Name, VolumeName: "foo"})
			ExpectApplied(ctx, env.Client, node, nodeClaim, nodePool, va)
			deleteNode()
			Expect(reconcileNode()).To(Equal(time.Second))
			env.Clock.Step(2 * termination.MinDrainTime)
			for range 3 {
				Expect(reconcileNode()).To(Equal(time.Second))
				env.Clock.Step(time.Hour)
			}
			awaiting := nodeEvents("AwaitingVolumeDetachment")
			Expect(awaiting).ToNot(BeEmpty())
			Expect(awaiting[0].Message).To(ContainSubstring(va.Name))
			Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().Get(v1.ConditionTypeVolumesDetached).Reason).To(Equal("AwaitingVolumeDetachment"))
		})

		It("requeues after 5s while the instance terminates", Label("P5.15"), func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			deleteNode()
			Expect(reconcileNode()).To(Equal(time.Second))
			env.Clock.Step(2 * termination.MinDrainTime)
			// The instance still exists when it is asked to terminate.
			Expect(reconcileNode()).To(Equal(5 * time.Second))
			Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().Get(v1.ConditionTypeInstanceTerminating).IsTrue()).To(BeTrue())
			// Once the cloud provider reports it gone, the finalizer comes off.
			Expect(reconcileNode()).To(BeZero())
			ExpectNotFound(ctx, env.Client, node)
		})
	})

	It("publishes TerminationGracePeriodExpiring on the node when its NodeClaim has a termination deadline", Label("P0.23"), func() {
		deadline := env.Clock.Now().Add(time.Hour).Format(time.RFC3339)
		nodeClaim.Annotations = map[string]string{v1.NodeClaimTerminationTimestampAnnotationKey: deadline}
		ExpectApplied(ctx, env.Client, node, nodeClaim)
		deleteNode()
		reconcileNode()
		expiring := nodeEvents(events.TerminationGracePeriodExpiring)
		Expect(expiring).To(HaveLen(1))
		Expect(expiring[0].Type).To(Equal(corev1.EventTypeWarning))
		Expect(expiring[0].Message).To(Equal("All pods will be deleted by " + deadline))
	})

	It("never deletes a node holding an active do-not-disrupt pod when there is no termination deadline, however far the clock moves", Label("P3.31"), func() {
		Expect(nodeClaim.Spec.TerminationGracePeriod).To(BeNil())
		pod := boundPod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{
			OwnerReferences: defaultOwnerRefs,
			Annotations:     map[string]string{v1.DoNotDisruptAnnotationKey: "true"},
		}})
		ExpectApplied(ctx, env.Client, node, nodeClaim, pod)
		deleteNode()
		for range 30 {
			Expect(reconcileNode()).To(Equal(time.Second))
			if queue.Has(pod) {
				ExpectObjectReconciled(ctx, env.Client, queue, pod)
			}
			env.Clock.Step(24 * time.Hour)
		}
		Expect(queue.Has(pod)).To(BeTrue())
		Expect(ExpectExists(ctx, env.Client, pod).DeletionTimestamp.IsZero()).To(BeTrue())
		node = ExpectNodeExists(ctx, env.Client, node.Name)
		Expect(controllerutil.ContainsFinalizer(node, v1.TerminationFinalizer)).To(BeTrue())
		_, hasDeadline := ExpectExists(ctx, env.Client, nodeClaim).Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]
		Expect(hasDeadline).To(BeFalse())
	})

	It("doesn't wait MinDrainTime again when the NodeClaim is already Drained=True", Label("P3.36"), func() {
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrained)
		ExpectApplied(ctx, env.Client, node, nodeClaim)
		Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().IsTrue(v1.ConditionTypeDrained)).To(BeTrue())
		deleteNode()
		// With no clock step, the first reconcile goes past the drain straight to instance termination.
		Expect(reconcileNode()).To(Equal(5 * time.Second))
		Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().IsTrue(v1.ConditionTypeInstanceTerminating)).To(BeTrue())
		Expect(reconcileNode()).To(BeZero())
		ExpectNotFound(ctx, env.Client, node)
	})
})
