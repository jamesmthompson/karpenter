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

package provisioning_test

import (
	"context"
	"fmt"
	"os"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/dynamicresources/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
	"sigs.k8s.io/karpenter/pkg/state/prediction"
	"sigs.k8s.io/karpenter/pkg/state/virtualpods"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// propProvisioner is a provisioner of its own, with its own batcher clock and an event recorder that dedupes as the
// operator's does, wired to a planner as the operator wires it.
type propProvisioner struct {
	prov   *provisioning.Provisioner
	clk    *clocktesting.FakeClock
	events *record.FakeRecorder
}

func newPropProvisioner(kubeClient client.Client, opts planner.Options) *propProvisioner {
	clk := clocktesting.NewFakeClock(time.Now())
	fr := record.NewFakeRecorder(1000)
	recorder := events.NewRecorder(fr)
	p := provisioning.NewProvisioner(kubeClient, recorder, cloudProvider, cluster, clk, deviceallocation.NewController(env.Client),
		virtualpods.NewVirtualPodCache(env.Client), prediction.NewStore(env.Client))
	queue := disruption.NewQueue(env.Client, recorder, cluster, clk, p, nodepoolbackoff.NewState(clk),
		terminator.NewTerminator(clk, env.Client, terminator.NewQueue(clk, env.Client, recorder), recorder), cloudProvider)
	planner.New(clk, env.Client, cluster, p, cloudProvider, recorder, queue, cost.NewClusterCost(ctx, cloudProvider, env.Client), opts).Install(ctx)
	return &propProvisioner{prov: p, clk: clk, events: fr}
}

// runBatch runs one provisioner reconcile, stepping the batcher's clock until it returns. If nothing triggered the
// batcher, the reconcile returns once the 1s trigger wait passes, without simulating.
func (pp *propProvisioner) runBatch() {
	GinkgoHelper()
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		ExpectSingletonReconciled(ctx, pp.prov)
	}()
	Eventually(func() bool {
		pp.clk.Step(11 * time.Second)
		select {
		case <-done:
			return true
		default:
			return false
		}
	}).WithTimeout(30 * time.Second).WithPolling(10 * time.Millisecond).Should(BeTrue())
}

// drainEvents drains the recorder and returns the events published since the last drain.
func (pp *propProvisioner) drainEvents() []string {
	var res []string
	for {
		select {
		case e := <-pp.events.Events:
			res = append(res, e)
		default:
			return res
		}
	}
}

func withReason(evts []string, reason string) []string {
	return lo.Filter(evts, func(e string, _ int) bool { return strings.Contains(e, " "+reason+" ") })
}

func nodeClaimsFor(pods ...*corev1.Pod) []*v1.NodeClaim {
	GinkgoHelper()
	keys := lo.Map(pods, func(p *corev1.Pod, _ int) types.NamespacedName { return client.ObjectKeyFromObject(p) })
	var res []*v1.NodeClaim
	for _, nc := range ExpectNodeClaims(ctx, env.Client) {
		for _, p := range cluster.PodsMappedToNodeClaim(nc.Name) {
			if lo.Contains(keys, p) {
				res = append(res, nc)
				break
			}
		}
	}
	return res
}

// failingStorageClassClient fails the Get of the named StorageClass when it comes from the volume topology lookup,
// and passes every other read through, so validation of the same StorageClass succeeds.
type failingStorageClassClient struct {
	client.Client
	name string
}

func (c *failingStorageClassClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*storagev1.StorageClass); ok && key.Name == c.name && strings.Contains(string(debug.Stack()), "getStorageClassRequirements") {
		return fmt.Errorf("injected storage class lookup failure")
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

var _ = Describe("Provisioning properties", func() {
	var pp *propProvisioner
	var nodePool *v1.NodePool

	BeforeEach(func() {
		pp = newPropProvisioner(env.Client, planner.DefaultOptions())
		nodePool = test.NodePool()
		ExpectApplied(ctx, env.Client, nodePool)
	})

	Context("Pod trigger", func() {
		var podController *provisioning.PodController
		var witness *corev1.Pod

		BeforeEach(func() {
			podController = provisioning.NewPodController(env.Client, pp.prov, cluster)
			// The witness is pending but never reconciled by the pod controller: it gets a NodeClaim only if
			// something else triggers a batch.
			witness = test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, witness)
		})

		It("triggers a batch and requeues every 10s for a pod kube-scheduler marked unschedulable", Label("P1.1"), func() {
			pod := test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, pod)
			Expect(ExpectObjectReconciled(ctx, env.Client, podController, pod).RequeueAfter).To(Equal(10 * time.Second))
			pp.runBatch()
			Expect(ExpectNodeClaims(ctx, env.Client)).ToNot(BeEmpty())
			// It stays provisionable (nothing binds it here), so it keeps requeueing.
			Expect(ExpectObjectReconciled(ctx, env.Client, podController, pod).RequeueAfter).To(Equal(10 * time.Second))
		})

		DescribeTable("doesn't trigger a batch or requeue for a pod that isn't provisionable",
			func(pod *corev1.Pod) {
				ExpectApplied(ctx, env.Client, pod)
				Expect(ExpectObjectReconciled(ctx, env.Client, podController, pod)).To(BeZero())
				pp.runBatch()
				Expect(ExpectNodeClaims(ctx, env.Client)).To(BeEmpty())
			},
			Entry("without the PodScheduled=False/Unschedulable condition", Label("P1.1"), test.Pod()),
			Entry("PodScheduled=False with another reason", Label("P1.1"), test.Pod(test.PodOptions{
				Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "SchedulingGated"}}})),
			Entry("already bound to a node", Label("P1.1"), test.UnschedulablePod(test.PodOptions{NodeName: "some-node"})),
			Entry("owned by a DaemonSet", Label("P1.1"), test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "ds", UID: "ds-uid"}}}})),
			Entry("owned by a Node (mirror pod)", Label("P1.1"), test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: "some-node", UID: "node-uid"}}}})),
		)

		It("doesn't trigger a batch or requeue for a pod that is preempting (has a nominated node)", Label("P1.1"), func() {
			pod := test.UnschedulablePod()
			pod.Status.NominatedNodeName = "some-node"
			ExpectApplied(ctx, env.Client, pod)
			Expect(pod.Status.NominatedNodeName).To(Equal("some-node"))
			Expect(ExpectObjectReconciled(ctx, env.Client, podController, pod)).To(BeZero())
			pp.runBatch()
			Expect(ExpectNodeClaims(ctx, env.Client)).To(BeEmpty())
		})
	})

	Context("Node trigger", func() {
		var triggerController *provisioning.NodeController

		BeforeEach(func() {
			triggerController = provisioning.NewNodeController(env.Client, pp.prov)
			ExpectApplied(ctx, env.Client, test.UnschedulablePod())
		})

		It("triggers a batch and requeues every 10s for a node with the disruption taint", Label("P1.2"), func() {
			node := test.Node(test.NodeOptions{Taints: []corev1.Taint{v1.DisruptedNoScheduleTaint}})
			ExpectApplied(ctx, env.Client, node)
			// Cluster state tracks the node, so it is synced and only the trigger decides whether a batch runs.
			ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node))
			Expect(ExpectObjectReconciled(ctx, env.Client, triggerController, node).RequeueAfter).To(Equal(10 * time.Second))
			pp.runBatch()
			Expect(ExpectNodeClaims(ctx, env.Client)).ToNot(BeEmpty())
			Expect(ExpectObjectReconciled(ctx, env.Client, triggerController, node).RequeueAfter).To(Equal(10 * time.Second))
		})

		It("doesn't trigger a batch or requeue for a node without the disruption taint", Label("P1.2"), func() {
			node := test.Node(test.NodeOptions{Taints: []corev1.Taint{{Key: "other", Effect: corev1.TaintEffectNoSchedule}}})
			ExpectApplied(ctx, env.Client, node)
			// Cluster state tracks the node, so it is synced and only the trigger decides whether a batch runs.
			ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node))
			Expect(ExpectObjectReconciled(ctx, env.Client, triggerController, node)).To(BeZero())
			pp.runBatch()
			Expect(ExpectNodeClaims(ctx, env.Client)).To(BeEmpty())
		})
	})

	// The property says such a pod is left out of the batch. NewScheduler does drop it from the pods it builds topology
	// and volume requirements for, but Simulate then solves the full pod list, so the pod is still placed, just without
	// its volume's zone.
	It("places a pod whose volume topology lookup fails without its volume's zone, with no event", Label("P1.9"), func() {
		sc := test.StorageClass(test.StorageClassOptions{ObjectMeta: metav1.ObjectMeta{Name: "flaky"}, Zones: []string{"test-zone-1"},
			VolumeBindingMode: lo.ToPtr(storagev1.VolumeBindingWaitForFirstConsumer)})
		pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: new("flaky")})
		ExpectApplied(ctx, env.Client, sc, pvc)
		// Validation reads the StorageClass and passes; the topology lookup that follows in the same batch fails, as
		// when the StorageClass is deleted between the two reads.
		flakyClient := &failingStorageClassClient{Client: env.Client, name: "flaky"}
		pp = newPropProvisioner(flakyClient, planner.DefaultOptions())
		withVolume := test.UnschedulablePod(test.PodOptions{PersistentVolumeClaims: []string{pvc.Name}})
		plain := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, withVolume, plain)
		pp.prov.Trigger(plain.UID)
		pp.runBatch()

		Expect(nodeClaimsFor(plain)).To(HaveLen(1))
		placed := nodeClaimsFor(withVolume)
		Expect(placed).To(HaveLen(1))
		// The StorageClass allows only test-zone-1; the NodeClaim isn't held to it.
		zone, ok := lo.Find(placed[0].Spec.Requirements, func(r v1.NodeSelectorRequirementWithMinValues) bool {
			return r.Key == corev1.LabelTopologyZone
		})
		Expect(ok && len(zone.Values) == 1 && zone.Values[0] == "test-zone-1").To(BeFalse())
		Expect(withReason(pp.drainEvents(), events.FailedScheduling)).To(BeEmpty())
	})

	It("creates a NodeClaim in cluster state before any watch event, and a second batch doesn't create another for the same pod", Label("P1.26"), func() {
		pod := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, pod)
		pp.prov.Trigger(pod.UID)
		pp.runBatch()
		nodeClaims := ExpectNodeClaims(ctx, env.Client)
		Expect(nodeClaims).To(HaveLen(1))
		// No NodeClaim informer runs in this suite: the provisioner put it in cluster state itself.
		Expect(cluster.NodeClaimExists(nodeClaims[0].Name)).To(BeTrue())
		Expect(cluster.PodsMappedToNodeClaim(nodeClaims[0].Name)).To(ConsistOf(client.ObjectKeyFromObject(pod)))

		// The pod is still pending; the next batch doesn't run while the NodeClaim has no provider ID.
		pp.prov.Trigger(pod.UID)
		pp.runBatch()
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))

		// Once it launches, the next batch places the still-pending pod on it rather than on a new NodeClaim.
		nc, err := ExpectNodeClaimDeployedNoNode(ctx, env.Client, cloudProvider, nodeClaims[0])
		Expect(err).ToNot(HaveOccurred())
		cluster.UpdateNodeClaim(nc)
		pp.prov.Trigger(pod.UID)
		pp.runBatch()
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
	})

	Context("NodeClaim without a provider ID", func() {
		var unlaunched *v1.NodeClaim
		var pod *corev1.Pod

		BeforeEach(func() {
			// A NodeClaim the pending pod can't use, which hasn't launched yet.
			unlaunched = test.NodeClaim(v1.NodeClaim{Spec: v1.NodeClaimSpec{
				Taints: []corev1.Taint{{Key: "elsewhere", Effect: corev1.TaintEffectNoSchedule}},
			}})
			unlaunched.Status.ProviderID = ""
			ExpectApplied(ctx, env.Client, unlaunched)
			cluster.UpdateNodeClaim(unlaunched)
			pod = test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, pod)
		})

		It("gives a pending pod no NodeClaim while another NodeClaim has no provider ID, and one once it launches", Label("P6.3"), func() {
			pp.prov.Trigger(pod.UID)
			pp.runBatch()
			Expect(nodeClaimsFor(pod)).To(BeEmpty())
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))

			unlaunched.Status.ProviderID = test.RandomProviderID()
			ExpectApplied(ctx, env.Client, unlaunched)
			cluster.UpdateNodeClaim(unlaunched)
			pp.prov.Trigger(pod.UID)
			pp.runBatch()
			Expect(nodeClaimsFor(pod)).To(HaveLen(1))
		})

		It("gives a pending pod a NodeClaim once the NodeClaim without a provider ID is deleted", Label("P6.3"), func() {
			pp.prov.Trigger(pod.UID)
			pp.runBatch()
			Expect(nodeClaimsFor(pod)).To(BeEmpty())

			ExpectDeleted(ctx, env.Client, unlaunched)
			cluster.DeleteNodeClaim(unlaunched.Name)
			pp.prov.Trigger(pod.UID)
			pp.runBatch()
			Expect(nodeClaimsFor(pod)).To(HaveLen(1))
		})
	})

	It("publishes FailedScheduling, Nominated and NoCompatibleInstanceTypes events, deduping repeats", Label("P0.35"), func() {
		// A NodePool whose requirements no instance type meets.
		noFit := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{
			Requirements: []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"no-such-type"}}},
		}}}})
		ExpectApplied(ctx, env.Client, noFit)
		tooBig := test.UnschedulablePod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10000")}}})
		fits := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, tooBig, fits)
		pp.prov.Trigger(fits.UID)
		pp.runBatch()

		evts := pp.drainEvents()
		failed := withReason(evts, events.FailedScheduling)
		Expect(failed).To(HaveLen(1))
		Expect(failed[0]).To(HavePrefix(corev1.EventTypeWarning + " "))
		Expect(failed[0]).To(ContainSubstring("Failed to schedule pod"))
		nc := nodeClaimsFor(fits)
		Expect(nc).To(HaveLen(1))
		nominated := withReason(evts, events.Nominated)
		Expect(nominated).To(ConsistOf(fmt.Sprintf("%s %s Pod should schedule on: nodeclaim/%s", corev1.EventTypeNormal, events.Nominated, nc[0].Name)))
		noCompatible := withReason(evts, events.NoCompatibleInstanceTypes)
		Expect(noCompatible).To(HaveLen(1))
		Expect(noCompatible[0]).To(HavePrefix(corev1.EventTypeWarning + " "))

		// Launch the NodeClaim with a node; the next batch places the still-pending pod and a new one on it.
		nodeClaim, node := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, nc[0])
		Expect(node).ToNot(BeNil())
		second := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, second)
		pp.prov.Trigger(second.UID)
		pp.runBatch()
		evts = pp.drainEvents()
		// Within their dedupe windows (5 min, 1 min), the repeats add no event.
		Expect(withReason(evts, events.FailedScheduling)).To(BeEmpty())
		Expect(withReason(evts, events.NoCompatibleInstanceTypes)).To(BeEmpty())
		// The first pod's Nominated event is deduped by pod UID; the new pod's names the NodeClaim and its node.
		Expect(withReason(evts, events.Nominated)).To(ConsistOf(fmt.Sprintf("%s %s Pod should schedule on: nodeclaim/%s, node/%s",
			corev1.EventTypeNormal, events.Nominated, nodeClaim.Name, node.Name)))
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
	})

	It("produces the same NodeClaims with the planner's environment variables set as without", Label("P0.37"), func() {
		DeferCleanup(os.Unsetenv, planner.EnvConsolidationBudget)
		DeferCleanup(os.Unsetenv, planner.EnvParallelGeneration)
		Expect(os.Setenv(planner.EnvConsolidationBudget, "1ms")).To(Succeed())
		Expect(os.Setenv(planner.EnvParallelGeneration, "false")).To(Succeed())
		fromEnv, err := planner.OptionsFromEnv(planner.DefaultOptions())
		Expect(err).ToNot(HaveOccurred())
		Expect(fromEnv).ToNot(Equal(planner.DefaultOptions()))

		podOpts := []test.PodOptions{
			{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}},
			{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}},
				NodeSelector: map[string]string{corev1.LabelTopologyZone: "test-zone-2"}},
		}
		// Requirement order comes from map iteration, so compare requirements sorted.
		normalized := func(spec v1.NodeClaimSpec) v1.NodeClaimSpec {
			spec = *spec.DeepCopy()
			for i := range spec.Requirements {
				sort.Strings(spec.Requirements[i].Values)
			}
			sort.Slice(spec.Requirements, func(i, j int) bool { return spec.Requirements[i].Key < spec.Requirements[j].Key })
			return spec
		}
		provision := func(pp *propProvisioner) []v1.NodeClaimSpec {
			GinkgoHelper()
			pods := lo.Map(podOpts, func(o test.PodOptions, _ int) *corev1.Pod { return test.UnschedulablePod(o) })
			for _, p := range pods {
				ExpectApplied(ctx, env.Client, p)
			}
			pp.prov.Trigger(pods[0].UID)
			pp.runBatch()
			nodeClaims := ExpectNodeClaims(ctx, env.Client)
			specs := lo.Map(nodeClaims, func(nc *v1.NodeClaim, _ int) v1.NodeClaimSpec { return normalized(nc.Spec) })
			for _, nc := range nodeClaims {
				ExpectDeleted(ctx, env.Client, nc)
				cluster.DeleteNodeClaim(nc.Name)
			}
			for _, p := range pods {
				ExpectDeleted(ctx, env.Client, p)
			}
			return specs
		}
		withDefaults := provision(pp)
		withEnv := provision(newPropProvisioner(env.Client, fromEnv))
		Expect(withDefaults).ToNot(BeEmpty())
		Expect(withEnv).To(ConsistOf(withDefaults))
	})
})
