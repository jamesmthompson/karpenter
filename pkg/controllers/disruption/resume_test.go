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

package disruption_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("A drain interrupted by a restart", Label("P5.18"), func() {
	var nc *v1.NodeClaim
	var node *corev1.Node
	var pod *corev1.Pod
	BeforeEach(func() {
		// A drift move with a terminationGracePeriod is draining its source when Karpenter restarts.
		dnp := backoffNodePool()
		nc, node, _ = driftedNodeClaimAndNode(dnp.Name, -time.Hour, nil)
		nc.Finalizers = append(nc.Finalizers, "test/keep")
		nc.Spec.TerminationGracePeriod = &metav1.Duration{Duration: time.Hour}
		ExpectApplied(ctx, env.Client, dnp, nc, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
		pod = bindPodTo(node, nil)
		ExpectPodsStateUpdated(pod)
		ExpectSingletonReconciled(ctx, disruptionController)
		moves := queue.GetMoves()
		Expect(moves).To(HaveLen(1))
		ExpectMakeNewNodeClaimsReady(ctx, env.Client, env.Clock, cluster, cloudProvider, moves[0])
		env.Clock.Step(termination.MinDrainTime)
		ExpectObjectReconciled(ctx, env.Client, queue, nc)
		Expect(moves[0].DrainStarted()).To(BeTrue())
		Expect(ExpectExists(ctx, env.Client, nc).Annotations).To(HaveKey(v1.NodeClaimTerminationTimestampAnnotationKey))

		// The restart: the queue, its moves and cluster state's deletion marks are gone; the cluster keeps the drain's
		// record.
		*queue = lo.FromPtr(disruption.NewQueue(env.Client, recorder, cluster, env.Clock, prov, nodePoolBackoff, drainer, cloudProvider))
		*evictionQueue = lo.FromPtr(terminator.NewQueue(env.Clock, env.Client, recorder))
		cluster.UnmarkForDeletion(nc.Status.ProviderID)
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
	})
	AfterEach(func() {
		for _, n := range ExpectNodeClaims(ctx, env.Client) {
			ExpectFinalizersRemoved(ctx, env.Client, n)
		}
	})
	It("resumes the drain while the node is still closed, and removes the node once it is empty", Label("P5.11"), func() {
		ExpectSingletonReconciled(ctx, disruptionController)
		m := queue.MoveFor(nc.Status.ProviderID)
		Expect(m).ToNot(BeNil())
		Expect(m.DrainStarted()).To(BeTrue())
		// Marked deleting again before the pass counts budgets.
		Expect(cluster.Node(nc.Status.ProviderID).MarkedForDeletion()).To(BeTrue())
		ExpectQueueReconciled(nc)
		Expect(queue.GetMoves()).To(BeEmpty())
		ExpectNotFound(ctx, env.Client, pod)
		Expect(ExpectExists(ctx, env.Client, nc).DeletionTimestamp.IsZero()).To(BeFalse())
	})
	It("checks the drain's destinations again before it evicts more, and reopens the node when a pod has nowhere to go", func() {
		stuck := bindPodTo(node, map[string]string{deviceLabel: "nowhere"})
		ExpectPodsStateUpdated(stuck)
		ExpectSingletonReconciled(ctx, disruptionController)
		ExpectObjectReconciled(ctx, env.Client, queue, nc)
		Expect(queue.GetMoves()).To(BeEmpty())
		expectReopened(nc, node)
		for _, p := range []*corev1.Pod{pod, stuck} {
			Expect(ExpectExists(ctx, env.Client, p).DeletionTimestamp.IsZero()).To(BeTrue())
		}
	})
	It("reopens the node and clears the drain's record when its taint is gone", Label("P5.11"), func() {
		node = ExpectExists(ctx, env.Client, node)
		node.Spec.Taints = lo.Reject(node.Spec.Taints, func(t corev1.Taint, _ int) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) })
		// So that the pass doesn't plan the drifted node again at once.
		node.Annotations = lo.Assign(node.Annotations, map[string]string{v1.DoNotDisruptAnnotationKey: "true"})
		ExpectApplied(ctx, env.Client, node)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
		ExpectSingletonReconciled(ctx, disruptionController)
		Expect(queue.MoveFor(nc.Status.ProviderID)).To(BeNil())
		expectReopened(nc, node)
		Expect(ExpectExists(ctx, env.Client, pod).Spec.NodeName).To(Equal(node.Name))
	})
})
