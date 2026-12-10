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
	"context"
	"sync/atomic"
	"time"

	"github.com/awslabs/operatorpkg/reconciler"
	"github.com/awslabs/operatorpkg/singleton"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// nodeConflictClient fails every patch of a Node with a conflict while fail is set, as the API server does when the
// Node changed since it was read.
type nodeConflictClient struct {
	client.Client
	fail *atomic.Bool
}

func (c *nodeConflictClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*corev1.Node); ok && c.fail.Load() {
		return apierrors.NewConflict(schema.GroupResource{Resource: "nodes"}, obj.GetName(), errBrownout)
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

// counterValue is the value of the counter named name with the labels given, 0 if it doesn't exist.
func counterValue(name string, labels map[string]string) float64 {
	GinkgoHelper()
	m, ok := FindMetricWithLabelValues(name, labels)
	if !ok {
		return 0
	}
	return lo.FromPtr(m.Counter.Value)
}

// histogramCount is the sample count of the histogram named name with the labels given, 0 if it doesn't exist.
func histogramCount(name string, labels map[string]string) uint64 {
	GinkgoHelper()
	m, ok := FindMetricWithLabelValues(name, labels)
	if !ok {
		return 0
	}
	return lo.FromPtr(m.Histogram.SampleCount)
}

var _ = Describe("Disruption pass properties", func() {
	var nodePool *v1.NodePool
	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		ExpectApplied(ctx, env.Client, nodePool)
	})
	AfterEach(func() {
		for _, nc := range ExpectNodeClaims(ctx, env.Client) {
			ExpectFinalizersRemoved(ctx, env.Client, nc)
		}
	})
	providerID := func(n *corev1.Node) string { return n.Spec.ProviderID }
	// applyNodes applies n consolidatable nodes in nodePool and makes them initialized in cluster state.
	applyNodes := func(n int) ([]*v1.NodeClaim, []*corev1.Node) {
		nodeClaims, nodes := consolidatableNodes(nodePool, n)
		for i := range nodes {
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		return nodeClaims, nodes
	}
	// consolidationDelete sets up two nodes, the second with one pod that fits on the first, and runs a pass that
	// starts the single-node consolidation delete of the second. It returns the move, its source's NodeClaim, and the
	// pod it moves.
	consolidationDelete := func() (*disruption.Move, *v1.NodeClaim, *corev1.Pod) {
		_, nodes := applyNodes(2)
		bindPodTo(nodes[0], nil)
		bindPodTo(nodes[0], nil)
		moved := bindPodTo(nodes[1], nil)
		ExpectPodsStateUpdated(ExpectNodePods(nodes[0].Name)...)
		ExpectPodsStateUpdated(moved)
		ExpectSingletonReconciled(ctx, disruptionController)
		moves := queue.GetMoves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Launches()).To(BeEmpty())
		Expect(moves[0].Sources()).To(HaveLen(1))
		Expect(moves[0].Sources()[0].Node.Name).To(Equal(nodes[1].Name))
		return moves[0], moves[0].Sources()[0].NodeClaim, moved
	}
	// reconcileUntilDone reconciles c in the background, stepping the clock by step whenever something waits on it,
	// until the pass returns, and returns the pass's result.
	reconcileUntilDone := func(done <-chan reconciler.Result, step time.Duration) reconciler.Result {
		GinkgoHelper()
		var result reconciler.Result
		Eventually(func() bool {
			select {
			case result = <-done:
				return true
			default:
			}
			if env.Clock.HasWaiters() {
				env.Clock.Step(step)
			}
			return false
		}, 20*time.Second, 50*time.Millisecond).Should(BeTrue())
		return result
	}
	// reconcileInBackground runs one pass of c in a goroutine, and returns the channel its result arrives on.
	reconcileInBackground := func(c *disruption.Controller) <-chan reconciler.Result {
		done := make(chan reconciler.Result, 1)
		go func() {
			defer GinkgoRecover()
			result, err := c.Reconcile(ctx)
			Expect(err).ToNot(HaveOccurred())
			done <- result
		}()
		return done
	}

	It("retries a move's drain after a failed write, one second later, and finishes the move once the write succeeds", Label("P5.9"), func() {
		move, sourceNC, moved := consolidationDelete()

		// The API server fails every patch the queue sends: the Drained condition can't be written, so the drain
		// doesn't start. The move stays queued and is polled again in a second.
		brownout := &atomic.Bool{}
		brownout.Store(true)
		queue.SetKubeClient(&writeErrorClient{Client: env.Client, fail: brownout})
		DeferCleanup(func() { queue.SetKubeClient(env.Client) })
		env.Clock.Step(termination.MinDrainTime)
		for range 3 {
			result := ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(result.RequeueAfter).To(Equal(time.Second))
			Expect(move.DrainStarted()).To(BeFalse())
			Expect(queue.GetMoves()).To(ConsistOf(move))
			Expect(evictionQueue.Has(moved)).To(BeFalse())
		}

		// The API recovers: the next poll starts the drain, and the move removes the source once it is empty.
		brownout.Store(false)
		result := ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
		Expect(result.RequeueAfter).To(Equal(time.Second))
		Expect(move.DrainStarted()).To(BeTrue())
		Expect(evictionQueue.Has(moved)).To(BeTrue())
		ExpectEvictionsCompleted(move)
		result = ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
		Expect(result.RequeueAfter).To(BeZero())
		Expect(queue.GetMoves()).To(BeEmpty())
		Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeFalse())
	})

	It("requeues a pass at once, without an error, when a write in the pass hits an API conflict", Label("P5.9"), func() {
		// A node left tainted by an earlier move that no queued move owns: the pass's cleanup removes the taint.
		_, nodes := applyNodes(1)
		node := ExpectExists(ctx, env.Client, nodes[0])
		node.Spec.Taints = append(node.Spec.Taints, v1.DisruptedNoScheduleTaint)
		ExpectApplied(ctx, env.Client, node)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
		bindPodTo(node, nil)

		conflict := &atomic.Bool{}
		conflict.Store(true)
		c := newController(&nodeConflictClient{Client: env.Client, fail: conflict}, prov, queue, false)
		result, err := c.Reconcile(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(Equal(reconciler.Result{Requeue: true}))
		Expect(ExpectExists(ctx, env.Client, node).Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))

		// The next pass, without the conflict, removes the taint.
		conflict.Store(false)
		_, err = c.Reconcile(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(ExpectExists(ctx, env.Client, node).Spec.Taints).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
	})

	It("returns from a pass only once its waiting move has finished step 1, and then requeues at once", Label("P5.12", "P0.1"), func() {
		_, nodes := applyNodes(1)
		// The consolidation methods' moves wait their 15 s delay.
		c := newController(env.Client, prov, queue, true)
		done := reconcileInBackground(c)
		Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
		// The empty node's delete is waiting: the pass hasn't returned, and nothing is written yet.
		Consistently(done, time.Second).ShouldNot(Receive())
		Expect(queue.HasAny(providerID(nodes[0]))).To(BeFalse())

		result := reconcileUntilDone(done, 15*time.Second)
		// When the pass returns, the move has finished step 1: its source is closed and queued.
		Expect(queue.HasAny(providerID(nodes[0]))).To(BeTrue())
		Expect(ExpectExists(ctx, env.Client, nodes[0]).Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
		Expect(result).To(Equal(reconciler.Result{RequeueAfter: singleton.RequeueImmediately}))
	})

	It("requeues after the 10 s polling period when a pass plans nothing", Label("P5.12", "P0.1"), func() {
		_, nodes := applyNodes(1)
		bindPodTo(nodes[0], nil)
		ExpectPodsStateUpdated(ExpectNodePods(nodes[0].Name)...)
		result, err := disruptionController.Reconcile(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(Equal(reconciler.Result{RequeueAfter: 10 * time.Second}))
		Expect(queue.GetMoves()).To(BeEmpty())
	})

	It("returns from a pass once its waiting move is stopped, and requeues after the 10 s polling period", Label("P5.12", "P0.1"), func() {
		_, nodes := applyNodes(1)
		c := newController(env.Client, prov, queue, true)
		done := reconcileInBackground(c)
		Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
		Consistently(done, time.Second).ShouldNot(Receive())

		// A pod binds to the empty node during the wait: the delete's check after the wait stops it.
		pod := bindPodTo(nodes[0], nil)
		ExpectPodsStateUpdated(pod)
		result := reconcileUntilDone(done, 15*time.Second)
		Expect(queue.HasAny(providerID(nodes[0]))).To(BeFalse())
		Expect(ExpectExists(ctx, env.Client, nodes[0]).Spec.Taints).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
		Expect(result).To(Equal(reconciler.Result{RequeueAfter: 10 * time.Second}))
	})

	It("emits the drain's events and counters when the drain starts, and counts the decision after step 1", Label("P5.13", "P0.7", "P0.8"), func() {
		const (
			nodeClaimsDisrupted = "karpenter_nodeclaims_disrupted_total"
			podsDisrupted       = "karpenter_pods_disruption_initiated_total"
			drainDuration       = "karpenter_voluntary_disruption_drain_duration_seconds"
		)
		poolLabels := map[string]string{metrics.NodePoolLabel: nodePool.Name}
		reasonLabels := map[string]string{metrics.ReasonLabel: "underutilized"}
		drainsBefore := histogramCount(drainDuration, reasonLabels)

		move, sourceNC, moved := consolidationDelete()
		// Step 1 is done: the decision is counted, the drain's events and counters are not.
		decision := map[string]string{"decision": "delete", metrics.ReasonLabel: "underutilized", disruption.ConsolidationTypeLabel: "single"}
		ExpectMetricCounterValue(disruption.DecisionsPerformedTotal, 1, decision)
		ExpectMetricCounterValue(disruption.NodepoolDecisionsPerformed, 1, lo.Assign(decision, poolLabels))
		_, found := FindMetricWithLabelValues(nodeClaimsDisrupted, poolLabels)
		Expect(found).To(BeFalse())
		_, found = FindMetricWithLabelValues(podsDisrupted, poolLabels)
		Expect(found).To(BeFalse())
		Expect(recorder.Calls(events.DisruptionTerminating)).To(BeZero())
		Expect(move.DrainStarted()).To(BeFalse())

		// Still before the drain: waiting out MinDrainTime emits nothing.
		ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
		Expect(move.DrainStarted()).To(BeFalse())
		Expect(recorder.Calls(events.DisruptionTerminating)).To(BeZero())
		_, found = FindMetricWithLabelValues(nodeClaimsDisrupted, poolLabels)
		Expect(found).To(BeFalse())

		// The drain starts: the event and the two counters appear, the NodeClaim is not deleted yet.
		env.Clock.Step(termination.MinDrainTime)
		ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
		Expect(move.DrainStarted()).To(BeTrue())
		Expect(recorder.Calls(events.DisruptionTerminating)).To(BeNumerically(">", 0))
		Expect(counterValue(nodeClaimsDisrupted, poolLabels)).To(Equal(1.0))
		Expect(counterValue(podsDisrupted, poolLabels)).To(Equal(1.0))
		Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(histogramCount(drainDuration, reasonLabels)).To(Equal(drainsBefore))
		ExpectMetricCounterValue(disruption.DecisionsPerformedTotal, 1, decision)

		// The drain finishes: the NodeClaim is deleted and the drain's duration observed, once.
		ExpectEvictionsCompleted(move)
		Expect(evictionQueue.Has(moved)).To(BeFalse())
		ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
		Expect(queue.GetMoves()).To(BeEmpty())
		Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeFalse())
		Expect(histogramCount(drainDuration, reasonLabels)).To(Equal(drainsBefore + 1))
		Expect(counterValue(nodeClaimsDisrupted, poolLabels)).To(Equal(1.0))
	})

	It("doesn't act while cluster state is not synced, and requeues the pass after a second", Label("P2.18"), func() {
		// A node an earlier move left tainted, in a NodePool that doesn't consolidate: only the pass's cleanup acts on it.
		quiet := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter: v1.MustParseNillableDuration("Never"),
			Budgets:          []v1.Budget{{Nodes: "100%"}},
		}}})
		ExpectApplied(ctx, env.Client, quiet)
		leftNCs, leftNodes := consolidatableNodes(quiet, 1)
		leftNodes[0].Spec.Taints = append(leftNodes[0].Spec.Taints, v1.DisruptedNoScheduleTaint)
		ExpectApplied(ctx, env.Client, leftNCs[0], leftNodes[0])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, leftNodes, leftNCs)
		// An empty node the pass would delete.
		_, nodes := applyNodes(1)

		// A NodeClaim cluster state knows of that hasn't launched yet: cluster state isn't synced.
		unlaunched := test.NodeClaim(v1.NodeClaim{})
		unlaunched.Status.ProviderID = ""
		unlaunched.Labels = lo.Assign(unlaunched.Labels, map[string]string{v1.NodePoolLabelKey: nodePool.Name})
		ExpectApplied(ctx, env.Client, unlaunched)
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(unlaunched))
		Expect(cluster.Synced(ctx)).To(BeFalse())

		for range 2 {
			result, err := disruptionController.Reconcile(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(result).To(Equal(reconciler.Result{RequeueAfter: time.Second}))
		}
		Expect(queue.GetMoves()).To(BeEmpty())
		Expect(ExpectExists(ctx, env.Client, leftNodes[0]).Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
		Expect(ExpectExists(ctx, env.Client, nodes[0]).Spec.Taints).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))

		// The NodeClaim goes away: cluster state is synced, and the next pass cleans up and deletes the empty node.
		ExpectDeleted(ctx, env.Client, unlaunched)
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(unlaunched))
		Expect(cluster.Synced(ctx)).To(BeTrue())
		ExpectSingletonReconciled(ctx, disruptionController)
		Expect(ExpectExists(ctx, env.Client, leftNodes[0]).Spec.Taints).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
		Expect(queue.HasAny(providerID(nodes[0]))).To(BeTrue())
	})

	It("keeps the budget of a move waiting its 15 s delay from a lower-ranked move that doesn't wait", Label("P3.5"), func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
		ExpectApplied(ctx, env.Client, nodePool)
		_, nodes := applyNodes(2)

		delayed := disruption.NewEmptiness(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue), disruption.WithDelay(15*time.Second))
		prompt := disruption.NewEmptiness(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue), disruption.WithDelay(0))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, delayed.ShouldDisrupt, disruption.GracefulDisruptionClass, queue)
		Expect(err).ToNot(HaveOccurred())
		Expect(candidates).To(HaveLen(2))
		byNode := lo.KeyBy(candidates, func(c *disruption.Candidate) string { return c.Node.Name })
		first, err := delayed.Generate(ctx, disruption.BudgetsLeft{nodePool.Name: 1}, byNode[nodes[0].Name])
		Expect(err).ToNot(HaveOccurred())
		second, err := prompt.Generate(ctx, disruption.BudgetsLeft{nodePool.Name: 1}, byNode[nodes[1].Name])
		Expect(err).ToNot(HaveOccurred())
		Expect(first).To(HaveLen(1))
		Expect(second).To(HaveLen(1))
		// The waiting move ranks above the one that doesn't wait.
		first[0].Score, second[0].Score = 2, 1
		Expect(disruption.ExecutionOrder([]*disruption.Move{second[0], first[0]})).To(Equal([]*disruption.Move{first[0], second[0]}))

		executor := disruption.NewExecutor(disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost))
		done := make(chan disruption.Outcome, 1)
		go func() {
			defer GinkgoRecover()
			done <- executor.Execute(ctx, []*disruption.Move{second[0], first[0]})
		}()
		Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
		// While the higher-ranked delete waits, the lower-ranked one, which doesn't wait, can't take the budget.
		Consistently(func() bool { return queue.HasAny(providerID(nodes[1])) }, time.Second).Should(BeFalse())
		Expect(executor.Awaiting(second[0])).To(BeTrue())
		Expect(queue.HasAny(providerID(nodes[0]))).To(BeFalse())

		env.Clock.Step(15 * time.Second)
		var out disruption.Outcome
		Eventually(done, 10*time.Second).Should(Receive(&out))
		// The waiting delete takes the budget; the other is stopped by its budget check.
		Expect(out.Started).To(ConsistOf(first[0]))
		Expect(out.Stopped).To(HaveKey(second[0]))
		Expect(disruption.PredicateCheck(out.Stopped[second[0]])).To(Equal(disruption.CheckBudget))
		Expect(queue.HasAny(providerID(nodes[0]))).To(BeTrue())
		Expect(queue.HasAny(providerID(nodes[1]))).To(BeFalse())
	})
})
