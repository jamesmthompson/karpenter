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
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// budgetTicker is a budget clock that moves one second forward every time it is read, so how many of a pass's
// budget checks fit in a budget is fixed by the code, not by how fast the test runs.
type budgetTicker struct {
	mu  sync.Mutex
	now time.Time
}

func (c *budgetTicker) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(time.Second)
	return c.now
}
func (c *budgetTicker) Since(t time.Time) time.Duration { return c.Now().Sub(t) }

// budgetedController is the disruption controller through the planner, with methods (all of them if none), whose
// generation budget is d on a ticking clock.
func budgetedController(d time.Duration, methods ...disruption.Method) *disruption.Controller {
	pl := planner.New(env.Clock, env.Client, cluster, prov, cloudProvider, recorder, queue, clusterCost, planner.DefaultOptions())
	if len(methods) == 0 {
		methods = disruption.NewMethods(ctx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost, disruption.WithDelay(0))
	}
	opts := append(pl.Install(ctx, checkedMethods(methods)...), disruption.WithGenerationBudget(d, &budgetTicker{now: time.Unix(0, 0)}))
	return disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, queue, clusterCost, opts...)
}

var _ = Describe("Generation budget", func() {
	var nodePool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node

	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes = test.NodeClaimsAndNodes(2, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
	})

	It("records a pass that didn't run out of budget", func() {
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes[:1], nodeClaims[:1])
		c := budgetedController(time.Hour)
		ExpectSingletonReconciled(ctx, c)
		Expect(c.LastGeneration()).To(Equal(disruption.GenerationOutcome{}))
		Expect(queue.GetMoves()).To(HaveLen(1))
	})
	It("records the budgeted methods a spent budget didn't reach, and still runs the others", Label("P0.9", "P5.3"), func() {
		// The budget is spent before the first budgeted method: emptiness doesn't generate, drift does.
		nodeClaims[0].StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		resetCounters()
		c := budgetedController(time.Second)
		ExpectSingletonReconciled(ctx, c)
		Expect(c.LastGeneration()).To(Equal(disruption.GenerationOutcome{BudgetHit: true,
			NotReached: []string{"empty", "multi", "single"}}))
		expectCounter("generation-budget-hit", 1)
		moves := queue.GetMoves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Reason()).To(Equal(v1.DisruptionReasonDrifted))
	})
	It("resumes single-node consolidation at the candidate the budget stopped it at", Label("P5.3", "P6.9"), func() {
		// nodes[0] has one pod that must stay on it, so it ranks first (one pod) and can't be consolidated;
		// nodes[1]'s two pods fit on nodes[0]. The budget allows one candidate per pass (the deadline, the check before
		// the method, one check per candidate, one second each).
		pinned := test.Pod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelHostname: nodes[0].Name},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}})
		movable := test.Pods(2, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownerReferences()},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}})
		nodes[0].Labels[corev1.LabelHostname] = nodes[0].Name
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], pinned, movable[0], movable[1])
		ExpectManualBinding(ctx, env.Client, pinned, nodes[0])
		ExpectManualBinding(ctx, env.Client, movable[0], nodes[1])
		ExpectManualBinding(ctx, env.Client, movable[1], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		c := budgetedController(3*time.Second, plannerMethod[*disruption.SingleNodeConsolidation]())

		// Pass 1: nodes[0] is evaluated and can't be consolidated; the budget stops the method at nodes[1].
		ExpectSingletonReconciled(ctx, c)
		Expect(c.LastGeneration()).To(Equal(disruption.GenerationOutcome{BudgetHit: true, StoppedIn: []string{"single"}}))
		Expect(queue.GetMoves()).To(BeEmpty())

		// Pass 2: it starts at nodes[1], which it deletes. Starting over, it would evaluate nodes[0] and stop again.
		ExpectSingletonReconciled(ctx, c)
		moves := queue.GetMoves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].SourceNodeNames()).To(ConsistOf(nodes[1].Name))
	})
	It("doesn't mark the cluster consolidated when the budget stops a multi-node search that found nothing yet", Label("P2.24", "P5.3"), func() {
		// Each node has one pod that fits on a cheaper node with the other's: a multi-node move replaces both.
		movable := test.Pods(2, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownerReferences()},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], movable[0], movable[1])
		ExpectManualBinding(ctx, env.Client, movable[0], nodes[0])
		ExpectManualBinding(ctx, env.Client, movable[1], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		multi := plannerMethod[*disruption.MultiNodeConsolidation]()

		// Pass 1: the budget (the deadline, the check before the method) stops the search before its first step.
		c := budgetedController(2*time.Second, multi)
		ExpectSingletonReconciled(ctx, c)
		Expect(c.LastGeneration()).To(Equal(disruption.GenerationOutcome{BudgetHit: true, StoppedIn: []string{"multi"}}))
		Expect(queue.GetMoves()).To(BeEmpty())
		Expect(multi.IsConsolidated()).To(BeFalse(), "a search the budget stopped found nothing yet")

		// Pass 2, nothing having changed: the search resumes and finds the move, instead of skipping as consolidated.
		ExpectSingletonReconciled(ctx, budgetedController(time.Hour, multi))
		moves := queue.GetMoves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].SourceNodeNames()).To(ConsistOf(nodes[0].Name, nodes[1].Name))
	})
	It("stops emptiness at the empty node the budget runs out at, with the moves it made", Label("P5.3"), func() {
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		// The budget allows one empty node (the deadline, the check before the method, one check per node).
		c := budgetedController(3*time.Second, plannerMethod[*disruption.Emptiness]())
		ExpectSingletonReconciled(ctx, c)
		Expect(c.LastGeneration()).To(Equal(disruption.GenerationOutcome{BudgetHit: true, StoppedIn: []string{"empty"}}))
		Expect(queue.GetMoves()).To(HaveLen(1))
	})
})

// ownerReferences makes pods owned by a new ReplicaSet, so that consolidation may move them.
func ownerReferences() []metav1.OwnerReference {
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	return []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID,
		Controller: new(true), BlockOwnerDeletion: new(true)}}
}
