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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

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
		ps := budgetedPass(time.Hour, planner.NewMemory())
		_, err := ps.Run(ctx, disruptionController.Executor(), disruption.NewRounds(cluster, nodePoolBackoff, disruption.WithDelay(0)), planner.DefaultOptions())
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.StoppedIn()).To(BeEmpty())
		Expect(ps.NotReached()).To(BeEmpty())
		Expect(steps().Moves()).To(HaveLen(1))
	})
	It("records the budgeted methods a spent budget didn't reach, and still runs the others", Label("P0.9", "P5.3"), func() {
		// The budget is spent before the first budgeted method: emptiness doesn't generate, drift does. On the ticking
		// clock, budgets of 1s to 4s are spent by then; 2s is inside that window.
		nodeClaims[0].StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		resetCounters()
		ps := budgetedPass(2*time.Second, planner.NewMemory())
		_, err := ps.Run(ctx, disruptionController.Executor(), disruption.NewRounds(cluster, nodePoolBackoff, disruption.WithDelay(0)), planner.DefaultOptions())
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.StoppedIn()).To(BeEmpty())
		// The second round's methods generate at once, so they reach the spent budget in any order.
		Expect(ps.NotReached()).To(HaveLen(4))
		Expect(ps.NotReached()[0]).To(Equal("empty"))
		Expect(ps.NotReached()).To(ConsistOf("empty", "multi", "single", "pair"))
		expectCounter("generation-not-reached/empty", 1)
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Facts.Reason).To(Equal(v1.DisruptionReasonDrifted))
	})
	It("resumes single-node consolidation at the candidate the budget stopped it at", Label("P5.3", "P6.9"), func() {
		// nodes[0] has one pod that must stay on it, so it ranks first (one pod) and can't be consolidated;
		// nodes[1]'s two pods fit on nodes[0]. The time budget, on a clock that moves a second each time it is read,
		// allows one candidate per pass.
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
		single := plannerMethod[*disruption.SingleNodeConsolidation]()
		memory := planner.NewMemory()

		// Pass 1: nodes[0] is evaluated and can't be consolidated; the budget stops the method at nodes[1].
		ps := budgetedPass(4*time.Second, memory)
		p, err := ps.Generate(ctx, single, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.StoppedIn()).To(Equal([]string{"single"}))
		Expect(p.Moves()).To(BeEmpty())

		// Pass 2: it starts at nodes[1], which it deletes. Starting over, it would evaluate nodes[0] and stop again.
		ps = budgetedPass(4*time.Second, memory)
		p, err = ps.Generate(ctx, single, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(p.Moves()).To(HaveLen(1))
		Expect(sourceNames(p.Moves()[0])).To(ConsistOf(nodes[1].Name))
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

		memory := planner.NewMemory()

		// Pass 1: the time budget stops the search before its first step.
		ps := budgetedPass(2*time.Second, memory)
		p, err := ps.Generate(ctx, multi, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.StoppedIn()).To(Equal([]string{"multi"}))
		Expect(p.Moves()).To(BeEmpty())

		// Pass 2, nothing having changed: the search resumes and finds the move, instead of skipping as having found
		// nothing.
		p, err = budgetedPass(time.Hour, memory).Generate(ctx, multi, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(p.Moves()).To(HaveLen(1))
		Expect(sourceNames(p.Moves()[0])).To(ConsistOf(nodes[0].Name, nodes[1].Name))
	})
	It("stops emptiness at the empty node the budget runs out at, with the moves it made", Label("P5.3"), func() {
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		// The time budget allows one empty node.
		ps := budgetedPass(4*time.Second, planner.NewMemory())
		p, err := ps.Generate(ctx, plannerMethod[*disruption.Emptiness](), nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.StoppedIn()).To(Equal([]string{"empty"}))
		Expect(p.Moves()).To(HaveLen(1))
	})
})

// ownerReferences makes pods owned by a new ReplicaSet, so that consolidation may move them.
func ownerReferences() []metav1.OwnerReference {
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	return []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID,
		Controller: new(true), BlockOwnerDeletion: new(true)}}
}

// sourceNames are the names of a move's source nodes.
func sourceNames(m *planner.Move) []string {
	return lo.Map(m.Sources(), func(c *planner.Candidate, _ int) string { return c.Name() })
}
