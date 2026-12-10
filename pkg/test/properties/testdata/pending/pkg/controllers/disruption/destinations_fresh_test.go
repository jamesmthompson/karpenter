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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// The kind runs' false destinations stops (planner_missedreadybal seeds 2 and 3): a scale-down removes big pods from
// the nodes a single-node delete would move its big pod to, a small pod lands on one of them during the wait, and the
// destinations check must still place the big pod on an existing node.
var _ = Describe("Destinations after pods leave the destination nodes", func() {
	It("places the moved pod on a node whose pods left after the view last read it", func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes := test.NodeClaimsAndNodes(3, v1.NodeClaim{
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
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		pod := func(cpu string) *corev1.Pod {
			return test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}}})
		}
		// nodes[0] holds one big pod; nodes[1] and nodes[2] a big pod and a small one each, so nothing fits beside them.
		moved, big1, big2, small1, small2 := pod("20"), pod("20"), pod("20"), pod("1"), pod("1")
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], nodeClaims[2], nodes[2], moved, big1, big2, small1, small2)
		ExpectManualBinding(ctx, env.Client, moved, nodes[0])
		ExpectManualBinding(ctx, env.Client, big1, nodes[1])
		ExpectManualBinding(ctx, env.Client, small1, nodes[1])
		ExpectManualBinding(ctx, env.Client, big2, nodes[2])
		ExpectManualBinding(ctx, env.Client, small2, nodes[2])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)

		// The checks' view reads every node, as a pass's candidate listing does at its start.
		checks := disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost)
		_, err := checks.Reader().Candidates(ctx, disruption.GracefulDisruptionClass, nil)
		Expect(err).ToNot(HaveOccurred())

		// A scale-down removes the big pods from nodes[1] and nodes[2].
		ExpectDeleted(ctx, env.Client, big1, big2)
		ExpectPodsStateUpdated(big1, big2)

		// Planning deletes nodes[0]: its big pod now fits on nodes[1] or nodes[2].
		single := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		candidates = lo.Filter(candidates, func(c *disruption.Candidate, _ int) bool { return c.Name() == nodes[0].Name })
		Expect(candidates).To(HaveLen(1))
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Launches()).To(BeEmpty(), "a delete: the big pod fits on an existing node")

		// During the wait a small pod lands on nodes[1].
		late := pod("1")
		ExpectApplied(ctx, env.Client, late)
		ExpectManualBinding(ctx, env.Client, late, nodes[1])
		ExpectPodsStateUpdated(late)

		Expect(moves[0].Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
	})
})

var _ = Describe("Destinations claim before step 2", func() {
	It("claims the existing node the step-2 simulation places the moved pod on", Label("P3.11"), func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes := test.NodeClaimsAndNodes(3, v1.NodeClaim{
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
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		pod := func(cpu string) *corev1.Pod {
			return test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}}})
		}
		// nodes[0] holds the pod to move; nodes[1] and nodes[2] each have room for it.
		moved, keep1, keep2 := pod("10"), pod("15"), pod("15")
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], nodeClaims[2], nodes[2], moved, keep1, keep2)
		ExpectManualBinding(ctx, env.Client, moved, nodes[0])
		ExpectManualBinding(ctx, env.Client, keep1, nodes[1])
		ExpectManualBinding(ctx, env.Client, keep2, nodes[2])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)

		single := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		candidates = lo.Filter(candidates, func(c *disruption.Candidate, _ int) bool { return c.Name() == nodes[0].Name })
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		move := moves[0]
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		claimed := move.Footprint().Destinations
		Expect(claimed.Len()).To(Equal(1))

		// The node step 1 claimed fills up; step 2's simulation places the pod on the other one, which it claims.
		first := lo.Ternary(claimed.Has(nodes[1].Spec.ProviderID), nodes[1], nodes[2])
		other := lo.Ternary(first == nodes[1], nodes[2], nodes[1])
		filler := pod("15")
		ExpectApplied(ctx, env.Client, filler)
		ExpectManualBinding(ctx, env.Client, filler, first)
		ExpectPodsStateUpdated(filler)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(move.Footprint().Destinations.Has(other.Spec.ProviderID)).To(BeTrue())
	})
})
