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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// The destinations check's pass depends only on what its result for the move's pods depends on (option D): it is
// reused at step 2 unless a node holding the pods changed or a pending pod that could compete for those nodes appeared.
var _ = Describe("Destinations reuse", func() {
	var move *disruption.Move
	var dest *corev1.Node

	BeforeEach(func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes := test.NodeClaimsAndNodes(2, v1.NodeClaim{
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
		pods := test.Pods(3, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}}})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], pods[0], pods[1], pods[2])
		ExpectManualBinding(ctx, env.Client, pods[0], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[1], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[2], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)

		single := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).ToNot(BeEmpty())
		move = moves[0]
		Expect(move.Sources()).To(HaveLen(1))
		dest = otherNode(nodes, move.Sources()[0].Name())
		disruption.ResetCounters()
		Expect(move.Check(ctx, nil, disruption.StepTaint)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(1))
	})

	It("reuses the pass when an unrelated pending pod appears", func() {
		pod := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: "no-such-zone"}})
		ExpectApplied(ctx, env.Client, pod)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-reused/destinations"]).To(BeEquivalentTo(1))
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(1))
	})
	It("runs the simulation again when a pending pod that could compete for the destination appears", func() {
		pod := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
	It("runs the simulation again when a pod binds to the destination", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, dest)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
})

// otherNode returns the node of nodes that is not named source.
func otherNode(nodes []*corev1.Node, source string) *corev1.Node {
	for _, n := range nodes {
		if n.Name != source {
			return n
		}
	}
	return nil
}
