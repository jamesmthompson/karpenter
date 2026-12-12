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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Multi-node consolidation resumed by the time budget", func() {
	It("doesn't mark a resumed search as having found nothing when the budget runs out in its final retry", Label("P2.24", "P5.3"), func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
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
		small := test.Pods(2, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownerReferences()},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}})
		// nodes[2]'s pods are many and large: it comes last in the order, and with it no cheaper single node holds all.
		large := test.Pods(4, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownerReferences()},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("7")}}})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], nodeClaims[2], nodes[2], small[0], small[1], large[0], large[1], large[2], large[3])
		ExpectManualBinding(ctx, env.Client, small[0], nodes[0])
		ExpectManualBinding(ctx, env.Client, small[1], nodes[1])
		for _, p := range large {
			ExpectManualBinding(ctx, env.Client, p, nodes[2])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		multi := plannerMethod[*disruption.MultiNodeConsolidation]()
		memory := planner.NewMemory()

		// Pass 1: the search takes the first two nodes, and the budget stops it before it tries all three. It adds
		// the two-node move and keeps where it was.
		ps := budgetedPass(8*time.Second, memory)
		p, err := ps.Generate(ctx, multi, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.StoppedIn()).To(Equal([]string{"multi"}))
		Expect(p.Moves()).To(HaveLen(1))

		// Pass 2, nothing having changed (the move wasn't executed): the resumed search tries all three, which don't
		// consolidate, and then retries the two it knew consolidate; the budget runs out during that retry. The
		// search stopped: it found nothing only because it ran out of time.
		ps = budgetedPass(6*time.Second, memory)
		p, err = ps.Generate(ctx, multi, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(p.Moves()).To(BeEmpty())
		Expect(ps.StoppedIn()).To(Equal([]string{"multi"}))
		Expect(memory.FoundNothing(multi, cluster.ConsolidationState())).To(BeFalse())

		// Pass 3: with time, the search goes on and makes the two-node move.
		p, err = budgetedPass(time.Hour, memory).Generate(ctx, multi, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(p.Moves()).To(HaveLen(1))
		Expect(sourceNames(p.Moves()[0])).To(ConsistOf(nodes[0].Name, nodes[1].Name))
	})
})
