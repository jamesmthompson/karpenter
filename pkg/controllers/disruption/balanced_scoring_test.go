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

// The order consolidation tries candidates in, with hand-built candidates. The Balanced rule's arithmetic is tested
// in pkg/controllers/planner/balanced_test.go; full-loop Balanced specs are in balanced_integration_test.go.

package disruption

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
)

// orderInstanceType is an instance type with one on-demand offering in test-zone-1 at price.
func orderInstanceType(name string, price float64) *cloudprovider.InstanceType {
	return &cloudprovider.InstanceType{Name: name, Offerings: cloudprovider.Offerings{{
		Requirements: scheduling.NewRequirements(
			scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "test-zone-1"),
			scheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeOnDemand),
		),
		Price:      price,
		Available:  true,
		Compatible: true,
	}}}
}

// orderCandidate is a candidate on an on-demand node in test-zone-1 of np, of instance type it, whose pods would move,
// priced and costed as the planner's reader does.
func orderCandidate(nodeName string, np *v1.NodePool, it *cloudprovider.InstanceType, pods []*corev1.Pod) *planner.Candidate {
	labels := map[string]string{
		v1.NodePoolLabelKey:      np.Name,
		corev1.LabelTopologyZone: "test-zone-1",
		v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
	}
	sn := &state.StateNode{
		Node:      &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: labels}},
		NodeClaim: &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: labels}},
	}
	price, _ := cloudprovider.PriceNodeClaim(context.Background(), sn.NodeClaim, it)
	return &planner.Candidate{
		StateNode:                sn,
		NodePool:                 np,
		Price:                    price,
		RescheduleDisruptionCost: disruptionutils.ComputeRescheduleDisruptionCost(options.ToContext(context.Background(), &options.Options{}), pods),
	}
}

// orderNodePool is a NodePool with the consolidation policy.
func orderNodePool(name string, policy v1.ConsolidationPolicy) *v1.NodePool {
	np := &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: name}}
	np.Spec.Disruption.ConsolidationPolicy = policy
	return np
}

// orderPod is a pod with no pod-deletion-cost.
func orderPod(name string, _ string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}
}

// orderOf is the order consolidation (single-node, multi-node and pair) tries cs in, before single-node interweaves
// NodePools.
func orderOf(cs ...*planner.Candidate) []*planner.Candidate { return consolidation{}.order(cs) }

var _ = Describe("Balanced Scoring", func() {
	Describe("sortCandidates", func() {
		It("should sort Balanced candidates by savings ratio (highest first)", func() {
			balancedNP := orderNodePool("balanced", v1.ConsolidationPolicyBalanced)

			// Candidate A: high price ($10), low disruption (1 pod) -> ratio = 10 / 2.0 = 5.0
			itA := orderInstanceType("expensive", 10.0)
			candA := orderCandidate("node-a", balancedNP, itA, []*corev1.Pod{orderPod("pod-a", "")})
			candA.DisruptionCost = 100.0

			// Candidate B: low price ($1), high disruption (8 pods) -> ratio = 1 / 9.0 = 0.11
			itB := orderInstanceType("cheap", 1.0)
			podsB := make([]*corev1.Pod, 8)
			for i := range podsB {
				podsB[i] = orderPod("pod-b-"+string(rune('0'+i)), "")
			}
			candB := orderCandidate("node-b", balancedNP, itB, podsB)
			candB.DisruptionCost = 1.0

			// Candidate C: medium price ($5), medium disruption (3 pods) -> ratio = 5 / 4.0 = 1.25
			itC := orderInstanceType("medium", 5.0)
			candC := orderCandidate("node-c", balancedNP, itC, []*corev1.Pod{
				orderPod("pod-c-0", ""), orderPod("pod-c-1", ""), orderPod("pod-c-2", ""),
			})
			candC.DisruptionCost = 50.0

			sorted := consolidation{}.order(orderOf(candB, candC, candA))

			// Expected order: A (ratio 5.0) > C (ratio 1.25) > B (ratio 0.11)
			Expect(sorted[0].Name()).To(Equal(candA.Name()), "expected first candidate to be A (highest ratio)")
			Expect(sorted[1].Name()).To(Equal(candC.Name()), "expected second candidate to be C (medium ratio)")
			Expect(sorted[2].Name()).To(Equal(candB.Name()), "expected third candidate to be B (lowest ratio)")
		})

		It("should sort non-Balanced candidates by savings ratio descending", func() {
			np := orderNodePool("default", v1.ConsolidationPolicyWhenEmptyOrUnderutilized)

			// All same price, different disruption costs -> ratio = price/disruption
			itA := orderInstanceType("type-a", 4.84)
			itB := orderInstanceType("type-b", 4.84)
			itC := orderInstanceType("type-c", 4.84)

			candA := orderCandidate("node-a", np, itA, []*corev1.Pod{orderPod("pa", "")})
			candA.RescheduleDisruptionCost = 10.0 // ratio = 4.84/10 = 0.484
			candB := orderCandidate("node-b", np, itB, nil)
			// no pods: RescheduleDisruptionCost = 1.0 (base), ratio = 4.84/1 = 4.84
			candC := orderCandidate("node-c", np, itC, []*corev1.Pod{orderPod("pc", "")})
			candC.RescheduleDisruptionCost = 5.0 // ratio = 4.84/5 = 0.968

			sorted := consolidation{}.order(orderOf(candA, candB, candC))

			// Expected order by ratio descending: B (4.84) > C (0.968) > A (0.484)
			Expect(sorted[0].Name()).To(Equal(candB.Name()))
			Expect(sorted[1].Name()).To(Equal(candC.Name()))
			Expect(sorted[2].Name()).To(Equal(candA.Name()))
		})

		It("should sort all candidates by savings ratio when any uses Balanced", func() {
			balancedNP := orderNodePool("balanced", v1.ConsolidationPolicyBalanced)
			defaultNP := orderNodePool("default", v1.ConsolidationPolicyWhenEmptyOrUnderutilized)

			itExpensive := orderInstanceType("expensive", 10.0)
			itCheap := orderInstanceType("cheap", 1.0)

			candBalanced := orderCandidate("node-balanced", balancedNP, itExpensive, []*corev1.Pod{orderPod("p1", "")})
			candDefault := orderCandidate("node-default", defaultNP, itCheap, []*corev1.Pod{orderPod("p2", "")})

			sorted := consolidation{}.order(orderOf(candDefault, candBalanced))

			Expect(sorted[0].Name()).To(Equal(candBalanced.Name()), "expected balanced candidate first (higher ratio)")
		})
	})

})
