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
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var nodePool1, nodePool2, nodePool3 *v1.NodePool
var consolidation *disruption.SingleNodeConsolidation

var _ = Describe("SingleNodeConsolidation", func() {
	BeforeEach(func() {
		nodePool1 = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{
				Name: "nodepool-1",
			},
			Spec: v1.NodePoolSpec{
				Disruption: v1.Disruption{
					ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
					ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
				},
			},
		})
		nodePool2 = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{
				Name: "nodepool-2",
			},
			Spec: v1.NodePoolSpec{
				Disruption: v1.Disruption{
					ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
					ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
				},
			},
		})
		nodePool3 = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{
				Name: "nodepool-3",
			},
			Spec: v1.NodePoolSpec{
				Disruption: v1.Disruption{
					ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
					ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
				},
			},
		})
		ExpectApplied(ctx, env.Client, nodePool1, nodePool2, nodePool3)

		// Create a single node consolidation method
		consolidation = disruption.NewSingleNodeConsolidation(disruption.WithDelay(0))
	})

	AfterEach(func() {
		env.Clock.SetTime(time.Now())
		ExpectCleanedUp(ctx, env.Client)
	})

	Context("Candidate Shuffling", func() {
		It("should sort candidates by savings ratio descending", Label("P4.6"), func() {
			candidates, err := createCandidates(1.0, 3)
			Expect(err).To(BeNil())

			sortedCandidates := consolidation.SortCandidates(ctx, candidates)

			// Verify candidates are sorted by savings ratio (price/RescheduleDisruptionCost) descending
			Expect(sortedCandidates).To(HaveLen(9))
			for i := 0; i < len(sortedCandidates)-1; i++ {
				ratioI := sortedCandidates[i].Price / sortedCandidates[i].RescheduleDisruptionCost
				ratioJ := sortedCandidates[i+1].Price / sortedCandidates[i+1].RescheduleDisruptionCost
				Expect(ratioI).To(BeNumerically(">=", ratioJ))
			}
		})

		It("should prioritize nodepools that timed out in previous runs", Label("P4.6"), func() {
			// The planner resumes a search where the time budget stopped it (planner.Each), rather than keeping the
			// NodePools it didn't reach: the next pass starts at the candidate, and so the NodePool, it stopped at.
			createBlockedCandidates(2)
			memory := planner.NewMemory()
			ps := budgetedPass(8*time.Second, memory)
			_, err := ps.Generate(ctx, consolidation, nil)
			Expect(err).ToNot(HaveOccurred())
			Expect(ps.StoppedIn()).To(Equal([]string{"single"}))
			first := triedInOrder()
			Expect(first).ToNot(BeEmpty())
			Expect(len(first)).To(BeNumerically("<", 6), "the time budget stops the search partway")

			recorder.Reset()
			_, err = planner.NewPass(disruptionController.Executor().Reader(), recorder, memory).Generate(ctx, consolidation, nil)
			Expect(err).ToNot(HaveOccurred())
			order := consolidation.SortCandidates(ctx, candidatesOf(consolidation))
			next := triedInOrder()
			Expect(next).ToNot(BeEmpty())
			Expect(next[0]).To(Equal(order[len(first)].Name()), "the next pass starts where the budget stopped")
		})

		It("should sort candidates by savings ratio with different disruption costs", Label("P4.6"), func() {
			// Create candidates and assign different RescheduleDisruptionCost values
			// to verify savings ratio ordering (price/RescheduleDisruptionCost descending)
			candidates1, err := createCandidates(1.0, 1)
			Expect(err).To(BeNil())
			for _, c := range candidates1 {
				c.RescheduleDisruptionCost = 1.0 // high ratio (price/1.0)
			}

			candidates2, err := createCandidates(2.0, 1)
			Expect(err).To(BeNil())
			for _, c := range candidates2 {
				c.RescheduleDisruptionCost = 5.0 // medium ratio (price/5.0)
			}

			candidates3, err := createCandidates(3.0, 1)
			Expect(err).To(BeNil())
			for _, c := range candidates3 {
				c.RescheduleDisruptionCost = 20.0 // low ratio (price/20.0)
			}

			// Combine in reverse order
			allCandidates := append(candidates3, append(candidates2, candidates1...)...)

			// Sort candidates
			sortedCandidates := consolidation.SortCandidates(ctx, allCandidates)
			Expect(sortedCandidates).To(HaveLen(9))

			// First 3 should have ratio = price/1.0 (highest)
			for i := range 3 {
				Expect(sortedCandidates[i].RescheduleDisruptionCost).To(Equal(1.0))
			}
			// Next 3 should have ratio = price/5.0
			for i := 3; i < 6; i++ {
				Expect(sortedCandidates[i].RescheduleDisruptionCost).To(Equal(5.0))
			}
			// Last 3 should have ratio = price/20.0 (lowest)
			for i := 6; i < 9; i++ {
				Expect(sortedCandidates[i].RescheduleDisruptionCost).To(Equal(20.0))
			}
		})

		It("should reset timed out nodepools when all nodepools are evaluated", func() {
			// A search that reaches the end has no resume point: the next pass starts at the first candidate again.
			createBlockedCandidates(1)
			memory := planner.NewMemory()
			for range 2 {
				recorder.Reset()
				_, err := planner.NewPass(disruptionController.Executor().Reader(), recorder, memory).Generate(ctx, consolidation, nil)
				Expect(err).ToNot(HaveOccurred())
				order := consolidation.SortCandidates(ctx, candidatesOf(consolidation))
				Expect(triedInOrder()).To(Equal(lo.Map(order, func(c *planner.Candidate, _ int) string { return c.Name() })))
				// The candidates change, so the method doesn't skip the next pass as having found nothing.
				cluster.MarkUnconsolidated()
			}
		})

		It("should mark nodepools as unseen when the generation budget runs out", func() {
			// Create many candidates to trigger timeout
			_, err := createCandidates(1.0, 10)
			Expect(err).To(BeNil())

			// The budget is spent before the method starts: it doesn't generate, and the pass records it as not reached,
			// so a later pass tries every candidate.
			ps := budgetedPass(0, planner.NewMemory())
			w := &generations{Method: consolidation}
			_, err = ps.Generate(ctx, w, nil)
			Expect(err).ToNot(HaveOccurred())
			Expect(w.n).To(BeZero())
			Expect(ps.NotReached()).To(Equal([]string{"single"}))
		})
	})
})

// createBlockedCandidates creates n nodes in each NodePool, each with a pod no other node can take and no cheaper node
// can hold, so single-node consolidation tries each and publishes why it can't consolidate it.
func createBlockedCandidates(n int) {
	GinkgoHelper()
	for _, nodePool := range []*v1.NodePool{nodePool1, nodePool2, nodePool3} {
		for range n {
			nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						v1.NodePoolLabelKey:            nodePool.Name,
						corev1.LabelInstanceTypeStable: leastExpensiveInstance.Name,
						v1.CapacityTypeLabelKey:        leastExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
						corev1.LabelTopologyZone:       leastExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
					},
				},
				Status: v1.NodeClaimStatus{
					Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")},
				},
			})
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
			pod := replicaSetPod()
			pod.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("20")}
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
		}
	}
}

// triedInOrder are the nodes single-node consolidation published it couldn't consolidate, in order.
func triedInOrder() []string {
	var out []string
	recorder.ForEachEvent(func(evt events.Event) {
		if n, ok := evt.InvolvedObject.(*corev1.Node); ok && evt.Reason == events.Unconsolidatable {
			out = append(out, n.Name)
		}
	})
	return out
}

func createCandidates(disruptionCost float64, nodesPerNodePool ...int) ([]*planner.Candidate, error) {
	// Default to 3 nodes per nodepool if not specified
	numNodesPerNodePool := 3
	if len(nodesPerNodePool) > 0 && nodesPerNodePool[0] > 0 {
		numNodesPerNodePool = nodesPerNodePool[0]
	}

	// Create NodeClaims for each NodePool
	nodeClaims := []*v1.NodeClaim{}

	// Create NodeClaims and Nodes for each NodePool
	for _, nodePool := range []*v1.NodePool{nodePool1, nodePool2, nodePool3} {
		for i := 0; i < numNodesPerNodePool; i++ {
			nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						v1.NodePoolLabelKey:            nodePool.Name,
						corev1.LabelInstanceTypeStable: leastExpensiveInstance.Name,
						v1.CapacityTypeLabelKey:        leastExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
						corev1.LabelTopologyZone:       leastExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
					},
				},
				Status: v1.NodeClaimStatus{
					Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("32")},
				},
			})
			pod := test.Pod()
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
			ExpectApplied(ctx, env.Client, nodeClaim)

			// Ensure the state is updated after all changes
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nodeClaim))

			nodeClaims = append(nodeClaims, nodeClaim)
		}
	}

	all, err := disruptionController.Executor().Reader().Candidates(ctx, planner.Graceful)
	if err != nil {
		return nil, err
	}
	names := lo.SliceToMap(nodeClaims, func(nc *v1.NodeClaim) (string, bool) { return nc.Name, true })
	out := lo.Filter(all, func(c *planner.Candidate, _ int) bool { return names[c.NodeClaim.Name] })
	for _, c := range out {
		c.DisruptionCost = disruptionCost
	}
	return out, nil
}
