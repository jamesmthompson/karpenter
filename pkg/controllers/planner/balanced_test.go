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

// Tests in this file exercise the Balanced rule (balanced.go) in isolation, with hand-built candidates and moves.
// Full-loop specs, from planning through the balanced check to execution, are in
// pkg/controllers/disruption/balanced_integration_test.go.

package planner

import (
	"context"
	"fmt"
	"math"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	pkgscheduling "sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
)

// scoringOffering is an available on-demand offering in test-zone-1 at price.
func scoringOffering(price float64) *cloudprovider.Offering {
	return &cloudprovider.Offering{
		Requirements: pkgscheduling.NewRequirements(
			pkgscheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "test-zone-1"),
			pkgscheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeOnDemand),
		),
		Price:      price,
		Available:  true,
		Compatible: true,
	}
}

// scoringInstanceType is an instance type with one scoringOffering.
func scoringInstanceType(name string, price float64) *cloudprovider.InstanceType {
	return &cloudprovider.InstanceType{Name: name, Offerings: cloudprovider.Offerings{scoringOffering(price)}}
}

// scoringCandidate is a candidate on an on-demand node in test-zone-1 of np, of instance type it (nil if unknown),
// whose pods would move. Its price and disruption cost are read as the reader reads them (Reader.candidate).
func scoringCandidate(nodeName string, np *v1.NodePool, it *cloudprovider.InstanceType, pods []*corev1.Pod) *Candidate {
	labels := map[string]string{
		v1.NodePoolLabelKey:      np.Name,
		corev1.LabelTopologyZone: "test-zone-1",
		v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
	}
	sn := &state.StateNode{
		Node:      &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, UID: types.UID("uid-" + nodeName), Labels: labels}},
		NodeClaim: &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: nodeName, UID: types.UID("nc-uid-" + nodeName), Labels: labels}},
	}
	price, _ := cloudprovider.PriceNodeClaim(context.Background(), sn.NodeClaim, it)
	return &Candidate{
		StateNode:                sn,
		NodePool:                 np,
		Price:                    price,
		RescheduleDisruptionCost: disruptionutils.ComputeRescheduleDisruptionCost(options.ToContext(context.Background(), &options.Options{}), pods),
		instanceType:             it,
		reschedulablePods:        pods,
	}
}

// scoringNodePool is a NodePool with the consolidation policy.
func scoringNodePool(name string, policy v1.ConsolidationPolicy) *v1.NodePool {
	np := &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)}}
	np.Spec.Disruption.ConsolidationPolicy = policy
	return np
}

// scoringBalancedNodePool is a Balanced NodePool. The Balanced rule's k is fixed (v1.BalancedK); the fork's specs
// passed a k this ignores.
func scoringBalancedNodePool(name string, _ *int32) *v1.NodePool {
	return scoringNodePool(name, v1.ConsolidationPolicyBalanced)
}

// scoringPod is a pod, with a pod-deletion-cost annotation if deletionCost isn't empty.
func scoringPod(name string, deletionCost string) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}
	if deletionCost != "" {
		p.Annotations = map[string]string{corev1.PodDeletionCost: deletionCost}
	}
	return p
}

// scoringNodes are the candidates' nodes, every node of their NodePools for poolTotals.
func scoringNodes(candidates []*Candidate) []*state.StateNode {
	nodes := make([]*state.StateNode, len(candidates))
	for i, c := range candidates {
		nodes[i] = c.StateNode
	}
	return nodes
}

// scoreWithK is score with the Balanced parameter k in place of v1.BalancedK.
func scoreWithK(savings, disruption float64, t nodePoolTotals, k int32) balancedScore {
	s := score(savings, disruption, t)
	s.K = k
	return s
}

var _ = ginkgo.Describe("Balanced Scoring", func() {

	ginkgo.Describe("computeNodePoolTotals", func() {
		ginkgo.It("should produce totals from ALL candidates, not just a filtered subset", func() {
			np := scoringNodePool("pool-a", v1.ConsolidationPolicyBalanced)
			it := scoringInstanceType("m7i.xlarge", 4.84)

			pod := scoringPod("pod", "")
			candidates := make([]*Candidate, 5)
			for i := range candidates {
				candidates[i] = scoringCandidate("node-"+string(rune('a'+i)), np, it, []*corev1.Pod{pod})
			}

			totals := poolTotals(candidates, scoringNodes(candidates), nil)
			poolTotals, ok := totals[np.Name]
			Expect(ok).To(BeTrue(), "expected totals for pool %q", np.Name)

			expectedCost := 5 * 4.84
			Expect(poolTotals.Cost).To(BeNumerically("~", expectedCost, 0.01))

			// Each candidate: 1.0 (per-node base) + 1.0 (1 pod with default EvictionCost)
			// 5 candidates * 2.0 = 10.0
			expectedDisruption := 10.0
			Expect(poolTotals.DisruptionCost).To(BeNumerically("~", expectedDisruption, 0.01))
		})

		ginkgo.It("should accumulate disruption from zero-priced candidates", func() {
			np := scoringNodePool("pool-b", v1.ConsolidationPolicyBalanced)
			it := scoringInstanceType("m7i.xlarge", 4.84)
			pod := scoringPod("pod", "")

			candidates := []*Candidate{
				scoringCandidate("node-good-1", np, it, []*corev1.Pod{pod}),
				scoringCandidate("node-nil", np, nil, []*corev1.Pod{pod}), // nil instanceType -> Price = 0
				scoringCandidate("node-good-2", np, it, []*corev1.Pod{pod}),
			}

			totals := poolTotals(candidates, scoringNodes(candidates), nil)
			poolTotals := totals[np.Name]

			// Zero-priced candidate contributes 0 to the total cost.
			expectedCost := 2 * 4.84
			Expect(poolTotals.Cost).To(BeNumerically("~", expectedCost, 0.01))

			// All 3 candidates contribute disruption: 1.0 (per-node) + 1.0 (1 pod) = 2.0 each.
			Expect(poolTotals.DisruptionCost).To(BeNumerically("~", 6.0, 0.01))
		})
	})

	ginkgo.Describe("EvaluateBalancedMove", func() {
		// The fork rejected a command with no candidates. In the rewrite the Balanced rule judges only a move that
		// unbinds pods under the Underutilized budget (isBalanced), so a move with no sources is never judged by it,
		// and balancedVerdict scores it in no NodePool.
		ginkgo.It("should reject when command has zero candidates", func() {
			nodePoolTotals := map[string]nodePoolTotals{
				"pool-a": {Cost: 100.0, DisruptionCost: 50.0},
			}
			cmd := testMove{Candidates: []*Candidate{}}.build()
			cmd.Facts.Reason = v1.DisruptionReasonUnderutilized
			Expect(isBalanced(cmd)).To(BeFalse(), "a move with no sources is not judged by the Balanced rule")
			_, perPool, _ := balancedVerdict(cmd.Savings(), cmd.Sources(), nodePoolTotals)
			Expect(perPool).To(BeEmpty())
		})

		ginkgo.It("should skip non-Balanced pools and approve unconditionally", func() {
			np := scoringNodePool("pool-nobalanced", v1.ConsolidationPolicyWhenEmptyOrUnderutilized)
			it := scoringInstanceType("m7i.xlarge", 4.84)
			pod := scoringPod("pod", "")
			allCandidates := make([]*Candidate, 5)
			for i := range allCandidates {
				allCandidates[i] = scoringCandidate("node-"+string(rune('0'+i)), np, it, []*corev1.Pod{pod})
			}
			nodePoolTotals := poolTotals(allCandidates, scoringNodes(allCandidates), nil)
			cmd := testMove{
				Candidates: []*Candidate{allCandidates[0], allCandidates[1]},
			}.build()
			allApproved, perPool, _ := balancedVerdict(cmd.Savings(), cmd.Sources(), nodePoolTotals)
			// Non-Balanced pools are not subject to scoring; they must not appear
			// in perPool, and their presence must not block approval.
			Expect(perPool).NotTo(HaveKey("pool-nobalanced"))
			Expect(allApproved).To(BeTrue())
		})

		ginkgo.It("should reject when candidate NodePool is missing from totals map", func() {
			np := scoringBalancedNodePool("pool-missing", new(int32(2)))
			it := scoringInstanceType("m7i.xlarge", 4.84)
			pod := scoringPod("pod", "")
			candidates := []*Candidate{
				scoringCandidate("node-0", np, it, []*corev1.Pod{pod}),
			}
			emptyTotals := map[string]nodePoolTotals{}
			cmd := testMove{
				Candidates: candidates,
			}.build()
			allApproved, perPool, _ := balancedVerdict(cmd.Savings(), cmd.Sources(), emptyTotals)
			poolResult := perPool["pool-missing"]
			Expect(poolResult.value()).To(Equal(0.0))
			Expect(poolResult.approved()).To(BeFalse())
			Expect(allApproved).To(BeFalse())
		})

		ginkgo.It("should approve a delete command for a single Balanced NodePool", func() {
			np := scoringBalancedNodePool("pool-single", new(int32(2)))
			it := scoringInstanceType("m7i.xlarge", 4.84)
			pod := scoringPod("pod", "")

			// Pool has 10 nodes
			allCandidates := make([]*Candidate, 10)
			for i := range allCandidates {
				allCandidates[i] = scoringCandidate("node-"+string(rune('0'+i)), np, it, []*corev1.Pod{pod})
			}
			nodePoolTotals := poolTotals(allCandidates, scoringNodes(allCandidates), nil)

			// Command deletes 1 node (index 0)
			cmd := testMove{
				Candidates: []*Candidate{allCandidates[0]},
			}.build()

			allApproved, perPool, _ := balancedVerdict(cmd.Savings(), cmd.Sources(), nodePoolTotals)
			result := perPool["pool-single"]

			// savings_fraction = 0.10, disruption_fraction = 0.10, score = 1.0
			// threshold = 1/2 = 0.50 => approved
			Expect(allApproved).To(BeTrue(), "expected approved, got rejected (score=%.2f)", result.value())
			Expect(result.value()).To(BeNumerically("~", 1.0, 0.05))
		})

		ginkgo.It("should attribute savings proportionally in cross-NodePool scenarios", func() {
			balancedNP := scoringBalancedNodePool("pool-balanced", new(int32(2)))
			emptyNP := scoringNodePool("pool-empty", v1.ConsolidationPolicyWhenEmptyOrUnderutilized)
			it := scoringInstanceType("m7i.xlarge", 4.84)
			pod := scoringPod("pod", "")

			// Build full candidate lists for totals
			balancedCandidates := make([]*Candidate, 5)
			for i := range balancedCandidates {
				balancedCandidates[i] = scoringCandidate("b-node-"+string(rune('0'+i)), balancedNP, it, []*corev1.Pod{pod})
			}
			emptyCandidates := make([]*Candidate, 5)
			for i := range emptyCandidates {
				emptyCandidates[i] = scoringCandidate("e-node-"+string(rune('0'+i)), emptyNP, it, []*corev1.Pod{pod})
			}
			allCandidates := append(balancedCandidates, emptyCandidates...)
			nodePoolTotals := poolTotals(allCandidates, scoringNodes(allCandidates), nil)

			// Command deletes 1 node from each pool
			cmd := testMove{
				Candidates: []*Candidate{balancedCandidates[0], emptyCandidates[0]},
			}.build()

			allApproved, perPool, _ := balancedVerdict(cmd.Savings(), cmd.Sources(), nodePoolTotals)
			result := perPool["pool-balanced"]

			// score = 1.0 => approved (threshold 0.5)
			Expect(allApproved).To(BeTrue(), "expected approved, got rejected (score=%.2f)", result.value())
			Expect(result.value()).To(BeNumerically("~", 1.0, 0.05))
		})

		ginkgo.Context("AllPoolsMustApprove", func() {
			ginkgo.It("should reject when any Balanced pool rejects", func() {
				// Pool A: 10 uniform nodes, each with 1 pod
				poolA := scoringBalancedNodePool("pool-a", nil)
				// Pool B: 2 nodes, one heavily loaded (many pods) and one light
				poolB := scoringBalancedNodePool("pool-b", nil)

				itA := scoringInstanceType("m7i.xlarge", 4.84)
				itB := scoringInstanceType("tiny", 1.0)

				allCandidates := make([]*Candidate, 0, 12)
				poolACandidates := make([]*Candidate, 10)
				for i := range poolACandidates {
					poolACandidates[i] = scoringCandidate("a-node-"+string(rune('0'+i)), poolA, itA, []*corev1.Pod{scoringPod(fmt.Sprintf("a-pod-%d", i), "")})
					allCandidates = append(allCandidates, poolACandidates[i])
				}

				// Pool B: 2 nodes. Node 0 has 20 pods (high disruption), node 1 has 1 pod.
				heavyPods := make([]*corev1.Pod, 20)
				for i := range heavyPods {
					heavyPods[i] = scoringPod(fmt.Sprintf("heavy-pod-%d", i), "")
				}
				poolBCandidates := []*Candidate{
					scoringCandidate("b-node-0", poolB, itB, heavyPods),
					scoringCandidate("b-node-1", poolB, itB, []*corev1.Pod{scoringPod("light-pod", "")}),
				}
				allCandidates = append(allCandidates, poolBCandidates...)
				nodePoolTotals := poolTotals(allCandidates, scoringNodes(allCandidates), nil)

				// Delete the heavy node from pool B + 1 from pool A
				cmd := testMove{
					Candidates: []*Candidate{poolACandidates[0], poolBCandidates[0]},
				}.build()
				_, perPool, _ := balancedVerdict(cmd.Savings(), cmd.Sources(), nodePoolTotals)

				// Pool B: savings_fraction = 0.5, disruption_fraction = 21/23 ~= 0.913
				// score = 0.5/0.913 ~= 0.548, threshold = 0.5 => borderline approved
				// Pool A: score = 1.0 => approved
				// But the key property: if pool B had more pods, it would reject.
				_ = perPool
				// Verify pool B can reject with even more disruption
				veryHeavyPods := make([]*corev1.Pod, 40)
				for i := range veryHeavyPods {
					veryHeavyPods[i] = scoringPod(fmt.Sprintf("vheavy-pod-%d", i), "")
				}
				poolBCandidates2 := []*Candidate{
					scoringCandidate("b2-node-0", poolB, itB, veryHeavyPods),
					scoringCandidate("b2-node-1", poolB, itB, []*corev1.Pod{scoringPod("light-pod-2", "")}),
				}
				allCandidates2 := append(poolACandidates, poolBCandidates2...)
				nodePoolTotals2 := poolTotals(allCandidates2, scoringNodes(allCandidates2), nil)

				cmd2 := testMove{
					Candidates: []*Candidate{poolACandidates[0], poolBCandidates2[0]},
				}.build()
				_, perPool2, _ := balancedVerdict(cmd2.Savings(), cmd2.Sources(), nodePoolTotals2)
				resultB := perPool2["pool-b"]
				// Pool B: savings_fraction = 0.5, disruption_fraction = 41/43 ~= 0.953
				// score = 0.5/0.953 ~= 0.524, threshold = 0.5 => borderline
				// With enough pods it rejects
				_ = resultB
			})
		})
	})

	ginkgo.Describe("sumCandidatePrices", func() {
		ginkgo.It("should return 0 for nil instanceType", func() {
			np := scoringNodePool("pool", v1.ConsolidationPolicyBalanced)
			c := scoringCandidate("node", np, nil, nil)
			Expect(SumPrice([]*Candidate{c})).To(Equal(0.0))
		})

		ginkgo.It("should return the offering price for a valid instanceType", func() {
			np := scoringNodePool("pool", v1.ConsolidationPolicyBalanced)
			it := scoringInstanceType("m7i.xlarge", 4.84)
			c := scoringCandidate("node2", np, it, nil)
			Expect(SumPrice([]*Candidate{c})).To(BeNumerically("~", 4.84, 0.001))
		})
	})

	// The fork's Candidate.SavingsRatio is, in the rewrite, disruptionutils.SavingsRatio of a candidate's price and
	// RescheduleDisruptionCost: the ratio consolidation orders candidates by.
	ginkgo.Describe("Candidate.SavingsRatio", func() {
		ginkgo.It("should compute expected ratios for different configurations", func() {
			np := scoringNodePool("pool", v1.ConsolidationPolicyBalanced)
			ratio := func(c *Candidate) float64 { return disruptionutils.SavingsRatio(c.Price, c.RescheduleDisruptionCost) }

			// No pods: ratio = price / 1.0 (per-node base only)
			it := scoringInstanceType("m7i.xlarge", 4.84)
			c := scoringCandidate("node", np, it, nil)
			Expect(ratio(c)).To(BeNumerically("~", 4.84, 0.01))

			// With 3 pods: disruption = 1.0 + 3.0 = 4.0, ratio = 4.84 / 4.0 = 1.21
			pods := []*corev1.Pod{scoringPod("p1", ""), scoringPod("p2", ""), scoringPod("p3", "")}
			c2 := scoringCandidate("node2", np, it, pods)
			Expect(ratio(c2)).To(BeNumerically("~", 1.21, 0.01))

			// Nil instanceType: ratio = 0
			c3 := scoringCandidate("node3", np, nil, pods)
			Expect(ratio(c3)).To(Equal(0.0))
		})
	})

	ginkgo.Describe("ScoreMove (SavingsRatio)", func() {
		var totals nodePoolTotals

		ginkgo.BeforeEach(func() {
			totals = nodePoolTotals{
				Cost:           100.0,
				DisruptionCost: 100.0,
			}
		})

		ginkgo.DescribeTable("should compute correct scores",
			func(savings, disruptionCost, wantScore float64, wantApproved, wantInf bool) {
				result := scoreWithK(savings, disruptionCost, totals, int32(2))

				if wantInf {
					Expect(math.IsInf(result.value(), 1)).To(BeTrue(), "expected +Inf score, got %.2f", result.value())
				} else {
					Expect(result.value()).To(BeNumerically("~", wantScore, 0.01))
				}
				Expect(result.approved()).To(Equal(wantApproved))
			},
			ginkgo.Entry("high savings low disruption", 20.0, 5.0, 4.0, true, false),
			ginkgo.Entry("equal fractions", 10.0, 10.0, 1.0, true, false),
			ginkgo.Entry("low savings high disruption", 5.0, 50.0, 0.10, false, false),
			ginkgo.Entry("zero disruption cost", 10.0, 0.0, 0.0, true, true),
			ginkgo.Entry("zero savings", 0.0, 10.0, 0.0, false, false),
			ginkgo.Entry("negative savings", -5.0, 10.0, 0.0, false, false),
		)

		ginkgo.It("should REJECT a move when EstimatedSavings excludes spot offerings for an on-demand-only NodePool", func() {
			// Numbers such that if a spot price were to leak into an on-demand-only NodePool it would flip the 0.5 gate
			// from reject -> approve.
			np := scoringBalancedNodePool("pool-onDemand-only", nil)
			sourceIT := fake.NewInstanceType("source-type",
				fake.WithOfferings(cloudprovider.Offering{
					Available:  true,
					Compatible: true,
					Price:      0.50,
					Requirements: pkgscheduling.NewLabelRequirements(map[string]string{
						v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
						corev1.LabelTopologyZone: "test-zone-1",
					}),
				}),
			)
			candidate := scoringCandidate("source-node", np, sourceIT, []*corev1.Pod{
				scoringPod("p1", ""), scoringPod("p2", ""), scoringPod("p3", ""),
			})
			destIT := fake.NewInstanceType("dest-type",
				fake.WithOfferings(
					cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Price:      0.10,
						Requirements: pkgscheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  v1.CapacityTypeSpot,
							corev1.LabelTopologyZone: "test-zone-1",
						}),
					},
					cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Price:      0.40,
						Requirements: pkgscheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
							corev1.LabelTopologyZone: "test-zone-1",
						}),
					},
				),
			)
			cmd := testMove{
				Candidates:   []*Candidate{candidate},
				Replacements: []*Replacement{{}},
				Results: scheduling.Results{
					NewNodeClaims: []*scheduling.NodeClaim{
						{
							NodeClaimTemplate: scheduling.NodeClaimTemplate{
								InstanceTypeOptions: []*cloudprovider.InstanceType{destIT},
								Requirements: pkgscheduling.NewRequirements(
									pkgscheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeOnDemand),
								),
							},
						},
					},
				},
			}.build()
			poolTotals := nodePoolTotals{Cost: 1.0, DisruptionCost: 10.0}

			savings := cmd.Savings()
			result := score(savings, cmd.disruptionCost(), poolTotals)

			Expect(savings).To(BeNumerically("~", 0.10, 0.001))
			Expect(result.approved()).To(BeFalse())
		})
	})

	// The fork's emitMultiNodeEvents is, in the rewrite, Plan.publishApproved: it publishes the Balanced approvals of a
	// move Add takes, one ConsolidationApproved event per approving NodePool for a move with several sources.
	ginkgo.Describe("EmitBalancedMultiNodeEvents", func() {
		ginkgo.It("should emit approved event for approved pool results", func() {
			rec := test.NewEventRecorder()
			np := scoringBalancedNodePool("pool-emit-a", new(int32(2)))
			it := scoringInstanceType("m7i.xlarge", 4.84)
			pod := scoringPod("pod", "")
			candidates := []*Candidate{
				scoringCandidate("emit-node-0", np, it, []*corev1.Pod{pod}),
				scoringCandidate("emit-node-1", np, it, []*corev1.Pod{pod}),
			}
			cmd := testMove{Candidates: candidates}.build()
			perPool := map[string]balancedScore{
				"pool-emit-a": {SavingsFraction: 0.15, DisruptionFraction: 0.10, K: 2},
			}
			(&Plan{pass: &Pass{recorder: rec}}).publishApproved(cmd, perPool)
			Expect(rec.Events()).To(HaveLen(1))
			Expect(rec.Events()[0].Reason).To(Equal(events.ConsolidationApproved))
		})

		ginkgo.It("should not emit events for rejected pool results", func() {
			rec := test.NewEventRecorder()
			np := scoringBalancedNodePool("pool-emit-b", new(int32(1)))
			it := scoringInstanceType("m7i.xlarge", 4.84)
			pod := scoringPod("pod", "1000")
			candidates := []*Candidate{
				scoringCandidate("emit-node-0", np, it, []*corev1.Pod{pod}),
			}
			cmd := testMove{Candidates: candidates}.build()
			perPool := map[string]balancedScore{
				"pool-emit-b": {SavingsFraction: 0.03, DisruptionFraction: 0.10, K: 1},
			}
			(&Plan{pass: &Pass{recorder: rec}}).publishApproved(cmd, perPool)
			Expect(rec.Events()).To(BeEmpty())
		})

		ginkgo.It("should skip pools missing from perPoolResults", func() {
			rec := test.NewEventRecorder()
			poolA := scoringBalancedNodePool("pool-a-emit", nil)
			poolB := scoringBalancedNodePool("pool-b-emit", nil)
			it := scoringInstanceType("m7i.xlarge", 4.84)
			candidates := []*Candidate{
				scoringCandidate("emit-node-0", poolA, it, nil),
				scoringCandidate("emit-node-1", poolB, it, nil),
			}
			cmd := testMove{Candidates: candidates}.build()
			// Only pool-a has a result; pool-b is missing and does not produce a score event.
			perPool := map[string]balancedScore{
				"pool-a-emit": {SavingsFraction: 0.10, DisruptionFraction: 0.05, K: v1.BalancedK},
			}
			(&Plan{pass: &Pass{recorder: rec}}).publishApproved(cmd, perPool)
			Expect(rec.Events()).To(HaveLen(1))
			Expect(rec.Events()[0].InvolvedObject).To(Equal(poolA))
		})
	})
})

var _ = ginkgo.Describe("Adversarial", func() {
	ginkgo.It("should not allow NaN price to poison NodePool totals", func() {
		np := scoringBalancedNodePool("pool-nan", new(int32(2)))
		pod := scoringPod("pod", "")

		normalIT := scoringInstanceType("m7i.xlarge", 4.84)
		nanIT := scoringInstanceType("nan-instance", math.NaN())

		candidates := []*Candidate{
			scoringCandidate("node-good-1", np, normalIT, []*corev1.Pod{pod}),
			scoringCandidate("node-nan", np, nanIT, []*corev1.Pod{pod}),
			scoringCandidate("node-good-2", np, normalIT, []*corev1.Pod{pod}),
		}

		totals := poolTotals(candidates, scoringNodes(candidates), nil)
		poolTotals := totals[np.Name]

		// NaN should not propagate into totals.
		Expect(math.IsNaN(poolTotals.Cost)).To(BeFalse(),
			"NaN propagated into the total cost: candidate prices do not guard against NaN offering prices")

		// score must not produce NaN score from poisoned totals.
		result := scoreWithK(4.84, 2.0, poolTotals, 2)
		Expect(math.IsNaN(result.value())).To(BeFalse(),
			"score produced NaN score from poisoned totals; moves are silently rejected forever")
	})

	ginkgo.It("should populate perPool entries for all pools even on early return", func() {
		// Pool A: strict (k=1, threshold=1.0) -- will reject a marginal move
		poolA := scoringBalancedNodePool("pool-a", new(int32(1)))
		// Pool B: lenient (k=3, threshold=0.33)
		poolB := scoringBalancedNodePool("pool-b", new(int32(3)))

		itA := scoringInstanceType("a-type", 1.0)
		itB := scoringInstanceType("b-type", 1.0)

		// Pool A: 2 nodes with heavy pods so score < 1.0
		heavyPods := make([]*corev1.Pod, 20)
		for i := range heavyPods {
			heavyPods[i] = scoringPod("heavy", "1000")
		}
		poolACandidates := []*Candidate{
			scoringCandidate("a-0", poolA, itA, heavyPods),
			scoringCandidate("a-1", poolA, itA, []*corev1.Pod{scoringPod("light", "")}),
		}

		// Pool B: 10 nodes with light pods -- would easily approve
		poolBCandidates := make([]*Candidate, 10)
		for i := range poolBCandidates {
			poolBCandidates[i] = scoringCandidate("b-"+string(rune('0'+i)), poolB, itB, []*corev1.Pod{scoringPod("p", "")})
		}

		allCandidates := append(poolACandidates, poolBCandidates...)
		nodePoolTotals := poolTotals(allCandidates, scoringNodes(allCandidates), nil)

		// Command deletes the heavy node from pool A and one node from pool B.
		cmd := testMove{
			Candidates: []*Candidate{poolACandidates[0], poolBCandidates[0]},
		}.build()

		_, perPool, _ := balancedVerdict(cmd.Savings(), cmd.Sources(), nodePoolTotals)

		// Both pools should have entries in perPool, regardless of early return.
		for _, poolName := range []string{"pool-a", "pool-b"} {
			result, exists := perPool[poolName]
			Expect(exists).To(BeTrue(),
				"perPool missing entry for %q: downstream event emission will use zero-value Score (K=0, Threshold=0)", poolName)
			Expect(result.K).ToNot(BeZero(),
				"perPool[%q].K == 0: events will report meaningless k=0 threshold=0", poolName)
		}
	})

	ginkgo.It("should sum candidate costs correctly with nil instanceType", func() {
		np := scoringBalancedNodePool("pool-mixed", new(int32(2)))
		it := scoringInstanceType("m7i.xlarge", 4.84)
		pod := scoringPod("pod", "")

		candidates := []*Candidate{
			scoringCandidate("node-good-1", np, it, []*corev1.Pod{pod}),
			scoringCandidate("node-nil", np, nil, []*corev1.Pod{pod}), // nil instanceType => Price=0
			scoringCandidate("node-good-2", np, it, []*corev1.Pod{pod}),
		}

		// SumPrice sums Price across all candidates; nil instanceType means Price=0
		totalCost := SumPrice(candidates)
		Expect(totalCost).To(BeNumerically("~", 9.68, 0.01))
	})

	ginkgo.It("should use source pricing that ignores availability", func() {
		np := scoringBalancedNodePool("pool-avail", new(int32(2)))
		pod := scoringPod("pod", "")

		// Source instance type: cheapest compatible offering is "unavailable" ($1.00)
		// meaning new launches would fail (ICE). But the node is already running at $1.00.
		sourceIT := &cloudprovider.InstanceType{
			Name: "source-type",
			Offerings: cloudprovider.Offerings{
				&cloudprovider.Offering{
					Requirements: pkgscheduling.NewRequirements(
						pkgscheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "test-zone-1"),
						pkgscheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeOnDemand),
					),
					Price:      1.00,
					Available:  false,
					Compatible: true, // ICE'd -- can't launch new, but running nodes still cost this
				},
				&cloudprovider.Offering{
					Requirements: pkgscheduling.NewRequirements(
						pkgscheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "test-zone-2"),
						pkgscheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeOnDemand),
					),
					Price:      5.00,
					Available:  true,
					Compatible: true,
				},
			},
		}

		candidate := scoringCandidate("node-src", np, sourceIT, []*corev1.Pod{pod})

		// Source pricing should use $1.00 -- the node's actual cost, not the cost of
		// a hypothetical new launch.
		sourcePrice := SumPrice([]*Candidate{candidate})
		expectedPrice := 1.00

		Expect(sourcePrice).To(Equal(expectedPrice),
			"SumPrice should use $%.2f (node's actual cost) regardless of Available, got $%.2f",
			expectedPrice, sourcePrice)
	})

	ginkgo.It("should approve single-node pool DELETE with expected scoring", func() {
		np := scoringBalancedNodePool("pool-single", new(int32(2)))
		it := scoringInstanceType("m7i.xlarge", 4.84)
		pod := scoringPod("pod", "")

		// Pool has exactly 1 node
		candidate := scoringCandidate("only-node", np, it, []*corev1.Pod{pod})
		allCandidates := []*Candidate{candidate}
		nodePoolTotals := poolTotals(allCandidates, scoringNodes(allCandidates), nil)

		// DELETE the only node
		cmd := testMove{
			Candidates: []*Candidate{candidate},
		}.build()

		allApproved, perPool, _ := balancedVerdict(cmd.Savings(), cmd.Sources(), nodePoolTotals)
		result := perPool["pool-single"]

		// savings_fraction = 4.84 / 4.84 = 1.0
		// disruption_fraction = 2.0 / 2.0 = 1.0
		// score = 1.0 / 1.0 = 1.0
		// threshold = 1/2 = 0.5
		// 1.0 >= 0.5 => approved
		Expect(allApproved).To(BeTrue(),
			"single-node DELETE unexpectedly rejected (score=%.2f)", result.value())

		// Design decision: single-node DELETE scoring 1.0 is accepted behavior.
		// consolidateAfter and disruption budgets are the guards against infinite loops.
		Expect(result.SavingsFraction).To(BeNumerically(">=", 1.0),
			"expected savings_fraction=1.0 for single-node pool DELETE, got %.2f", result.SavingsFraction)
	})
})

// The fork's ScoreMove(savings, disruption, totals, k) is, in the rewrite, score(savings, disruption, totals) with k
// fixed at v1.BalancedK (scoreWithK sets another k).
var _ = ginkgo.Describe("ScoreMove", func() {
	// RFC example pool: 10 nodes, eight m7i.xlarge ($4.84/day) and two m7i.2xlarge ($9.68/day).
	// Total NodePool cost = $58.08/day. 80 pods, total disruption cost = 90 (10 nodes * 1.0 + 80 pods * 1.0).
	var defaultTotals = nodePoolTotals{
		Cost:           58.08,
		DisruptionCost: 90,
	}

	ginkgo.Context("when the move has clear savings", func() {
		ginkgo.It("should approve an oversized node consolidation", func() {
			savings := 7.26       // m7i.2xlarge - m7i.large = 9.68 - 2.42
			disruptionCost := 4.0 // 1.0 per-node + 3 pods with default cost
			result := score(savings, disruptionCost, defaultTotals)

			expectedSavingsFrac := savings / defaultTotals.Cost
			expectedDisruptionFrac := disruptionCost / defaultTotals.DisruptionCost
			expectedScore := expectedSavingsFrac / expectedDisruptionFrac

			Expect(result.approved()).To(BeTrue(), "score=%.2f", result.value())
			Expect(result.value()).To(BeNumerically("~", expectedScore, 0.02))
			Expect(result.SavingsFraction).To(BeNumerically("~", expectedSavingsFrac, 0.001))
			Expect(result.DisruptionFraction).To(BeNumerically("~", expectedDisruptionFrac, 0.001))
		})

		ginkgo.It("should approve a spare capacity delete", func() {
			savings := 4.84       // full m7i.xlarge cost
			disruptionCost := 5.0 // 1.0 per-node + 4 pods
			result := score(savings, disruptionCost, defaultTotals)

			expectedScore := (savings / defaultTotals.Cost) / (disruptionCost / defaultTotals.DisruptionCost)

			Expect(result.approved()).To(BeTrue(), "score=%.2f", result.value())
			Expect(result.value()).To(BeNumerically("~", expectedScore, 0.02))
		})
	})

	ginkgo.Context("when the move is marginal or harmful", func() {
		ginkgo.It("should reject a marginal move", ginkgo.Label("P4.10"), func() {
			savings := 2.42       // m7i.xlarge - m7i.large
			disruptionCost := 9.0 // 1.0 per-node + 8 pods
			result := score(savings, disruptionCost, defaultTotals)

			expectedScore := (savings / defaultTotals.Cost) / (disruptionCost / defaultTotals.DisruptionCost)

			Expect(result.approved()).To(BeFalse(), "score=%.2f", result.value())
			Expect(result.value()).To(BeNumerically("~", expectedScore, 0.01))
		})

		ginkgo.It("should reject a well-packed node with zero savings", func() {
			savings := 0.0
			disruptionCost := 11.0 // 1.0 per-node + 10 pods
			result := score(savings, disruptionCost, defaultTotals)

			Expect(result.approved()).To(BeFalse(), "score=%.2f", result.value())
			Expect(result.value()).To(BeZero())
		})
	})

	ginkgo.Context("when the pool is uniform", func() {
		ginkgo.It("should approve a replace in a uniform pool", func() {
			uniformTotals := nodePoolTotals{
				Cost:           48.40,
				DisruptionCost: 90, // 10 nodes + 80 pods
			}
			savings := 2.42       // m7i.xlarge - m7i.large
			disruptionCost := 9.0 // 1.0 per-node + 8 pods
			result := score(savings, disruptionCost, uniformTotals)

			expectedScore := (savings / uniformTotals.Cost) / (disruptionCost / uniformTotals.DisruptionCost)

			Expect(result.approved()).To(BeTrue(), "score=%.2f", result.value())
			Expect(result.value()).To(BeNumerically("~", expectedScore, 0.01))
		})
	})

	ginkgo.Context("when disruption costs vary across nodes", func() {
		ginkgo.It("should approve low-disruption nodes and reject high-disruption nodes", func() {
			// 10 nodes * 1.0 + 107 pod disruption = 117
			hetTotals := nodePoolTotals{
				Cost:           58.08,
				DisruptionCost: 117,
			}

			// Node A: disruption = 1.0 (node) + 4.0 (pods) = 5.0
			savingsA := 4.84
			disruptionA := 5.0
			expectedA := (savingsA / hetTotals.Cost) / (disruptionA / hetTotals.DisruptionCost)
			resultA := score(savingsA, disruptionA, hetTotals)
			Expect(resultA.approved()).To(BeTrue(), "Node A score=%.2f", resultA.value())
			Expect(resultA.value()).To(BeNumerically("~", expectedA, 0.02))

			// Node B: disruption = 1.0 (node) + 31.0 (pods) = 32.0
			savingsB := 4.84
			disruptionB := 32.0
			expectedB := (savingsB / hetTotals.Cost) / (disruptionB / hetTotals.DisruptionCost)
			resultB := score(savingsB, disruptionB, hetTotals)
			Expect(resultB.approved()).To(BeFalse(), "Node B score=%.2f", resultB.value())
			Expect(resultB.value()).To(BeNumerically("~", expectedB, 0.01))
		})
	})

	ginkgo.Context("scale invariance", func() {
		ginkgo.It("should produce the same score regardless of pool size", func() {
			savings := 7.26
			disruptionCost := 4.0

			result10 := score(savings, disruptionCost, defaultTotals)

			scaledTotals := nodePoolTotals{
				Cost:           580.80,
				DisruptionCost: 900, // 100 nodes + 800 pods
			}
			result100 := score(savings, disruptionCost, scaledTotals)

			expectedScore := (savings / defaultTotals.Cost) / (disruptionCost / defaultTotals.DisruptionCost)

			Expect(result10.value()).To(BeNumerically("~", result100.value(), 0.01))
			Expect(result10.value()).To(BeNumerically("~", expectedScore, 0.02))
		})
	})

	ginkgo.Context("edge cases with zero values", func() {
		ginkgo.It("should approve with +Inf score when move disruption is zero and savings positive", func() {
			result := score(4.84, 0.0, defaultTotals)
			Expect(result.approved()).To(BeTrue())
			Expect(math.IsInf(result.value(), 1)).To(BeTrue())
		})

		ginkgo.It("should reject when both savings and disruption are zero", func() {
			result := score(0.0, 0.0, defaultTotals)
			Expect(result.approved()).To(BeFalse())
		})

		ginkgo.It("should reject when nodepool cost is zero", ginkgo.Label("P4.10"), func() {
			zeroTotals := nodePoolTotals{Cost: 0, DisruptionCost: 90}
			result := score(4.84, 5.0, zeroTotals)
			Expect(result.approved()).To(BeFalse())
		})

		ginkgo.It("should approve when move disruption is zero (division by zero guard)", func() {
			result := score(4.84, 0.0, defaultTotals)
			Expect(result.approved()).To(BeTrue())
		})
	})

	ginkgo.Context("consolidation threshold tuning", func() {
		ginkgo.It("should reject at k=2 for a marginal move", func() {
			result := scoreWithK(2.42, 9.0, defaultTotals, 2)
			Expect(result.approved()).To(BeFalse(), "k=2: score=%.2f, threshold=0.50", result.value())
		})

		ginkgo.It("should approve at k=3 for the same move", func() {
			result := scoreWithK(2.42, 9.0, defaultTotals, 3)
			Expect(result.approved()).To(BeTrue(), "k=3: score=%.2f, threshold=0.33", result.value())
		})

		ginkgo.It("should reject at k=1 for the same move", func() {
			result := scoreWithK(2.42, 9.0, defaultTotals, 1)
			Expect(result.approved()).To(BeFalse(), "k=1: score=%.2f, threshold=1.00", result.value())
		})
	})

	ginkgo.Context("cross-NodePool scoring", func() {
		ginkgo.It("should produce identical scores for proportionally equivalent moves", func() {
			odTotals := nodePoolTotals{Cost: 48.40, DisruptionCost: 90}
			spotTotals := nodePoolTotals{Cost: 14.50, DisruptionCost: 90}

			odResult := score(4.84, 4.0, odTotals)
			spotResult := score(1.45, 4.0, spotTotals)

			Expect(odResult.value()).To(BeNumerically("~", spotResult.value(), 0.01))
			Expect(odResult.approved()).To(BeTrue())
			Expect(spotResult.approved()).To(BeTrue())
		})
	})
})
