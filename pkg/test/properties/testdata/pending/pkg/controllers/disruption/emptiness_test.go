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

// nolint:gosec
package disruption_test

import (
	"sort"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Emptiness", func() {
	var nodePool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodeClaim *v1.NodeClaim
	var nodeClaim2 *v1.NodeClaim
	var nodes []*corev1.Node
	var node *corev1.Node
	var node2 *corev1.Node

	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Disruption: v1.Disruption{
					ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
					ConsolidationPolicy: v1.ConsolidationPolicyWhenEmpty,
					// Disrupt away!
					Budgets: []v1.Budget{{
						Nodes: "100%",
					}},
				},
			},
		})
		nodeClaims, nodes = test.NodeClaimsAndNodes(2, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: leastExpensiveSpotInstance.Name,
					v1.CapacityTypeLabelKey:        leastExpensiveSpotOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
					corev1.LabelTopologyZone:       leastExpensiveSpotOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
				},
			},
			Status: v1.NodeClaimStatus{
				Allocatable: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU:  resource.MustParse("32"),
					corev1.ResourcePods: resource.MustParse("100"),
				},
			},
		})
		nodeClaim, nodeClaim2 = nodeClaims[0], nodeClaims[1]
		node, node2 = nodes[0], nodes[1]
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		nodeClaim2.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		disruption.EligibleNodes.Reset()
	})
	// Waiting for drift's port (phase 5): these need drift in the planner pass's first round.
	Context("Emptiness", func() {
		It("can delete empty and drifted nodes", func() {
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)

			// inform cluster state about nodes and nodeclaims
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			ExpectSingletonReconciled(ctx, disruptionController)
			ExpectQueueReconciled(nodeClaim)

			// The node is both empty and drifted. Drift runs before Emptiness in
			// the method list, so it claims the node. Verify deletion succeeds and
			// the metric reflects "drifted" as the reason.
			ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim)
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(0))
			Expect(ExpectNodes(ctx, env.Client)).To(HaveLen(0))
			ExpectNotFound(ctx, env.Client, nodeClaim, node)
			ExpectMetricGaugeValue(disruption.EligibleNodes, 1, map[string]string{
				metrics.ReasonLabel: "drifted",
			})
		})
		It("doesn't generate when a drift move needs the NodePool's whole budget", Label("P3.3", "P6.6"), func() {
			// node is drifted, node2 empty; the budget allows one disruption. The drift move outranks every emptiness
			// move and needs that one, so emptiness doesn't generate.
			nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node, nodeClaim2, node2)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node, node2}, []*v1.NodeClaim{nodeClaim, nodeClaim2})
			resetCounters()
			ExpectSingletonReconciled(ctx, disruptionController)

			expectCounter("generation-skipped/empty", 1)
			moves := queue.GetMoves()
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Reason()).To(Equal(v1.DisruptionReasonDrifted))
			Expect(moves[0].SourceNodeNames()).To(ConsistOf(node.Name))
			ExpectTaintedNodeCount(ctx, env.Client, 1)
		})
		It("generates when the drift move leaves budget for an emptiness move", Label("P3.3"), func() {
			// As above, but the budget allows two disruptions: emptiness generates, and node2's move runs too.
			nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "2"}}
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node, nodeClaim2, node2)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node, node2}, []*v1.NodeClaim{nodeClaim, nodeClaim2})
			resetCounters()
			ExpectSingletonReconciled(ctx, disruptionController)

			expectCounter("generation-skipped/empty", 0)
			moves := queue.GetMoves()
			Expect(lo.Map(moves, func(m *disruption.Move, _ int) v1.DisruptionReason { return m.Reason() })).To(
				ConsistOf(v1.DisruptionReasonDrifted, v1.DisruptionReasonEmpty))
			ExpectTaintedNodeCount(ctx, env.Client, 2)
		})
	})
})
