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
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Moves that relocate pods check their destinations", func() {
	It("stops a drift move when a pod on the source can no longer be placed", func() {
		nodePool := backoffNodePool()
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		nc, node, pod := driftedNodeClaimAndNode(nodePool.Name, -time.Hour, rs)
		ExpectApplied(ctx, env.Client, nodePool, nc, node, pod)
		ExpectManualBinding(ctx, env.Client, pod, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})

		moves := generateMoves(plannerMethod[*disruption.Drift]())
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Launches()).To(HaveLen(1))

		// After planning, a pod that no node can take binds to the source.
		bindPodTo(node, map[string]string{deviceLabel: "nowhere"})
		expectStoppedBy(executeMoves(moves...), planner.CheckDestinations, node)
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
	})
	Context("Planned launches", func() {
		var move *planner.Move
		BeforeEach(func() {
			// The NodePool offers gpu-a and gpu-b nodes; the drifted node's pod needs gpu-b, so drift plans a gpu-b
			// replacement.
			nodePool := backoffNodePool()
			nodePool.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{
				Key: deviceLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{"gpu-a", "gpu-b"},
			}}
			nc, node, _ := driftedNodeClaimAndNode(nodePool.Name, -time.Hour, nil)
			ExpectApplied(ctx, env.Client, nodePool, nc, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
			bindPodTo(node, map[string]string{deviceLabel: "gpu-b"})

			moves := generateMoves(plannerMethod[*disruption.Drift]())
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Launches()).To(HaveLen(1))
			Expect(moves[0].Launches()[0].Requirements.Get(deviceLabel).Values()).To(ConsistOf("gpu-b"))
			move = moves[0]
		})
		It("starts the move while its launch still fits its pods", func() {
			out := executeMoves(move)
			Expect(out.Stopped).To(BeEmpty())
			Expect(out.Started).To(HaveLen(1))
		})
		It("stops the move when its pods need other labels than the launch it planned", func() {
			// The move was planned while the pod needed gpu-a, as when a method derives the selector from an annotation
			// that changed after planning: the launch has the right count, instance types and cost, and the wrong label.
			move.Launches()[0].Requirements[deviceLabel] = scheduling.NewRequirement(deviceLabel, corev1.NodeSelectorOpIn, "gpu-a")
			expectStoppedBy(executeMoves(move), planner.CheckDestinations, move.Sources()[0].Node)
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
		})
	})
	Context("Before step 2", func() {
		var nc *v1.NodeClaim
		var dest *corev1.Node
		var move *planner.Move
		BeforeEach(func() {
			// A drifted node has two pods: one only the gpu node can take, and one only a new node can take (the
			// NodePool's new nodes carry a label the gpu node doesn't).
			nodePool := backoffNodePool()
			nodePool.Spec.Template.Labels = map[string]string{"example.com/generation": "new"}
			var node *corev1.Node
			nc, node, _ = driftedNodeClaimAndNode(nodePool.Name, -time.Hour, nil)
			var destNC *v1.NodeClaim
			destNC, dest = test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					deviceLabel:                    "gpu",
					corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
					v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
					corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
				}},
				Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID(), Allocatable: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1500m"), corev1.ResourcePods: resource.MustParse("10"),
				}},
			})
			ExpectApplied(ctx, env.Client, nodePool, nc, node, destNC, dest)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
				[]*corev1.Node{node, dest}, []*v1.NodeClaim{nc, destNC})
			bindPodTo(node, map[string]string{deviceLabel: "gpu"})
			bindPodTo(node, map[string]string{"example.com/generation": "new"})

			ExpectSingletonReconciled(ctx, disruptionController)
			moves := steps().Moves()
			Expect(moves).To(HaveLen(1))
			move = moves[0]
			Expect(move.Launches()).To(HaveLen(1))
			ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, move)
		})
		It("drains and deletes the source when its pods still fit the destination and the replacement", func() {
			ExpectStepsReconciled(nc)
			Expect(steps().Moves()).To(BeEmpty())
			ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nc)
			ExpectNotFound(ctx, env.Client, nc)
		})
		It("stops the move when a destination is relabelled while the replacement starts", func() {
			dest = ExpectExists(ctx, env.Client, dest)
			delete(dest.Labels, deviceLabel)
			ExpectApplied(ctx, env.Client, dest)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(dest))

			ExpectStepsReconciled(nc)
			Expect(steps().Moves()).To(BeEmpty())
			nc = ExpectExists(ctx, env.Client, nc)
			Expect(nc.DeletionTimestamp.IsZero()).To(BeTrue())
		})
	})
	Context("Static drift", func() {
		var nodePool *v1.NodePool
		var nc *v1.NodeClaim
		var node *corev1.Node
		BeforeEach(func() {
			// The NodePool's template moved from the gpu device to fpga, which is what drifted its node.
			nodePool = test.StaticNodePool(v1.NodePool{Spec: v1.NodePoolSpec{
				Replicas:   new(int64(1)),
				Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "100%"}}},
				Template:   v1.NodeClaimTemplate{ObjectMeta: v1.ObjectMeta{Labels: map[string]string{deviceLabel: "fpga"}}},
			}})
			nc, node = test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					deviceLabel:                    "gpu",
					corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
					v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
					corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
				}},
				Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID(), Allocatable: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("12"),
				}},
			})
			nc.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
			ExpectApplied(ctx, env.Client, nodePool, nc, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
		})
		It("stops a static drift move when a pod on the source can't go to the template's replacement", func() {
			bindPodTo(node, map[string]string{deviceLabel: "gpu"})
			ExpectSingletonReconciled(ctx, disruptionController)
			Expect(steps().Moves()).To(BeEmpty())
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
			node = ExpectExists(ctx, env.Client, node)
			Expect(lo.ContainsBy(node.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) })).To(BeFalse())
		})
		It("replaces the node when its pods fit the template's replacement", func() {
			bindPodTo(node, nil)
			ExpectSingletonReconciled(ctx, disruptionController)
			moves := steps().Moves()
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Launches()).To(HaveLen(1))
			Expect(moves[0].Launches()[0].IsStaticNodeClaim).To(BeTrue())
		})
	})
})
