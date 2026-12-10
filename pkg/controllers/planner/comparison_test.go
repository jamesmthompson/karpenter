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

package planner_test

// Specs that pin what the fork does today in cases behavior_comparison.md (section 5, "Tests to add") lists as
// untested, including where that behavior is a known gap.

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("Behavior comparison", func() {
	// behavior_comparison.md section 5, item 9.
	It("creates a NodeClaim provisioning simulated before a consolidation move launched in the same NodePool, taking the NodePool over limits.nodes", Label("P1.6", "P1.21", "P7.2"), func() {
		general4x16 := instanceType("general-4x16", "4", "16Gi", 0.192)
		general8x32 := instanceType("general-8x32", "8", "32Gi", 0.384)
		pricesFor(general4x16, general8x32)
		nodePool := test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: "default"},
			Spec: v1.NodePoolSpec{
				Limits: v1.Limits{resources.Node: resource.MustParse("2")},
				Disruption: v1.Disruption{
					ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
					Budgets:             []v1.Budget{{Nodes: "100%"}},
					ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
				},
			},
		})
		// Node A is an 8-cpu node whose one small pod fits on a cheaper 4-cpu node: single-node consolidation replaces
		// it. Pod P is pending and needs an 8-cpu, 32 GiB node of its own.
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		podA := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownedBy(rs)}, ResourceRequirements: requests("250m", "4Gi")})
		ncA, nodeA := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: nodeLabels(nodePool, general8x32)},
			Status:     v1.NodeClaimStatus{Allocatable: general8x32.Allocatable(), Capacity: general8x32.Capacity},
		})
		ncA.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		ExpectApplied(ctx, env.Client, nodePool, ncA, nodeA, podA)
		ExpectManualBinding(ctx, env.Client, podA, nodeA)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
			[]*corev1.Node{nodeA}, []*v1.NodeClaim{ncA})
		podP := test.UnschedulablePod(test.PodOptions{
			ObjectMeta:           metav1.ObjectMeta{OwnerReferences: ownedBy(rs)},
			NodeSelector:         map[string]string{corev1.LabelInstanceTypeStable: general8x32.Name},
			ResourceRequirements: requests("1", "30Gi"),
		})

		// The consolidation move (the test method consolidating) waits 15 s before step 1. P arrives meanwhile, and provisioning simulates its batch
		// while the NodePool has one node of two: room for P's NodeClaim. The destinations check before step 1 judges
		// only the move's pods, so P doesn't stop the move, which then launches A's replacement. A counts until it is
		// deleted, so the NodePool is at its limit.
		var results pscheduling.Results
		exec := newExecutor()
		res := consolidationPass(exec, consolidating(), func() {
			ExpectApplied(ctx, env.Client, podP)
			var err error
			results, err = prov.Simulate(ctx)
			Expect(err).ToNot(HaveOccurred())
		})
		Expect(results.NewNodeClaims).To(HaveLen(1))
		Expect(res.Started).To(HaveLen(1))
		moves := exec.Steps().Moves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Facts.Reason).To(Equal(v1.DisruptionReasonUnderutilized))
		Expect(moves[0].Launches()).To(HaveLen(1))
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(2))

		// Provisioning acts on its simulation without rechecking it. Its create-time check only refuses a NodePool
		// already over its limits, so it creates P's NodeClaim: three against a limit of two.
		Expect(planner.NewProvisioning(exec).PlanProvisioning(ctx, results)).To(Succeed())
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(3))
	})
})
