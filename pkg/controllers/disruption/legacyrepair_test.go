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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// legacyCheckNames are the names of a move's checks.
func legacyCheckNames(m *planner.Move) []string {
	return lo.Map(m.Checks(), func(c planner.Check, _ int) string { return c.Name })
}

var _ = Describe("Legacy repair", func() {
	var nodePool *v1.NodePool

	labels := func() map[string]string {
		return map[string]string{v1.NodePoolLabelKey: nodePool.Name, v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: "test-zone-1a"}
	}
	// node makes an initialized node in the NodePool, unhealthy since now if unhealthy is true.
	node := func(unhealthy bool) (*v1.NodeClaim, *corev1.Node) {
		nc, n := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels(), Finalizers: []string{v1.TerminationFinalizer}}})
		ExpectApplied(ctx, env.Client, nc, n)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{n}, []*v1.NodeClaim{nc})
		if unhealthy {
			n = ExpectExists(ctx, env.Client, n)
			n.Status.Conditions = append(n.Status.Conditions, corev1.NodeCondition{
				Type: "BadNode", Status: corev1.ConditionFalse, LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			ExpectApplied(ctx, env.Client, n)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
		}
		return nc, n
	}
	// deleting reports whether the NodeClaim's deletion was requested.
	deleting := func(nc *v1.NodeClaim) bool {
		return !ExpectExists(ctx, env.Client, nc).DeletionTimestamp.IsZero()
	}
	// drainStarted reports whether a move's drain of the NodeClaim has started: its deadline is stamped.
	legacyDrainStarted := func(nc *v1.NodeClaim) bool {
		_, ok := ExpectExists(ctx, env.Client, nc).Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]
		return ok
	}
	// run runs a pass of legacy repair, and carries out every move it started: until its drain starts, the clock
	// steps past MinDrainTime; once it has, the drain's evictions complete, at that time.
	run := func() []*planner.Move {
		ExpectSingletonReconciled(ctx, disruptionController)
		moves := steps().Moves()
		for _, m := range moves {
			nc := m.Sources()[0].NodeClaim
			for range 20 {
				ExpectStepReconciled(nc)
				if moveFor(nc) == nil {
					break
				}
				if !legacyDrainStarted(nc) {
					env.Clock.Step(termination.MinDrainTime)
					continue
				}
				ExpectEvictionsCompleted(m)
			}
			Expect(moveFor(nc)).To(BeNil())
		}
		return moves
	}

	BeforeEach(func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{LegacyNodeRepair: new(true), FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
		})
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "100%"}}}}})
		ExpectApplied(ctx, env.Client, nodePool)
		// Legacy repair runs alone, so the specs see its moves only (no emptiness of the healthy nodes).
		disruptionController = disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, nodePoolBackoff, clusterCost,
			disruption.WithExecutor(newExecutor()), disruption.WithRounds(planner.Rounds{First: []planner.Method{disruption.NewLegacyRepair(cloudProvider, env.Clock)}}))
	})

	It("is the repair method --legacy-node-repair registers", Label("P3.17"), func() {
		rounds := newRounds()
		Expect(rounds.First[0]).To(BeAssignableToTypeOf(&disruption.LegacyRepair{}))
		Expect(lo.ContainsBy(append(rounds.First, rounds.Second...), func(m planner.Method) bool {
			_, ok := m.(*disruption.Repair)
			return ok
		})).To(BeFalse())
	})
	It("deletes a node unhealthy past its toleration as a move, draining it at once", Label("P2.30", "P3.17"), func() {
		nc, n := node(true)
		bindPodTo(n, nil)
		env.Clock.Step(31 * time.Minute)
		moves := run()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Facts.Reason).To(Equal(v1.DisruptionReasonUnhealthy))
		Expect(moves[0].TerminateFirst).To(Equal(planner.TerminateFirstLegacyRepair))
		// Its pod needs a node provisioning would launch, so the move plans one, and its required checks are there.
		Expect(moves[0].Refills).To(HaveLen(1))
		Expect(legacyCheckNames(moves[0])).To(ContainElements(planner.CheckSources, planner.CheckBudget, planner.CheckDestinations, planner.CheckEmpty, disruption.CheckBreaker))

		Expect(deleting(nc)).To(BeTrue())
		nc = ExpectExists(ctx, env.Client, nc)
		Expect(nc.Annotations).To(HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, env.Clock.Now().Format(time.RFC3339)))
		ExpectMetricCounterValue(disruption.NodeClaimsUnhealthyDisruptedTotal, 1, map[string]string{
			"condition": "bad_node", metrics.NodePoolLabel: nodePool.Name, metrics.TerminationModeLabel: metrics.TerminationModeForceful,
		})
	})
	It("doesn't act before the toleration passes", Label("P2.30"), func() {
		nc, _ := node(true)
		env.Clock.Step(29 * time.Minute)
		Expect(run()).To(BeEmpty())
		Expect(deleting(nc)).To(BeFalse())
	})
	It("waits for the Unhealthy budget, which the legacy controller ignored", Label("P2.30", "P3.2"), func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0", Reasons: []v1.DisruptionReason{v1.DisruptionReasonUnhealthy}}, {Nodes: "100%"}}
		ExpectApplied(ctx, env.Client, nodePool)
		nc, _ := node(true)
		env.Clock.Step(31 * time.Minute)
		Expect(run()).To(BeEmpty())
		Expect(deleting(nc)).To(BeFalse())
	})
	It("deletes no more nodes at once than the budget allows", Label("P4.5"), func() {
		// A budget that names no reason doesn't apply to Unhealthy (the API defaults its reasons), so it is named.
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1", Reasons: []v1.DisruptionReason{v1.DisruptionReasonUnhealthy}}}
		ExpectApplied(ctx, env.Client, nodePool)
		for range 9 {
			node(false)
		}
		a, _ := node(true)
		b, _ := node(true)
		env.Clock.Step(31 * time.Minute)
		Expect(run()).To(HaveLen(1))
		Expect(deleting(a) != deleting(b)).To(BeTrue())
	})
	It("ignores the node's do-not-disrupt annotation", func() {
		nc, n := node(true)
		n = ExpectExists(ctx, env.Client, n)
		n.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "true"}
		ExpectApplied(ctx, env.Client, n)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
		env.Clock.Step(31 * time.Minute)
		Expect(run()).To(HaveLen(1))
		Expect(deleting(nc)).To(BeTrue())
	})
	It("stops while more than 20% of the NodePool's nodes are unhealthy", Label("P2.30"), func() {
		for range 7 {
			node(false)
		}
		var unhealthy []*v1.NodeClaim
		for range 3 {
			nc, _ := node(true)
			unhealthy = append(unhealthy, nc)
		}
		env.Clock.Step(31 * time.Minute)
		Expect(run()).To(BeEmpty())
		for _, nc := range unhealthy {
			Expect(deleting(nc)).To(BeFalse())
		}
	})
})
