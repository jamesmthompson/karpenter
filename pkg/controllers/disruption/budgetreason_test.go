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
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// deprecatedLabel marks the nodes the test-only deprecation method replaces.
const deprecatedLabel = "test.karpenter.sh/deprecated"

// deprecatedReason is the test-only deprecation method's reason. Its budget reason is Drifted.
const deprecatedReason v1.DisruptionReason = "Deprecated"

// deprecation is a test-only method that replaces nodes labelled deprecatedLabel, as drift replaces drifted nodes. It
// reports under its own reason and counts against the Drifted budgets.
type deprecation struct {
	disruption.Checks
}

func (d *deprecation) Reason() v1.DisruptionReason       { return deprecatedReason }
func (d *deprecation) BudgetReason() v1.DisruptionReason { return v1.DisruptionReasonDrifted }
func (d *deprecation) Class() string                     { return disruption.EventualDisruptionClass }
func (d *deprecation) ConsolidationType() string         { return "" }
func (d *deprecation) Priority() disruption.Priority     { return disruption.PriorityDrift }
func (d *deprecation) Delay() time.Duration              { return 0 }

func (d *deprecation) ShouldDisrupt(_ context.Context, c *disruption.Candidate) bool {
	return c.Labels()[deprecatedLabel] == "true"
}

func (d *deprecation) Generate(ctx context.Context, budgets disruption.BudgetsLeft, candidates ...*disruption.Candidate) ([]*disruption.Move, error) {
	for _, c := range candidates {
		if budgets.Covers([]*disruption.Candidate{c}, d.BudgetReason()) != nil {
			continue
		}
		results, _, err := disruption.SimulateSchedulingWithReservedFallback(ctx, d.Reader(), c, false, disruption.SimulationOptions{})
		if err != nil {
			return nil, err
		}
		if !results.AllNonPendingPodsScheduled() {
			continue
		}
		launches := make([]*disruption.Replacement, 0, len(results.NewNodeClaims))
		for _, nc := range results.NewNodeClaims {
			launches = append(launches, &disruption.Replacement{NodeClaim: nc})
		}
		return []*disruption.Move{newDeprecationMove(d, c, launches, results)}, nil
	}
	return nil, nil
}

// deprecatedNodeClaimAndNode is a non-empty node labelled deprecated, not drifted, in nodePool.
func deprecatedNodeClaimAndNode(nodePoolName string, rs *appsv1.ReplicaSet) (*v1.NodeClaim, *corev1.Node, *corev1.Pod) {
	nc, node, pod := driftedNodeClaimAndNode(nodePoolName, -time.Hour, rs)
	Expect(nc.StatusConditions().Clear(v1.ConditionTypeDrifted)).To(Succeed())
	node.Labels[deprecatedLabel] = "true"
	return nc, node, pod
}

var _ = Describe("A method that shares drift's budget under its own reason", func() {
	var nodePool *v1.NodePool
	var rs *appsv1.ReplicaSet
	var controller *disruption.Controller

	BeforeEach(func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodePoolDriftBackoff: new(true)}}))
		nodePool = backoffNodePool()
		rs = test.ReplicaSet()
		// A drifted node keeps the NodePool's drift back-off from being cleared at the start of each pass. The method
		// doesn't act on it, and drift isn't installed. It is tainted, so it can't take the deprecated node's pod.
		driftedNC, driftedNode, _ := driftedNodeClaimAndNode(nodePool.Name, -time.Hour, nil)
		driftedNode.Spec.Taints = []corev1.Taint{{Key: "test.karpenter.sh/full", Effect: corev1.TaintEffectNoSchedule}}
		ExpectApplied(ctx, env.Client, rs, nodePool, driftedNC, driftedNode)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{driftedNode}, []*v1.NodeClaim{driftedNC})
		checks := disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost)
		controller = newController(env.Client, prov, queue, false, &deprecation{Checks: checks})
	})
	apply := func() (*v1.NodeClaim, *corev1.Node) {
		nc, node, pod := deprecatedNodeClaimAndNode(nodePool.Name, rs)
		ExpectApplied(ctx, env.Client, nc, node, pod)
		ExpectManualBinding(ctx, env.Client, pod, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
		return nc, node
	}

	It("counts against the Drifted budget", func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0", Reasons: []v1.DisruptionReason{v1.DisruptionReasonDrifted}}, {Nodes: "100%"}}
		ExpectApplied(ctx, env.Client, nodePool)
		apply()
		ExpectSingletonReconciled(ctx, controller)
		Expect(queue.GetMoves()).To(BeEmpty())
	})
	It("reports under its own reason, and a failed launch doesn't trip drift back-off", func() {
		nc, _ := apply()
		ExpectSingletonReconciled(ctx, controller)
		cmds := queue.GetMoves()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Reason()).To(Equal(deprecatedReason))
		Expect(cmds[0].BudgetReason()).To(Equal(v1.DisruptionReasonDrifted))
		Expect(cmds[0].Launches()).To(HaveLen(1))

		// The source's DisruptionReason condition, the decision metric and the events name the method's reason.
		nc = ExpectExists(ctx, env.Client, nc)
		Expect(nc.StatusConditions().Get(v1.ConditionTypeDisruptionReason).Reason).To(Equal(string(deprecatedReason)))
		ExpectMetricCounterValue(disruption.DecisionsPerformedTotal, 1, map[string]string{
			"decision": "replace", metrics.ReasonLabel: "deprecated", "consolidation_type": "",
		})
		ExpectObjectReconciled(ctx, env.Client, queue, cmds[0].Sources()[0].NodeClaim)
		Expect(recorder.DetectedEvent("Launching NodeClaim: Deprecated")).To(BeTrue())

		// The replacement fails to launch: the queue's failure doesn't arm drift's back-off.
		replacement := &v1.NodeClaim{}
		Expect(env.Client.Get(ctx, types.NamespacedName{Name: cmds[0].Launches()[0].Name}, replacement)).To(Succeed())
		ExpectDeleted(ctx, env.Client, replacement)
		cluster.DeleteNodeClaim(replacement.Name)
		ExpectObjectReconciled(ctx, env.Client, queue, cmds[0].Sources()[0].NodeClaim)
		Expect(queue.GetMoves()).To(BeEmpty())
		Expect(nodePoolBackoff.IsBackedOff(nodePool)).To(BeFalse())
		Expect(recorder.Calls(events.DisruptionBackoff)).To(Equal(0))
	})
	It("doesn't reset drift back-off when its replacement succeeds", func() {
		apply()
		Expect(nodePoolBackoff.Fail(nodePool, env.Clock.Now())).To(BeTrue())
		ExpectSingletonReconciled(ctx, controller)
		cmds := queue.GetMoves()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Launches()).To(HaveLen(1))

		ExpectMakeNewNodeClaimsReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])
		ExpectObjectReconciled(ctx, env.Client, queue, cmds[0].Sources()[0].NodeClaim)
		Expect(queue.GetMoves()).To(BeEmpty())
		level, _, backedOff := nodePoolBackoff.GetBackoff(nodePool)
		Expect(backedOff).To(BeTrue())
		Expect(level).To(Equal(1))
	})
})

// newDeprecationMove builds the method's move for c. It has only the checks its actions require.
func newDeprecationMove(d *deprecation, c *disruption.Candidate, launches []*disruption.Replacement, results pscheduling.Results) *disruption.Move {
	return d.NewMove(d, d.ShouldDisrupt, nil, []*disruption.Candidate{c}, launches, results, "")
}
