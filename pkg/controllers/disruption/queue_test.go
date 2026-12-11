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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var (
	nodeClaim1, nodeClaim2 *v1.NodeClaim
	nodePool               *v1.NodePool
	node1, node2           *corev1.Node
)

// handBuiltMethod is a method whose moves a test builds by hand: it has the facts of the method it wraps, without its
// checks or delay, and the steps tell the wrapped method what became of its moves (Finisher). Its Generate adds the
// moves it holds.
type handBuiltMethod struct {
	planner.Method
	moves []*planner.Move
}

func (h *handBuiltMethod) Facts() planner.Facts {
	f := h.Method.Facts()
	f.Checks, f.Delay, f.Search = nil, 0, false
	return f
}

func (h *handBuiltMethod) Generate(ctx context.Context, p *planner.Plan, _ []*planner.Candidate) error {
	for _, m := range h.moves {
		Expect(p.Add(ctx, m)).To(BeTrue())
	}
	return nil
}

func (h *handBuiltMethod) Finished(ctx context.Context, m *planner.Move, o planner.Outcome) {
	if f, ok := h.Method.(planner.Finisher); ok {
		f.Finished(ctx, m, o)
	}
}

// handMove is a move of method's built by hand: it removes the empty node sn of np, after launching launches, and
// terminates it first for tf ("" for none).
func handMove(method planner.Method, sn *state.StateNode, np *v1.NodePool, launches []*scheduling.NodeClaim, tf planner.TerminateFirstReason) *planner.Move {
	GinkgoHelper()
	m := planner.Delete(&planner.Candidate{StateNode: sn, NodePool: np})
	m.TerminateFirst = tf
	for _, nc := range launches {
		m.Actions = append(m.Actions, planner.Action{Kind: planner.AddNode, Launch: &planner.Launch{NodeClaim: nc}})
	}
	p, err := planner.NewPass(disruptionController.Executor().Reader(), recorder, planner.NewMemory()).
		Generate(ctx, &handBuiltMethod{Method: method, moves: []*planner.Move{m}}, nil)
	Expect(err).ToNot(HaveOccurred())
	Expect(p.Moves()).To(ConsistOf(m))
	return m
}

// startMove carries out step 1 of a move built by hand, without its checks, and puts it in flight.
func startMove(m *planner.Move) error {
	m.CreatedAt = env.Clock.Now()
	return steps().Start(ctx, m, disruptionController.Executor())
}

// replacementsOf are n NodeClaims of nodePool's template that may launch as any instance type.
func replacementsOf(nodePool *v1.NodePool, n int) []*scheduling.NodeClaim {
	out := make([]*scheduling.NodeClaim, n)
	for i := range out {
		nct := scheduling.NewNodeClaimTemplate(nodePool)
		nct.InstanceTypeOptions = append([]*cloudprovider.InstanceType{}, cloudProvider.InstanceTypes...)
		out[i] = &scheduling.NodeClaim{NodeClaimTemplate: *nct}
	}
	return out
}

func driftMethod() planner.Method { return plannerMethod[*disruption.Drift]() }

var _ = Describe("Queue", func() {
	BeforeEach(func() {
		nodePool = test.NodePool()
		nodeClaim1, node1 = test.NodeClaimAndNode(
			v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						v1.NodePoolLabelKey:            nodePool.Name,
						corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypes[0].Name,
						v1.CapacityTypeLabelKey:        cloudProvider.InstanceTypes[0].Offerings.Cheapest().Requirements.Get(v1.CapacityTypeLabelKey).Any(),
						corev1.LabelTopologyZone:       cloudProvider.InstanceTypes[0].Offerings.Cheapest().Requirements.Get(corev1.LabelTopologyZone).Any(),
					},
				},
				Status: v1.NodeClaimStatus{
					ProviderID:  test.RandomProviderID(),
					Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("32")},
				},
			},
		)
		nodeClaim2, node2 = test.NodeClaimAndNode(
			v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						v1.NodePoolLabelKey:            nodePool.Name,
						corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypes[0].Name,
						v1.CapacityTypeLabelKey:        cloudProvider.InstanceTypes[0].Offerings.Cheapest().Requirements.Get(v1.CapacityTypeLabelKey).Any(),
						corev1.LabelTopologyZone:       cloudProvider.InstanceTypes[0].Offerings.Cheapest().Requirements.Get(corev1.LabelTopologyZone).Any(),
					},
				},
				Status: v1.NodeClaimStatus{
					ProviderID:  test.RandomProviderID(),
					Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("32")},
				},
			},
		)
		node1.Spec.Taints = append(node1.Spec.Taints, v1.DisruptedNoScheduleTaint)
		node2.Spec.Taints = append(node2.Spec.Taints, v1.DisruptedNoScheduleTaint)
	})
	Context("Reconcile", func() {
		It("should keep nodes tainted when replacements haven't finished initialization", Label("P0.4", "P0.20", "P5.4"), func() {
			ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})

			stateNode := ExpectStateNodeExists(cluster, node1)
			cmd := handMove(driftMethod(), stateNode, nodePool, replacementsOf(nodePool, 1), "")
			Expect(startMove(cmd)).To(BeNil())

			node1 = ExpectNodeExists(ctx, env.Client, node1.Name)
			Expect(node1.Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))

			ExpectStepReconciled(stateNode.NodeClaim)

			// Update state
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node1))
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(2))
			node1 = ExpectNodeExists(ctx, env.Client, node1.Name)
			Expect(node1.Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
		})
		It("should untaint the source when creating its replacement fails", Label("P0.4", "P5.7"), func() {
			node1.Spec.Taints = nil
			ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
			stateNode := ExpectStateNodeExists(cluster, node1)
			cmd := handMove(driftMethod(), stateNode, nodePool, replacementsOf(nodePool, 1), "")
			// The provisioner can't look the NodePool up, so creating the replacement fails after step 1 tainted the node.
			ExpectDeleted(ctx, env.Client, nodePool)
			err := startMove(cmd)
			Expect(err).To(MatchError(ContainSubstring("launching replacement nodeclaim")))
			Expect(ExpectNodeExists(ctx, env.Client, node1.Name).Spec.Taints).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
			Expect(ExpectExists(ctx, env.Client, nodeClaim1).StatusConditions().Get(v1.ConditionTypeDisruptionReason).IsTrue()).To(BeFalse())
		})
		It("should not return an error when handling commands before the timeout", func() {
			ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
			stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

			cmd := handMove(driftMethod(), stateNode, nodePool, replacementsOf(nodePool, 1), "")
			Expect(startMove(cmd)).To(BeNil())
			ExpectStepReconciled(stateNode.NodeClaim)
			Expect(steps().HasAny(planner.NodeKey(stateNode))).To(BeTrue()) // Expect the command to still be in the queue
		})
		It("should not return an error when the NodeClaim doesn't exist but the NodeCliam is in cluster state", func() {
			ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
			stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

			cmd := handMove(driftMethod(), stateNode, nodePool, replacementsOf(nodePool, 1), "")
			Expect(startMove(cmd)).To(BeNil())

			replacementNodeClaim := &v1.NodeClaim{}
			Expect(env.Client.Get(ctx, types.NamespacedName{Name: cmd.Launches()[0].Name}, replacementNodeClaim)).To(Succeed())
			replacementNodeClaim, _ = ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, replacementNodeClaim)

			cluster.UpdateNodeClaim(replacementNodeClaim)
			ExpectStepReconciled(stateNode.NodeClaim)
			Expect(steps().HasAny(planner.NodeKey(stateNode))).To(BeTrue()) // Expect the command to still be in the queue
		})
		It("should untaint nodes when a command times out", Label("P5.5"), func() {
			ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
			stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

			cmd := handMove(driftMethod(), stateNode, nodePool, replacementsOf(nodePool, 1), "")
			Expect(startMove(cmd)).To(BeNil())

			// Step the clock to trigger the timeout.
			env.Clock.Step(11 * time.Minute)

			ExpectStepReconciled(stateNode.NodeClaim)
			node1 = ExpectNodeExists(ctx, env.Client, node1.Name)
			Expect(node1.Spec.Taints).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
		})
		It("should emit the consolidation type in the failures metric when a command fails", Label("P0.8", "P5.5"), func() {
			ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
			stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

			// A single-node consolidation command's Decision() is "replace" (it has both
			// candidates and replacements) while its consolidation type is "single". The
			// failures metric must report the consolidation type, not the decision.
			cmd := handMove(plannerMethod[*disruption.SingleNodeConsolidation](), stateNode, nodePool, replacementsOf(nodePool, 1), "")
			Expect(cmd.Decision()).To(Equal(planner.ReplaceDecision))
			Expect(cmd.Facts.Metric).To(Equal(disruption.SingleNodeConsolidationType.Name))
			Expect(startMove(cmd)).To(BeNil())

			// This metric isn't reset between specs, so clear it to isolate this failure.
			disruption.DisruptionQueueFailuresTotal.Reset()

			// Step the clock to trigger the timeout so the command fails.
			env.Clock.Step(11 * time.Minute)
			ExpectStepReconciled(stateNode.NodeClaim)

			ExpectMetricCounterValue(disruption.DisruptionQueueFailuresTotal, 1, map[string]string{
				disruption.ConsolidationTypeLabel: disruption.SingleNodeConsolidationType.Name,
			})
		})
		It("should fully handle a command when replacements are initialized", func() {
			ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
			stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

			cmd := handMove(driftMethod(), stateNode, nodePool, replacementsOf(nodePool, 1), "")
			Expect(startMove(cmd)).To(BeNil())

			replacementNodeClaim := &v1.NodeClaim{}
			Expect(env.Client.Get(ctx, types.NamespacedName{Name: cmd.Launches()[0].Name}, replacementNodeClaim)).To(Succeed())
			replacementNodeClaim, replacementNode := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, replacementNodeClaim)

			ExpectStepReconciled(stateNode.NodeClaim)
			// Get the command
			Expect(cmd.Launches()[0].Initialized).To(BeFalse())

			Expect(recorder.DetectedEvent(disruptionevents.Launching(replacementNodeClaim, string(cmd.Facts.Reason)).Message)).To(BeTrue())
			Expect(recorder.DetectedEvent(disruptionevents.WaitingOnReadiness(replacementNodeClaim).Message)).To(BeTrue())

			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
				[]*corev1.Node{replacementNode}, []*v1.NodeClaim{replacementNodeClaim})

			ExpectStepsReconciled(stateNode.NodeClaim)
			Expect(cmd.Launches()[0].Initialized).To(BeTrue())

			terminatingEvents := disruptionevents.Terminating(node1, nodeClaim1, string(cmd.Facts.Reason), "")
			Expect(recorder.DetectedEvent(terminatingEvents[0].Message)).To(BeTrue())
			Expect(recorder.DetectedEvent(terminatingEvents[1].Message)).To(BeTrue())

			ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim1)
			// And expect the nodeClaim and node to be deleted
			ExpectNotFound(ctx, env.Client, nodeClaim1, node1)
		})
		It("should only finish a command when all replacements are initialized", Label("P3.16", "P5.4"), func() {
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim1, node1)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
			stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

			cmd := handMove(driftMethod(), stateNode, nodePool, replacementsOf(nodePool, 2), "")
			Expect(startMove(cmd)).To(BeNil())

			replacementNodeClaim1 := &v1.NodeClaim{}
			Expect(env.Client.Get(ctx, types.NamespacedName{Name: cmd.Launches()[0].Name}, replacementNodeClaim1)).To(Succeed())
			replacementNodeClaim1, replacementNode1 := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, replacementNodeClaim1)
			replacementNodeClaim2 := &v1.NodeClaim{}
			Expect(env.Client.Get(ctx, types.NamespacedName{Name: cmd.Launches()[1].Name}, replacementNodeClaim2)).To(Succeed())
			replacementNodeClaim2, replacementNode2 := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, replacementNodeClaim2)

			ExpectStepReconciled(stateNode.NodeClaim)
			Expect(cmd.Launches()[0].Initialized).To(BeFalse())
			Expect(recorder.DetectedEvent(disruptionevents.WaitingOnReadiness(nodeClaim1).Message)).To(BeTrue())
			Expect(cmd.Launches()[1].Initialized).To(BeFalse())

			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{replacementNode1}, []*v1.NodeClaim{replacementNodeClaim1})

			ExpectStepReconciled(stateNode.NodeClaim)
			Expect(cmd.Launches()[0].Initialized).To(BeTrue())
			Expect(cmd.Launches()[1].Initialized).To(BeFalse())
			Expect(recorder.DetectedEvent(disruptionevents.WaitingOnReadiness(nodeClaim1).Message)).To(BeTrue())

			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{replacementNode2}, []*v1.NodeClaim{replacementNodeClaim2})

			ExpectStepsReconciled(stateNode.NodeClaim)
			Expect(cmd.Launches()[0].Initialized).To(BeTrue())
			Expect(cmd.Launches()[1].Initialized).To(BeTrue())

			ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim1)
			// And expect the nodeClaim and node to be deleted
			ExpectNotFound(ctx, env.Client, nodeClaim1, node1)
		})
		It("should not wait for replacements when none are needed", func() {
			ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
			stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

			cmd := handMove(driftMethod(), stateNode, nodePool, nil, "")
			Expect(startMove(cmd)).To(BeNil())

			ExpectStepsReconciled(stateNode.NodeClaim)

			terminatingEvents := disruptionevents.Terminating(node1, nodeClaim1, string(cmd.Facts.Reason), "")
			Expect(recorder.DetectedEvent(terminatingEvents[0].Message)).To(BeTrue())
			Expect(recorder.DetectedEvent(terminatingEvents[1].Message)).To(BeTrue())

			ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim1)
			// And expect the nodeClaim and node to be deleted
			ExpectNotFound(ctx, env.Client, nodeClaim1, node1)
		})
		DescribeTable("should publish the termination event",
			func(reason planner.TerminateFirstReason, suffix string) {
				ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
				stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

				cmd := handMove(driftMethod(), stateNode, nodePool, nil, reason)
				Expect(startMove(cmd)).To(BeNil())
				ExpectStepsReconciled(stateNode.NodeClaim)

				Expect(recorder.DetectedEvent("Disrupting Node: Drifted" + suffix)).To(BeTrue())
				Expect(recorder.DetectedEvent("Disrupting NodeClaim: Drifted" + suffix)).To(BeTrue())
			},
			Entry("for a node that doesn't go before its replacement", planner.TerminateFirstReason(""), ""),
			Entry("for a node that goes before its replacement because its capacity reservation is full", planner.TerminateFirstNoReservedCapacity,
				", terminating it before its replacement because its capacity reservation is full"),
			Entry("for a node that goes before its replacement because its NodePool is at its node limit", planner.TerminateFirstStaticAtLimit,
				", terminating it before its replacement because its NodePool is at its node limit"),
		)
		It("should finish two commands in order as replacements are initialized", func() {
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim1, node1, nodeClaim2, node2)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1, node2}, []*v1.NodeClaim{nodeClaim1, nodeClaim2})
			stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)
			stateNode2 := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim2)

			// Both are built before either starts: the first's source would take the NodePool's budget for the second.
			cmd := handMove(driftMethod(), stateNode, nodePool, replacementsOf(nodePool, 1), "")
			cmd2 := handMove(driftMethod(), stateNode2, nodePool, replacementsOf(nodePool, 1), "")
			Expect(startMove(cmd)).To(BeNil())
			Expect(startMove(cmd2)).To(BeNil())

			replacementNodeClaim1 := &v1.NodeClaim{}
			Expect(env.Client.Get(ctx, types.NamespacedName{Name: cmd.Launches()[0].Name}, replacementNodeClaim1)).To(Succeed())
			replacementNodeClaim2 := &v1.NodeClaim{}
			Expect(env.Client.Get(ctx, types.NamespacedName{Name: cmd2.Launches()[0].Name}, replacementNodeClaim2)).To(Succeed())

			replacementNodeClaim1, replacementNode1 := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, replacementNodeClaim1)
			replacementNodeClaim2, replacementNode2 := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, replacementNodeClaim2)

			// Reconcile the first command and expect nothing to be initialized
			ExpectStepReconciled(stateNode.NodeClaim)
			Expect(cmd.Launches()[0].Initialized).To(BeFalse())
			Expect(recorder.DetectedEvent(disruptionevents.WaitingOnReadiness(nodeClaim1).Message)).To(BeTrue())
			Expect(cmd2.Launches()[0].Initialized).To(BeFalse())
			Expect(recorder.DetectedEvent(disruptionevents.WaitingOnReadiness(nodeClaim2).Message)).To(BeTrue())

			// Make the first command's node initialized
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{replacementNode1}, []*v1.NodeClaim{replacementNodeClaim1})
			// Reconcile the second command and expect nothing to be initialized
			ExpectStepReconciled(cmd2.Sources()[0].NodeClaim)
			Expect(cmd.Launches()[0].Initialized).To(BeFalse())
			Expect(recorder.DetectedEvent(disruptionevents.WaitingOnReadiness(nodeClaim1).Message)).To(BeTrue())
			Expect(cmd2.Launches()[0].Initialized).To(BeFalse())
			Expect(recorder.DetectedEvent(disruptionevents.WaitingOnReadiness(nodeClaim2).Message)).To(BeTrue())

			// Reconcile the first command and expect the replacement to be initialized
			ExpectStepsReconciled(cmd.Sources()[0].NodeClaim)
			Expect(cmd.Launches()[0].Initialized).To(BeTrue())
			Expect(cmd2.Launches()[0].Initialized).To(BeFalse())

			ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim1)
			ExpectNotFound(ctx, env.Client, nodeClaim1, node1)

			// Make the second command's node initialized
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{replacementNode2}, []*v1.NodeClaim{replacementNodeClaim2})

			// Reconcile the second command and expect the replacement to be initialized
			ExpectStepsReconciled(cmd2.Sources()[0].NodeClaim)
			Expect(cmd.Launches()[0].Initialized).To(BeTrue())
			Expect(cmd2.Launches()[0].Initialized).To(BeTrue())

			ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim2)
			// And expect the nodeClaim and node to be deleted
			ExpectNotFound(ctx, env.Client, nodeClaim2, node2)
		})
		Context("Drift back-off", func() {
			BeforeEach(func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodePoolDriftBackoff: new(true)}}))
			})
			emptinessMethod := func() planner.Method { return plannerMethod[*disruption.Emptiness]() }
			withReplacement := func(nodePool *v1.NodePool) []*scheduling.NodeClaim { return replacementsOf(nodePool, 1) }

			// completeVia* drive a started command to its terminal state, encapsulating the mechanic
			// that produces each outcome and asserting on the result of step 1.
			completeViaTimeout := func(cmd *planner.Move) {
				Expect(startMove(cmd)).To(BeNil())
				// Step past the command timeout so the replacement never initializes -> unrecoverable failure.
				env.Clock.Step(11 * time.Minute)
				ExpectStepReconciled(cmd.Sources()[0].NodeClaim)
			}
			completeViaLaunchFailure := func(cmd *planner.Move) {
				// Delete the NodePool so the provisioner can't look it up when creating replacements.
				// Creating the launches (and therefore step 1) then fails before the move is ever in flight:
				// the failure is never observed by Steps.Reconcile, so step 1 itself must arm back-off.
				ExpectDeleted(ctx, env.Client, nodePool)
				err := startMove(cmd)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("launching replacement nodeclaim"))
				// The launch failure arms back-off and increments the counter exactly once (the pool's
				// name is unique per spec, so the counter is deterministic).
				ExpectMetricCounterValue(disruption.DriftBackoffsTotal, 1, map[string]string{metrics.NodePoolLabel: nodePool.Name})
			}
			completeViaSuccess := func(cmd *planner.Move) {
				Expect(startMove(cmd)).To(BeNil())
				if len(cmd.Launches()) > 0 {
					replacementNodeClaim := &v1.NodeClaim{}
					Expect(env.Client.Get(ctx, types.NamespacedName{Name: cmd.Launches()[0].Name}, replacementNodeClaim)).To(Succeed())
					replacementNodeClaim, replacementNode := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, replacementNodeClaim)
					ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
						[]*corev1.Node{replacementNode}, []*v1.NodeClaim{replacementNodeClaim})
				}
				ExpectStepsReconciled(cmd.Sources()[0].NodeClaim)
				ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim1)
			}

			DescribeTable("observing a completed command's outcome", Label("P5.10"),
				func(newMethod func() planner.Method, replacements func(*v1.NodePool) []*scheduling.NodeClaim, preArm bool, complete func(*planner.Move), wantBackedOff bool) {
					ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
					ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
					stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

					if preArm {
						// Pre-arm back-off so we can observe whether the command's outcome resets it.
						nodePoolBackoff.Fail(nodePool, env.Clock.Now())
						Expect(nodePoolBackoff.IsBackedOff(nodePool)).To(BeTrue())
					} else {
						Expect(nodePoolBackoff.IsBackedOff(nodePool)).To(BeFalse())
					}

					var repl []*scheduling.NodeClaim
					if replacements != nil {
						repl = replacements(nodePool)
					}
					cmd := handMove(newMethod(), stateNode, nodePool, repl, "")
					complete(cmd)

					Expect(nodePoolBackoff.IsBackedOff(nodePool)).To(Equal(wantBackedOff))
				},
				Entry("arms back-off when a drift replacement fails unrecoverably (timeout)",
					driftMethod, withReplacement, false, completeViaTimeout, true),
				Entry("arms back-off when a drift replacement fails to launch",
					driftMethod, withReplacement, false, completeViaLaunchFailure, true),
				Entry("leaves back-off untouched when a drift command succeeds without a replacement",
					driftMethod, nil, true, completeViaSuccess, true),
				Entry("resets back-off when a drift replacement succeeds",
					driftMethod, withReplacement, true, completeViaSuccess, false),
				Entry("leaves back-off untouched for a successful non-drift (consolidation) command",
					emptinessMethod, nil, true, completeViaSuccess, true),
			)
			It("does not back off the NodePool when NodePoolDriftBackoff is disabled", func() {
				ExpectApplied(ctx, env.Client, nodeClaim1, node1, nodePool)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node1}, []*v1.NodeClaim{nodeClaim1})
				stateNode := ExpectStateNodeExistsForNodeClaim(cluster, nodeClaim1)

				cmd := handMove(driftMethod(), stateNode, nodePool, withReplacement(nodePool), "")
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodePoolDriftBackoff: new(false)}}))
				completeViaTimeout(cmd)

				Expect(nodePoolBackoff.IsBackedOff(nodePool)).To(BeFalse())
			})
		})
		Context("CalculateRetryDuration", func() {
			DescribeTable("should calculate correct timeout based on queue length", Label("P0.3", "P5.5", "P7.11"),
				func(numCommands int, expectedDuration time.Duration) {
					// How long a move waits for its launches, with numCommands sources in flight.
					Expect(planner.RetryDurationFor(numCommands)).To(Equal(expectedDuration))
				},
				Entry("very small queue - 100 commands", 100, 10*time.Minute),                  // max(100*80ms, 10min) = 10min
				Entry("small queue - 4000 commands", 4000, 10*time.Minute),                     // max(4000*80ms, 10min) = 10min
				Entry("medium queue - 10000 commands", 10000, 13*time.Minute+20*time.Second),   // 10000*80ms = 13min 20sec
				Entry("large queue - 40000 commands", 40000, 53*time.Minute+20*time.Second),    // 40000*80ms = 53min 20sec
				Entry("very large queue - 80000 commands (capped)", 80000, 1*time.Hour),        // min(80000*80ms, 1hr) = 1hr
				Entry("extremely large queue - 100000 commands (capped)", 100000, 1*time.Hour), // min(100000*80ms, 1hr) = 1hr
			)
		})
	})
})
