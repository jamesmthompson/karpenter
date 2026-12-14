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
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/awslabs/operatorpkg/singleton"
	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/dynamicresources/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	karpenterevents "sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state/virtualpods"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

type terminationTimestampPatchErrorClient struct {
	client.Client
	err      error
	failNext bool
}

type podListErrorClient struct {
	client.Client
	err error
}

func (c *podListErrorClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		return c.err
	}
	return c.Client.List(ctx, list, opts...)
}

func (c *terminationTimestampPatchErrorClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if nodeClaim, ok := obj.(*v1.NodeClaim); ok &&
		c.failNext &&
		nodeClaim.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey] != "" {
		c.failNext = false
		return c.err
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

// tickingClock is a fake clock that moves on a millisecond every time it is read.
type tickingClock struct {
	*clocktesting.FakeClock
}

func (c tickingClock) Now() time.Time {
	c.Step(time.Millisecond)
	return c.FakeClock.Now()
}

func (c tickingClock) Since(t time.Time) time.Duration { return c.Now().Sub(t) }

// repairResolvedAt is repair resolving each candidate on its own clock, set to the time at[name] before it resolves
// the candidate of that name, and generating with its candidates in reverse order.
type repairResolvedAt struct {
	*disruption.Repair
	clk *clocktesting.FakeClock
	at  map[string]time.Time
}

func (r *repairResolvedAt) ShouldDisrupt(ctx context.Context, c *planner.Candidate) (bool, string) {
	r.clk.SetTime(r.at[c.Name()])
	return r.Repair.ShouldDisrupt(ctx, c)
}

func (r *repairResolvedAt) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	return r.Repair.Generate(ctx, p, lo.Reverse(slices.Clone(candidates)))
}

// newRepairOnlyController builds the disruption controller with repair as its only method, on clients changed by
// change, and makes it the suite's disruptionController, so that steps() and generate read it. Repair reads the
// repair policy matcher of the cluster state useRepairPolicies built last.
func newRepairOnlyController(change func(*planner.Clients)) (*disruption.Controller, *disruption.Repair) {
	evictionQueue = terminator.NewQueue(env.Clock, env.Client, recorder)
	clients := plannerClients(env.Clock)
	change(&clients)
	repair := disruption.NewRepair(cluster, clients.KubeClient, env.Clock)
	disruptionController = disruption.NewController(ctx, env.Clock, clients.KubeClient, clients.Provisioner, cloudProvider, recorder, cluster,
		nodePoolBackoff, clusterCost, disruption.WithExecutor(planner.Install(clients, recorder)),
		disruption.WithRounds(planner.Rounds{First: []planner.Method{repair}}))
	return disruptionController, repair
}

// isRepairMethod reports whether m is repair.
func isRepairMethod(m planner.Method) bool { _, ok := m.(*disruption.Repair); return ok }

// expectRepairDrainStarted steps the clock past MinDrainTime and reconciles the move nodeClaim is a source of once,
// which starts its drain if its launches are initialized.
func expectRepairDrainStarted(nodeClaim *v1.NodeClaim) {
	GinkgoHelper()
	env.Clock.Step(termination.MinDrainTime)
	ExpectStepReconciled(nodeClaim)
}

// These tests exercise end-user behavior of voluntary node repair. The disruption controller is built with only the
// Repair method so the behavior under test is isolated from consolidation/drift.

var _ = Describe("Repair", func() {
	var nodePool *v1.NodePool
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	var repairController *disruption.Controller
	var repair *disruption.Repair

	labels := func() map[string]string {
		return map[string]string{v1.NodePoolLabelKey: nodePool.Name, v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: "test-zone-1a"}
	}

	// initNode applies + initializes a node/nodeclaim and syncs cluster state. Initialization overwrites
	// Status.Conditions with Ready=True, so unhealthy conditions must be stamped AFTER this via markUnhealthy.
	initNode := func(nc *v1.NodeClaim, n *corev1.Node) {
		ExpectApplied(ctx, env.Client, nc, n)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{n}, []*v1.NodeClaim{nc})
	}

	// bindReschedulablePod places a ReplicaSet-owned (reschedulable) pod on the node so pre-spin sizing has workload
	// demand to protect.
	bindReschedulablePod := func(n *corev1.Node) {
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
		pod := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{"repair-test": "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
			}},
		}})
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, n)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
	}

	// bindBlockingPod places a do-not-disrupt pod on the node. Such a pod blocks eviction, so the node is only a
	// disruption candidate when the drain is bounded by a hard deadline (repair's RepairPolicy TGP, or the NodeClaim TGP).
	bindBlockingPod := func(n *corev1.Node) *corev1.Pod {
		pod := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, n)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
		return pod
	}

	// markUnhealthy appends a condition matching a RepairPolicy at the current fake-clock time, re-applies the node,
	// and re-syncs cluster state. Must be called AFTER initNode.
	markUnhealthyWithReason := func(n *corev1.Node, condType corev1.NodeConditionType, reason string) {
		n = ExpectExists(ctx, env.Client, n)
		if env.Clock.Now().Before(n.CreationTimestamp.Time) {
			env.Clock.SetTime(n.CreationTimestamp.Time)
		}
		n.Status.Conditions = append(n.Status.Conditions, corev1.NodeCondition{
			Type:               condType,
			Status:             corev1.ConditionFalse,
			Reason:             reason,
			LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
		})
		ExpectApplied(ctx, env.Client, n)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
	}
	markUnhealthy := func(n *corev1.Node, condType corev1.NodeConditionType) {
		markUnhealthyWithReason(n, condType, "")
	}

	// newRepairController builds an isolated repair-only disruption controller around the suite's repair policy matcher,
	// so specs that change policies with useRepairPolicies must call this again.
	newRepairController := func() {
		repairController, repair = newRepairOnlyController(func(*planner.Clients) {})
	}

	BeforeEach(func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
		// Single default policy: BadNode/False, 30m toleration (the fake cloud provider default).
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
		})
		nodePool = test.NodePool()
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		ExpectApplied(ctx, env.Client, nodePool)
		// Repair runs as an isolated method so tests assert repair behavior only.
		newRepairController()
	})

	// Repair pre-spins a replacement (replace-then-terminate) and only after the toleration elapses.
	It("should pre-spin a replacement and terminate the unhealthy node only after the replacement is healthy", func() {
		initNode(nodeClaim, node)
		bindReschedulablePod(node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute) // past toleration

		ExpectSingletonReconciled(ctx, repairController)

		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		// Pre-spin: the command carries a replacement (replace-then-terminate), it is NOT a bare delete.
		Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
		Expect(cmds[0].Launches()).To(HaveLen(1))

		Expect(ExpectExists(ctx, env.Client, nodeClaim).DeletionTimestamp.IsZero()).To(BeTrue())
		metricLabels := map[string]string{
			"condition":     "bad_node",
			"nodepool":      nodePool.Name,
			"capacity_type": v1.CapacityTypeOnDemand,
			"image_id":      cmds[0].Sources()[0].NodeClaim.Status.ImageID,
		}
		_, found := FindMetricWithLabelValues("karpenter_nodeclaims_unhealthy_disrupted_total", metricLabels)
		Expect(found).To(BeFalse())

		ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])
		ExpectStepsReconciled(cmds[0].Sources()[0].NodeClaim)
		ExpectMetricCounterValue(disruption.NodeClaimsUnhealthyDisruptedTotal, 1, metricLabels)
		ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim)
		ExpectNotFound(ctx, env.Client, nodeClaim)
	})

	It("never gives up a repair drain without a bound, as upstream's termination keeps draining", Label("P5.6"), func() {
		initNode(nodeClaim, node)
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		nodeClaim.Finalizers = append(nodeClaim.Finalizers, "test/keep")
		ExpectApplied(ctx, env.Client, nodeClaim)
		DeferCleanup(func() { ExpectFinalizersRemoved(ctx, env.Client, nodeClaim) })
		bindReschedulablePod(node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)
		ExpectSingletonReconciled(ctx, repairController)
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		move := moves[0]
		Expect(move.DrainBound(move.Sources()[0])).To(BeNil())
		ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, move)
		env.Clock.Step(termination.MinDrainTime)
		ExpectStepReconciled(nodeClaim)
		Expect(drainStarted(nodeClaim)).To(BeTrue())
		// The broken node's pod is not Ready, so its PDB allows no eviction, for good.
		pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"repair-test": "true"}, MaxUnavailable: fromInt(1)})
		ExpectApplied(ctx, env.Client, pdb)
		pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, DisruptionsAllowed: 0, CurrentHealthy: 0, DesiredHealthy: 1, ExpectedPods: 1}
		Expect(env.Client.Status().Update(ctx, pdb)).To(Succeed())
		ExpectEvictionsCompleted(move)
		for range 3 {
			env.Clock.Step(options.FromContext(ctx).DisruptionDrainTimeout + time.Second)
			ExpectStepReconciled(nodeClaim)
		}
		Expect(steps().Moves()).To(ContainElement(move))
		Expect(ExpectExists(ctx, env.Client, node).Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
		Expect(steps().HeldBack(nodeClaim.Status.ProviderID)).To(BeFalse())
	})

	It("should delete an empty unhealthy node without pre-spinning a replacement", func() {
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(planner.DeleteDecision))
		Expect(cmds[0].Launches()).To(BeEmpty())
	})

	// reboot with the NodeClaim's termination mode (graceful) instead of the policy's 5m bound (eventual).
	It("should commit an in-place reboot (no replacement, no termination) for a RebootNode policy", Label("P0.1", "P0.5", "P4.12", "P5.12"), func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "RebootMe", TolerationDuration: 10 * time.Minute, Action: cloudprovider.RebootNode, TerminationGracePeriod: lo.ToPtr(5 * time.Minute)},
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "BadNode", "RebootMe")
		env.Clock.Step(11 * time.Minute)

		// A committed reboot stops the pass and requeues immediately.
		result := ExpectSingletonReconciled(ctx, repairController)
		Expect(result.RequeueAfter).To(Equal(singleton.RequeueImmediately))

		// Reboot is in-place, so nothing is queued.
		Expect(steps().Moves()).To(BeEmpty())

		// The NodeClaim is handed off to the reboot controller
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		cond := nodeClaim.StatusConditions().Get(v1.ConditionTypeRebooting)
		Expect(cond.IsTrue()).To(BeTrue())
		Expect(cond.Reason).To(Equal(v1.RebootReasonRequested))
		Expect(nodeClaim.Annotations).To(HaveKeyWithValue(v1.RebootTerminationGracePeriodAnnotationKey, "5m0s"))
		Expect(nodeClaim.DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDisruptionReason).Reason).To(Equal(string(v1.DisruptionReasonUnhealthy)))
		ExpectMetricCounterValue(disruption.DecisionsPerformedTotal, 1, map[string]string{
			"decision":          string(planner.RebootDecision),
			metrics.ReasonLabel: strings.ToLower(string(v1.DisruptionReasonUnhealthy)),
		})
		ExpectMetricCounterValue(metrics.NodeClaimsDisruptedTotal, 1, map[string]string{
			metrics.ReasonLabel:   strings.ToLower(string(v1.DisruptionReasonUnhealthy)),
			metrics.NodePoolLabel: nodePool.Name,
		})
		ExpectMetricCounterValue(disruption.NodeClaimsUnhealthyDisruptedTotal, 1, map[string]string{
			"condition":                  "bad_node",
			metrics.NodePoolLabel:        nodePool.Name,
			metrics.TerminationModeLabel: metrics.TerminationModeEventual,
		})

		// The next pass must not recommit the reboot or clear its DisruptionReason.
		result = ExpectSingletonReconciled(ctx, repairController)
		Expect(result.RequeueAfter).ToNot(Equal(singleton.RequeueImmediately))
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDisruptionReason).IsTrue()).To(BeTrue())
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeRebooting).Reason).To(Equal(v1.RebootReasonRequested))
	})

	It("should leave the reboot TGP annotation unset (unbounded) when neither policy nor NodeClaim sets one", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "RebootMe", TolerationDuration: 10 * time.Minute, Action: cloudprovider.RebootNode},
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "BadNode", "RebootMe")
		env.Clock.Step(11 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeRebooting).Reason).To(Equal(v1.RebootReasonRequested))
		// nil policy TGP + nil NodeClaim TGP -> unbounded graceful drain: the annotation is left unset (not "0s").
		Expect(nodeClaim.Annotations).ToNot(HaveKey(v1.RebootTerminationGracePeriodAnnotationKey))
	})

	It("should inherit the NodeClaim's TGP as the reboot bound when the policy sets none", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "RebootMe", TolerationDuration: 10 * time.Minute, Action: cloudprovider.RebootNode},
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		nodeClaim.Spec.TerminationGracePeriod = &metav1.Duration{Duration: 7 * time.Minute}
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "BadNode", "RebootMe")
		env.Clock.Step(11 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeRebooting).Reason).To(Equal(v1.RebootReasonRequested))
		Expect(nodeClaim.Annotations).To(HaveKeyWithValue(v1.RebootTerminationGracePeriodAnnotationKey, "7m0s"))
	})

	It("should remove a stale reboot TGP annotation when the new reboot is unbounded", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "RebootMe", TolerationDuration: 10 * time.Minute, Action: cloudprovider.RebootNode},
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		nodeClaim.Annotations = lo.Assign(nodeClaim.Annotations, map[string]string{v1.RebootTerminationGracePeriodAnnotationKey: "5m0s"})
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "BadNode", "RebootMe")
		env.Clock.Step(11 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeRebooting).Reason).To(Equal(v1.RebootReasonRequested))
		Expect(nodeClaim.Annotations).ToNot(HaveKey(v1.RebootTerminationGracePeriodAnnotationKey))
	})

	Context("reboot history", func() {
		BeforeEach(func() {
			useRepairPolicies([]cloudprovider.RepairPolicy{
				{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "RebootMe", TolerationDuration: 10 * time.Minute, Action: cloudprovider.RebootNode},
				// Required default fallback; its toleration outlasts these specs so only history escalates to replace.
				{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 48 * time.Hour, Action: cloudprovider.ReplaceNode},
			})
			newRepairController()
			initNode(nodeClaim, node)
			markUnhealthyWithReason(node, "BadNode", "RebootMe")
			env.Clock.Step(11 * time.Minute)
		})

		// rebootAndSucceed commits a reboot through repair, then completes it successfully while the fault persists,
		// so the node is eligible for repair again.
		rebootAndSucceed := func() {
			GinkgoHelper()
			// Commits on the first pass, even right after a previous reboot finished: the commit re-reads the
			// NodeClaim, so the sweep clearing the finished reboot's DisruptionReason in the same pass can't conflict.
			result := ExpectSingletonReconciled(ctx, repairController)
			Expect(result.RequeueAfter).To(Equal(singleton.RequeueImmediately))
			Expect(steps().Moves()).To(BeEmpty())
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeRebooting).Reason).To(Equal(v1.RebootReasonRequested))
			nodeClaim.StatusConditions().SetFalse(v1.ConditionTypeRebooting, v1.RebootReasonSucceeded, "node rebooted and rejoined the cluster")
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nodeClaim))
			node = ExpectExists(ctx, env.Client, node)
			for i := range node.Status.Conditions {
				if node.Status.Conditions[i].Type == "BadNode" {
					node.Status.Conditions[i].LastTransitionTime = metav1.Time{Time: env.Clock.Now()}
				}
			}
			ExpectApplied(ctx, env.Client, node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
			env.Clock.Step(11 * time.Minute)
		}

		It("should escalate to replacement when the fault recurs after two successful reboots", Label("P2.28"), func() {
			rebootAndSucceed()
			rebootAndSucceed()

			// A third occurrence within the window replaces the node instead of rebooting it again.
			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(HaveLen(1))
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeRebooting).Reason).To(Equal(v1.RebootReasonSucceeded))
		})

		It("should reboot again once earlier reboots age out of the window", func() {
			rebootAndSucceed()
			rebootAndSucceed()

			// The history window runs on the repair clock, so reboots older than 24h no longer count.
			env.Clock.Step(25 * time.Hour)
			rebootAndSucceed()
		})
	})

	// Repair never fires before the policy toleration elapses.
	It("should not repair before the toleration duration elapses", Label("P2.28"), func() {
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(10 * time.Minute) // still within the 30m toleration

		ExpectSingletonReconciled(ctx, repairController)

		Expect(steps().Moves()).To(HaveLen(0))
	})

	It("should use a matching reason-specific policy instead of the fallback", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				ReasonRegex:        `^FastFailure$`,
				TolerationDuration: 10 * time.Minute,
				Action:             cloudprovider.ReplaceNode,
			},
			{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				TolerationDuration: 30 * time.Minute,
				Action:             cloudprovider.ReplaceNode,
			},
		})
		newRepairController()
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "BadNode", "FastFailure")
		env.Clock.Step(11 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(1))
	})

	It("should preserve condition age across a reason-only change", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				ReasonRegex:        `^ImmediateReason$`,
				TolerationDuration: 30 * time.Minute,
				Action:             cloudprovider.ReplaceNode,
			},
			{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				TolerationDuration: 2 * time.Hour,
				Action:             cloudprovider.ReplaceNode,
			},
		})
		newRepairController()
		initNode(nodeClaim, node)
		env.Clock.Step(time.Hour)

		storedNode := ExpectExists(ctx, env.Client, node)
		storedNode.Status.Conditions = append(storedNode.Status.Conditions, corev1.NodeCondition{
			Type:               "BadNode",
			Status:             corev1.ConditionFalse,
			Reason:             "UnknownReason",
			LastTransitionTime: storedNode.CreationTimestamp,
		})
		ExpectApplied(ctx, env.Client, storedNode)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(storedNode))

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(BeEmpty())

		storedNode = ExpectExists(ctx, env.Client, node)
		for i := range storedNode.Status.Conditions {
			if storedNode.Status.Conditions[i].Type == "BadNode" {
				storedNode.Status.Conditions[i].Reason = "ImmediateReason"
			}
		}
		ExpectApplied(ctx, env.Client, storedNode)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(storedNode))

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(1))
	})

	It("should suppress an eligible fallback while a matching reason-specific policy is waiting", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				ReasonRegex:        `FastFailure`,
				TolerationDuration: 30 * time.Minute,
				Action:             cloudprovider.ReplaceNode,
			},
			{
				ConditionType:   "BadNode",
				ConditionStatus: corev1.ConditionFalse,
				Action:          cloudprovider.ReplaceNode,
			},
		})
		newRepairController()
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "BadNode", "PrefixFastFailureSuffix")
		env.Clock.Step(10 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(0))
	})

	It("should use the condition fallback for an unknown reason", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				ReasonRegex:        `^KnownFailure$`,
				TolerationDuration: 10 * time.Minute,
				Action:             cloudprovider.ReplaceNode,
			},
			{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				TolerationDuration: 30 * time.Minute,
				Action:             cloudprovider.ReplaceNode,
			},
		})
		newRepairController()
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "BadNode", "UnknownFailure")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(1))
	})

	// do-not-repair blocks repair; do-not-disrupt does NOT (no behavior change for that annotation).
	It("should not repair a node carrying the do-not-repair annotation", Label("P0.6", "P2.28"), func() {
		node.Annotations = lo.Assign(node.Annotations, map[string]string{v1.DoNotRepairAnnotationKey: "true"})
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(0))
		// The veto is reported on both the Node and the NodeClaim, and again on the next pass, so it stays visible.
		vetoEvents := lo.Filter(recorder.Events(), func(e karpenterevents.Event, _ int) bool {
			return e.Reason == karpenterevents.DisruptionBlocked && e.Message == `repair is blocked through the "karpenter.sh/do-not-repair" annotation`
		})
		Expect(lo.Map(vetoEvents, func(e karpenterevents.Event, _ int) string {
			return string(e.InvolvedObject.(metav1.Object).GetUID())
		})).To(ConsistOf(string(node.UID), string(nodeClaim.UID)))
		recorder.Reset()
		ExpectSingletonReconciled(ctx, repairController)
		Expect(recorder.DetectedEvent(`repair is blocked through the "karpenter.sh/do-not-repair" annotation`)).To(BeTrue())
	})

	It("should not reboot a node carrying the do-not-repair annotation", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "RebootMe", TolerationDuration: 10 * time.Minute, Action: cloudprovider.RebootNode},
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		node.Annotations = lo.Assign(node.Annotations, map[string]string{v1.DoNotRepairAnnotationKey: "true"})
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "BadNode", "RebootMe")
		env.Clock.Step(11 * time.Minute) // only the reboot policy is eligible

		ExpectSingletonReconciled(ctx, repairController)
		Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().Get(v1.ConditionTypeRebooting).IsTrue()).To(BeFalse())
		Expect(recorder.DetectedEvent(`repair is blocked through the "karpenter.sh/do-not-repair" annotation`)).To(BeTrue())
	})

	It("should report the do-not-repair veto ahead of an unbounded drain", func() {
		node.Annotations = lo.Assign(node.Annotations, map[string]string{v1.DoNotRepairAnnotationKey: "true"})
		initNode(nodeClaim, node)
		bindBlockingPod(node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(0))
		Expect(recorder.DetectedEvent(`repair is blocked through the "karpenter.sh/do-not-repair" annotation`)).To(BeTrue())
		Expect(recorder.DetectedEvent("repair requires a termination grace period to bypass blocking pods")).To(BeFalse())
	})

	It("should not report the do-not-repair veto while the node is still within its policy's toleration", func() {
		node.Annotations = lo.Assign(node.Annotations, map[string]string{v1.DoNotRepairAnnotationKey: "true"})
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(0))
		Expect(recorder.Calls(karpenterevents.DisruptionBlocked)).To(Equal(0))
	})

	It("should still repair a node carrying only the do-not-disrupt annotation", Label("P2.12", "P2.20"), func() {
		node.Annotations = lo.Assign(node.Annotations, map[string]string{v1.DoNotDisruptAnnotationKey: "true"})
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		// do-not-disrupt does not block repair: a command is still produced.
		Expect(steps().Moves()).To(HaveLen(1))
	})

	// do-not-repair blocks only on the literal value "true"; any other value does not block repair.
	It("should still repair a node whose do-not-repair annotation is not \"true\"", Label("P0.19"), func() {
		node.Annotations = lo.Assign(node.Annotations, map[string]string{v1.DoNotRepairAnnotationKey: "false"})
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(1))
	})

	It("should not repair when an Unhealthy disruption budget is zero", func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0", Reasons: []v1.DisruptionReason{v1.DisruptionReasonUnhealthy}}}
		ExpectApplied(ctx, env.Client, nodePool)
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		Expect(steps().Moves()).To(BeEmpty())
	})

	It("should repair when a disruption budget without reasons is zero", Label("P3.20"), func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0"}}
		ExpectApplied(ctx, env.Client, nodePool)
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		Expect(steps().Moves()).To(HaveLen(1))
	})

	It("should repair with the full policy decision once a blocking budget lifts", Label("P3.20"), func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, TerminationGracePeriod: lo.ToPtr(5 * time.Minute), Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0", Reasons: []v1.DisruptionReason{v1.DisruptionReasonUnhealthy}}}
		ExpectApplied(ctx, env.Client, nodePool)
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)
		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(BeEmpty())

		// The second pass reaches the same decision, which must still carry the policy's action and drain bound.
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "100%"}}
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		Expect(*cmds[0].DrainBound(cmds[0].Sources()[0])).To(Equal(5 * time.Minute))
	})

	It("should stop repairing a NodePool when more than 20% of its nodes are unhealthy", Label("P0.3", "P2.29"), func() {
		const count = 10
		nodeClaims, nodes := test.NodeClaimsAndNodes(count, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
		}
		// Only the first condition is eligible. The breaker must also count the two fresh conditions because correlated
		// failure protection begins when a node becomes unhealthy, not after its repair toleration elapses.
		markUnhealthy(nodes[0], "BadNode")
		env.Clock.Step(31 * time.Minute)
		markUnhealthy(nodes[1], "BadNode")
		markUnhealthy(nodes[2], "BadNode")

		ExpectSingletonReconciled(ctx, repairController)

		Expect(steps().Moves()).To(BeEmpty())
		blockedEvents := lo.Filter(recorder.Events(), func(event karpenterevents.Event, _ int) bool {
			return event.Reason == karpenterevents.NodeRepairBlocked
		})
		Expect(blockedEvents).To(HaveLen(3))
		Expect(lo.Map(blockedEvents, func(event karpenterevents.Event, _ int) string {
			return string(event.InvolvedObject.(metav1.Object).GetUID())
		})).To(ConsistOf(string(nodes[0].UID), string(nodeClaims[0].UID), string(nodePool.UID)))
		for _, event := range blockedEvents {
			Expect(event.Type).To(Equal(corev1.EventTypeWarning))
		}
	})

	It("should round the repair circuit-breaker threshold up for small NodePools", Label("P2.29"), func() {
		const count = 3
		nodeClaims, nodes := test.NodeClaimsAndNodes(count, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
		}
		markUnhealthy(nodes[0], "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(1))
	})

	It("rechecks the unhealthy cutoff before the move starts", Label("P2.29"), func() {
		nodeClaims, nodes := test.NodeClaimsAndNodes(3, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
		}
		markUnhealthy(nodes[0], "BadNode")
		env.Clock.Step(31 * time.Minute)
		commands := generateMoves(repair)
		Expect(commands).To(HaveLen(1))
		Expect(checkBefore(commands[0], planner.Step1)).To(Succeed())
		// A second unhealthy node of three trips the cutoff the move was generated under.
		markUnhealthy(nodes[1], "BadNode")
		err := checkBefore(commands[0], planner.Step1)
		Expect(planner.StoppedBy(err)).To(Equal(disruption.CheckBreaker), "%v", err)
	})

	// Ordering is prioritizable — a higher-priority fault repairs before a lower-priority one in the same pass.
	It("should repair the higher-priority condition first", Label("P4.12"), func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "LowPriority", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Priority: 10, Action: cloudprovider.ReplaceNode},
			{ConditionType: "HighPriority", ConditionStatus: corev1.ConditionFalse, ReasonRegex: ".*", TolerationDuration: 30 * time.Minute, Priority: 90, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		// Include healthy nodes to exercise ordering within a mixed NodePool.
		healthyClaims, healthyNodes := test.NodeClaimsAndNodes(8, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range healthyNodes {
			initNode(healthyClaims[i], healthyNodes[i])
		}
		lowClaim, lowNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		highClaim, highNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		initNode(lowClaim, lowNode)
		initNode(highClaim, highNode)
		markUnhealthy(lowNode, "LowPriority")
		markUnhealthy(highNode, "HighPriority")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		// The budget allows one; ordering must pick the high-priority node.
		Expect(cmds[0].Sources()[0].Node.Name).To(Equal(highNode.Name))
	})

	// Two nodes that broke at the same moment have equal repair scores, so repair should pick the one whose name sorts
	// first. Repair checks each node at a slightly different time, so it must score both at one time before choosing.
	// Otherwise the node checked last would look more overdue and win.
	It("should break a tie by node name between candidates resolved at different times", Label("P4.12"), func() {
		// Repair stops when more than 20% of a pool's nodes are unhealthy, so break only 2 of 10 nodes.
		nodeClaims, nodes := test.NodeClaimsAndNodes(10, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
		}
		// Break both nodes at the same moment, after all nodes exist, so they're equally overdue.
		env.Clock.SetTime(time.Now())
		markUnhealthy(nodes[0], "BadNode")
		markUnhealthy(nodes[1], "BadNode")
		// Wait past the 30 minute toleration, so repair can act on both.
		env.Clock.Step(31 * time.Minute)

		candidates := candidatesOf(repair)
		Expect(candidates).To(HaveLen(2))
		// candidates[0] has the name that sorts first, so it should win the tie.
		sort.Slice(candidates, func(i, j int) bool { return candidates[i].Name() < candidates[j].Name() })
		// Check the winner, then the other node one second later. If repair kept the score from when each node was
		// checked, the node checked later would look more overdue and win.
		clk := clocktesting.NewFakeClock(env.Clock.Now())
		resolvedAt := &repairResolvedAt{Repair: disruption.NewRepair(cluster, env.Client, clk), clk: clk, at: map[string]time.Time{
			candidates[0].Name(): env.Clock.Now(),
			candidates[1].Name(): env.Clock.Now().Add(time.Second),
		}}

		// Pass the other node first, so repair has to compare the two to pick the winner.
		cmds := generateMoves(resolvedAt)
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Sources()[0].Name()).To(Equal(candidates[0].Name()))
	})

	// Repair breaks score ties on disruption cost, and a node's cost depends on how much of its lifetime is left. So
	// every node's cost must be worked out as of the same time. Otherwise two identical nodes would get slightly
	// different costs, and the node checked last would look cheaper and win.
	It("should build every candidate of a pass as of one time", func() {
		// Give the nodes a lifetime (expireAfter), so their cost changes as time passes.
		nodeClaims, nodes := test.NodeClaimsAndNodes(2, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}, Spec: v1.NodeClaimSpec{ExpireAfter: v1.MustParseNillableDuration("720h")}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
			// A pod gives the node a cost above zero. With no pods, both costs would be zero whatever the time.
			bindReschedulablePod(nodes[i])
			markUnhealthy(nodes[i], "BadNode")
		}
		// Wait past the 30 minute toleration, so repair can act on both.
		env.Clock.Step(31 * time.Minute)
		// Make both nodes the same age, so at any one moment they have the same time left and the same cost.
		stored := ExpectExists(ctx, env.Client, nodeClaims[1])
		stored.CreationTimestamp = ExpectExists(ctx, env.Client, nodeClaims[0]).CreationTimestamp
		cluster.UpdateNodeClaim(stored)
		// Use a clock that moves forward every time it's read, like a real clock does.
		clk := tickingClock{FakeClock: clocktesting.NewFakeClock(env.Clock.Now())}

		all, err := planner.NewReader(plannerClients(clk), steps(), nil).Candidates(ctx, planner.Repair)
		Expect(err).NotTo(HaveOccurred())
		candidates := lo.Filter(all, func(c *planner.Candidate, _ int) bool { ok, _ := repair.ShouldDisrupt(ctx, c); return ok })
		Expect(candidates).To(HaveLen(2))
		// Both nodes must get the same cost, even though the clock moved on between them.
		Expect(candidates[0].DisruptionCost).To(BeNumerically(">", 0))
		Expect(candidates[0].DisruptionCost).To(Equal(candidates[1].DisruptionCost))
	})

	It("should not score a node using a reason-specific policy that does not match", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "Diagnostic", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "^Critical$", TolerationDuration: 30 * time.Minute, Priority: 90, Action: cloudprovider.ReplaceNode},
			{ConditionType: "Diagnostic", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Priority: 10, Action: cloudprovider.ReplaceNode},
			{ConditionType: "MediumPriority", ConditionStatus: corev1.ConditionFalse, ReasonRegex: ".*", TolerationDuration: 30 * time.Minute, Priority: 50, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		healthyClaims, healthyNodes := test.NodeClaimsAndNodes(8, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range healthyNodes {
			initNode(healthyClaims[i], healthyNodes[i])
		}
		fallbackClaim, fallbackNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		mediumClaim, mediumNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		initNode(fallbackClaim, fallbackNode)
		initNode(mediumClaim, mediumNode)
		markUnhealthyWithReason(fallbackNode, "Diagnostic", "Unknown")
		markUnhealthy(mediumNode, "MediumPriority")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Sources()[0].Node.Name).To(Equal(mediumNode.Name))
	})

	It("should not score a node using a matching policy whose toleration has not elapsed", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "Diagnostic", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "^failure$", TolerationDuration: time.Hour, Priority: 100, Action: cloudprovider.ReplaceNode},
			{ConditionType: "Diagnostic", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "failure", Priority: 0, Action: cloudprovider.ReplaceNode},
			{ConditionType: "Diagnostic", ConditionStatus: corev1.ConditionFalse, Priority: 0, Action: cloudprovider.ReplaceNode},
			{ConditionType: "MediumPriority", ConditionStatus: corev1.ConditionFalse, ReasonRegex: ".*", Priority: 50, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		healthyClaims, healthyNodes := test.NodeClaimsAndNodes(8, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range healthyNodes {
			initNode(healthyClaims[i], healthyNodes[i])
		}
		waitingClaim, waitingNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		mediumClaim, mediumNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		initNode(waitingClaim, waitingNode)
		initNode(mediumClaim, mediumNode)
		markUnhealthyWithReason(waitingNode, "Diagnostic", "failure")
		markUnhealthy(mediumNode, "MediumPriority")

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Sources()[0].Node.Name).To(Equal(mediumNode.Name))
	})

	It("should resolve the governing condition using only policies matching its reason", func() {
		diagnosticGracePeriod := 10 * time.Minute
		mediumGracePeriod := 5 * time.Minute
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "Diagnostic", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "^Critical$", TolerationDuration: 30 * time.Minute, TerminationGracePeriod: lo.ToPtr(time.Duration(0)), Priority: 90, Action: cloudprovider.ReplaceNode},
			{ConditionType: "Diagnostic", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, TerminationGracePeriod: &diagnosticGracePeriod, Priority: 10, Action: cloudprovider.ReplaceNode},
			{ConditionType: "MediumPriority", ConditionStatus: corev1.ConditionFalse, ReasonRegex: ".*", TolerationDuration: 30 * time.Minute, TerminationGracePeriod: &mediumGracePeriod, Priority: 50, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		healthyClaims, healthyNodes := test.NodeClaimsAndNodes(4, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range healthyNodes {
			initNode(healthyClaims[i], healthyNodes[i])
		}
		initNode(nodeClaim, node)
		markUnhealthyWithReason(node, "Diagnostic", "Unknown")
		markUnhealthy(node, "MediumPriority")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].DrainBound(cmds[0].Sources()[0])).NotTo(BeNil())
		Expect(*cmds[0].DrainBound(cmds[0].Sources()[0])).To(Equal(mediumGracePeriod))
	})

	// A node's score is the argmax of rank+age/τ over ALL its matching conditions, not the score of its
	// highest-priority condition. Node A has a fresh high-priority condition (just past toleration) and a long-starving
	// low-priority one; node B has a moderately-aged high-priority condition. Scoring A off only its high-priority
	// (fresh) condition would rank it below B and repair B first; the argmax lifts A above B on its starving condition.
	It("should order a node by its most urgent condition, not just its highest-priority one", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "LowPriority", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Priority: 10, Action: cloudprovider.ReplaceNode},
			{ConditionType: "HighPriority", ConditionStatus: corev1.ConditionFalse, ReasonRegex: ".*", TolerationDuration: 30 * time.Minute, Priority: 90, Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		// Healthy peers ensure candidate ordering is evaluated in a realistically populated NodePool.
		healthyClaims, healthyNodes := test.NodeClaimsAndNodes(8, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range healthyNodes {
			initNode(healthyClaims[i], healthyNodes[i])
		}
		aClaim, aNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		bClaim, bNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		initNode(aClaim, aNode)
		initNode(bClaim, bNode)

		markUnhealthy(aNode, "LowPriority")  // A's low-priority condition starts starving now
		env.Clock.Step(60 * time.Minute)     //
		markUnhealthy(bNode, "HighPriority") // B's high-priority condition is moderately aged
		env.Clock.Step(87 * time.Minute)     //
		markUnhealthy(aNode, "HighPriority") // A's high-priority condition is fresh (just past toleration)
		env.Clock.Step(33 * time.Minute)     // now: A.low age=5τ (score 5), A.high age≈0.1τ (score 1.1), B.high age=3τ (score 4)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		// argmax(A)=5 (its starving low-priority condition) > score(B)=4; scoring A off its fresh high-priority
		// condition (1.1) would have picked B.
		Expect(cmds[0].Sources()[0].Node.Name).To(Equal(aNode.Name))
	})

	// After any required replacements are ready, the drain deadline is stamped immediately before the delete
	// request (not at command-computation time), so replacement-launch latency can't erode the window. A forceful (0)
	// policy stamps an immediate deadline, so repair is never the unbounded hang.
	It("should stamp a forceful (immediate) termination deadline before requesting deletion", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, TerminationGracePeriod: lo.ToPtr(time.Duration(0)), Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		nodeClaim.Finalizers = append(nodeClaim.Finalizers, "karpenter.sh/test-finalizer") // survive Delete so we can read the stamp
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		// Not stamped at command-computation time...
		Expect(ExpectExists(ctx, env.Client, nodeClaim).Annotations).ToNot(HaveKey(v1.NodeClaimTerminationTimestampAnnotationKey))
		// ...stamped immediately before the queue requests candidate deletion.
		ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])
		expectRepairDrainStarted(cmds[0].Sources()[0].NodeClaim)
		Expect(ExpectExists(ctx, env.Client, nodeClaim).Annotations).To(
			HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, env.Clock.Now().Format(time.RFC3339)))
	})

	It("should preserve an existing earlier termination deadline", Label("P0.6", "P3.13"), func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, TerminationGracePeriod: lo.ToPtr(10 * time.Minute), Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		nodeClaim.Finalizers = append(nodeClaim.Finalizers, "karpenter.sh/test-finalizer")
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])

		deadline := env.Clock.Now().Add(5 * time.Minute)
		current := ExpectExists(ctx, env.Client, nodeClaim)
		current.Annotations = lo.Assign(current.Annotations, map[string]string{
			v1.NodeClaimTerminationTimestampAnnotationKey: deadline.Format(time.RFC3339),
		})
		Expect(env.Client.Update(ctx, current)).To(Succeed())

		ExpectStepsReconciled(cmds[0].Sources()[0].NodeClaim)
		Expect(ExpectExists(ctx, env.Client, nodeClaim).Annotations).To(
			HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, deadline.Format(time.RFC3339)))
	})

	It("should retry a failed termination-deadline patch without losing the deadline", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, TerminationGracePeriod: lo.ToPtr(time.Duration(0)), Action: cloudprovider.ReplaceNode},
		})
		injectedErr := errors.New("injected termination timestamp patch failure")
		failingClient := &terminationTimestampPatchErrorClient{Client: env.Client, err: injectedErr, failNext: true}
		failingController, _ := newRepairOnlyController(func(c *planner.Clients) { c.KubeClient = failingClient })

		nodeClaim.Finalizers = append(nodeClaim.Finalizers, "karpenter.sh/test-finalizer")
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, failingController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])

		// The deadline is stamped when the drain starts, MinDrainTime after the source was closed.
		env.Clock.Step(termination.MinDrainTime)
		result, err := steps().Reconcile(ctx, cmds[0])
		Expect(err).ToNot(HaveOccurred())
		Expect(result.RequeueAfter).To(BeNumerically(">", 0))
		Expect(failingClient.failNext).To(BeFalse())
		Expect(cmds[0].Sources()[0].NodeClaim.Annotations).ToNot(HaveKey(v1.NodeClaimTerminationTimestampAnnotationKey))
		current := ExpectExists(ctx, env.Client, nodeClaim)
		Expect(current.Annotations).ToNot(HaveKey(v1.NodeClaimTerminationTimestampAnnotationKey))
		Expect(current.DeletionTimestamp.IsZero()).To(BeTrue())

		ExpectStepReconciled(cmds[0].Sources()[0].NodeClaim)
		Expect(ExpectExists(ctx, env.Client, nodeClaim).Annotations).To(
			HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, env.Clock.Now().Format(time.RFC3339)))
	})

	// When both the policy and the NodeClaim bound the drain, the smaller (most forceful) wins.
	It("should stamp min(policy TGP, NodeClaim TGP) before requesting deletion", Label("P3.13"), func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, TerminationGracePeriod: lo.ToPtr(20 * time.Minute), Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		nodeClaim.Spec.TerminationGracePeriod = &metav1.Duration{Duration: 5 * time.Minute}
		nodeClaim.Finalizers = append(nodeClaim.Finalizers, "karpenter.sh/test-finalizer") // survive Delete so we can read the stamp
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])
		expectRepairDrainStarted(cmds[0].Sources()[0].NodeClaim)
		// min(20m, 5m) -> 5m, stamped immediately before the delete request.
		Expect(ExpectExists(ctx, env.Client, nodeClaim).Annotations).To(
			HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, env.Clock.Now().Add(5*time.Minute).Format(time.RFC3339)))
	})

	It("should act on and meter the highest-priority eligible condition", func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "LowPriority", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Priority: 10, TerminationGracePeriod: lo.ToPtr(15 * time.Minute), Action: cloudprovider.ReplaceNode},
			{ConditionType: "HighPriority", ConditionStatus: corev1.ConditionFalse, ReasonRegex: ".*", TolerationDuration: 30 * time.Minute, Priority: 90, TerminationGracePeriod: lo.ToPtr(5 * time.Minute), Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		nodeClaim.Status.ImageID = "ami-test-1234"
		nodeClaim.Finalizers = append(nodeClaim.Finalizers, "karpenter.sh/test-finalizer")
		initNode(nodeClaim, node)
		markUnhealthy(node, "LowPriority")
		markUnhealthy(node, "HighPriority")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		expectRepairDrainStarted(cmds[0].Sources()[0].NodeClaim)
		Expect(ExpectExists(ctx, env.Client, nodeClaim).Annotations).To(
			HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, env.Clock.Now().Add(5*time.Minute).Format(time.RFC3339)))
		ExpectMetricCounterValue(disruption.NodeClaimsUnhealthyDisruptedTotal, 1, map[string]string{
			disruption.RepairCondition.Name: "high_priority",
			metrics.NodePoolLabel:           nodePool.Name,
			metrics.CapacityTypeLabel:       v1.CapacityTypeOnDemand,
			disruption.ImageID.Name:         "ami-test-1234",
			metrics.TerminationModeLabel:    metrics.TerminationModeEventual,
		})
	})

	// The deadline is stamped only after required replacement readiness, so a replacement that never becomes healthy
	// leaves the original both un-terminated AND un-stamped (the bounded policy proves it would stamp if termination ran).
	It("should neither terminate nor stamp a deadline when the replacement never becomes healthy", Label("P3.16", "P5.5"), func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, TerminationGracePeriod: lo.ToPtr(10 * time.Minute), Action: cloudprovider.ReplaceNode},
		})
		newRepairController()
		initNode(nodeClaim, node)
		bindReschedulablePod(node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		// Do NOT make the replacement ready; reconciling the queue must neither terminate nor stamp the original.
		expectRepairDrainStarted(cmds[0].Sources()[0].NodeClaim)
		nc := ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nc.DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(nc.Annotations).ToNot(HaveKey(v1.NodeClaimTerminationTimestampAnnotationKey))
	})

	It("should not bypass a blocking pod without a bounded drain", Label("P2.14", "P2.28"), func() {
		initNode(nodeClaim, node)
		bindBlockingPod(node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(0))
		Expect(recorder.DetectedEvent("repair requires a termination grace period to bypass blocking pods")).To(BeTrue())
	})

	It("should size replacement capacity for a blocking pod when the drain is bounded", Label("P2.14"), func() {
		useRepairPolicies([]cloudprovider.RepairPolicy{
			{
				ConditionType:          "BadNode",
				ConditionStatus:        corev1.ConditionFalse,
				TolerationDuration:     30 * time.Minute,
				TerminationGracePeriod: lo.ToPtr(5 * time.Minute),
				Action:                 cloudprovider.ReplaceNode,
			},
		})
		newRepairController()
		initNode(nodeClaim, node)
		blockingPod := bindBlockingPod(node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
		Expect(cmds[0].Launches()).To(HaveLen(1))
		Expect(lo.Map(cmds[0].Launches()[0].Pods, func(p *corev1.Pod, _ int) string {
			return p.Name
		})).To(ContainElement(blockingPod.Name))
	})

	It("should repair a static NodePool with a one-for-one replacement from the same pool", Label("P4.12"), func() {
		nodePool = test.StaticNodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Replicas: lo.ToPtr[int64](5),
				Disruption: v1.Disruption{
					Budgets: []v1.Budget{{Nodes: "100%"}},
				},
			},
		})
		ExpectApplied(ctx, env.Client, nodePool)
		nodeClaims, nodes := test.NodeClaimsAndNodes(5, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
		}
		markUnhealthy(nodes[0], "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		cmds := steps().Moves()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Sources()[0].NodePool.Name).To(Equal(nodePool.Name))
		Expect(cmds[0].Launches()).To(HaveLen(1))
		Expect(cmds[0].Launches()[0].NodePoolName).To(Equal(nodePool.Name))
		Expect(cmds[0].Launches()[0].IsStaticNodeClaim).To(BeTrue())
	})

	It("should honor a static NodePool node limit before reserving replacement capacity", func() {
		nodePool = test.StaticNodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Replicas: lo.ToPtr[int64](5),
				Limits:   v1.Limits{resources.Node: resource.MustParse("5")},
				Disruption: v1.Disruption{
					Budgets: []v1.Budget{{Nodes: "100%"}},
				},
			},
		})
		ExpectApplied(ctx, env.Client, nodePool)
		nodeClaims, nodes := test.NodeClaimsAndNodes(5, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
		}
		markUnhealthy(nodes[0], "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		Expect(steps().Moves()).To(BeEmpty())
	})

	It("should release a static replacement reservation when command admission loses a race", func() {
		nodePool = test.StaticNodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Replicas: lo.ToPtr[int64](5),
				Limits:   v1.Limits{resources.Node: resource.MustParse("6")},
				Disruption: v1.Disruption{
					Budgets: []v1.Budget{{Nodes: "100%"}},
				},
			},
		})
		ExpectApplied(ctx, env.Client, nodePool)
		nodeClaims, nodes := test.NodeClaimsAndNodes(5, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
		}
		markUnhealthy(nodes[0], "BadNode")
		env.Clock.Step(31 * time.Minute)
		Expect(candidatesOf(repair)).To(HaveLen(1))
		// Two passes plan the same repair; the first's move wins the race and starts, reserving the static slot below
		// the limit for its replacement.
		winner, loser := generateMoves(repair), generateMoves(repair)
		Expect(winner).To(HaveLen(1))
		Expect(loser).To(HaveLen(1))
		Expect(executeMoves(winner...).Started).To(HaveLen(1))

		// The move's checks run once, before step 1: its sources check finds the node already being disrupted and stops
		// the move before it launches or reserves anything.
		out := executeMoves(loser...)
		expectStoppedBy(out, planner.CheckSources)
		Expect(out.Stopped[loser[0]]).To(MatchError(ContainSubstring("another move has the node")))
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(6))

		// Only the winner's reservation is held: one more slot is free under a limit of 7.
		Expect(cluster.NodePoolState.ReserveNodeCount(nodePool.Name, 7, 1)).To(Equal(int64(1)))
		cluster.NodePoolState.ReleaseNodeCount(nodePool.Name, 1)
	})

	It("rechecks the Unhealthy budget before it starts a repair move", Label("P3.1", "P3.2"), func() {
		nodePool = test.StaticNodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Replicas: lo.ToPtr[int64](5),
				Limits:   v1.Limits{resources.Node: resource.MustParse("6")},
				Disruption: v1.Disruption{
					Budgets: []v1.Budget{{Nodes: "100%"}},
				},
			},
		})
		ExpectApplied(ctx, env.Client, nodePool)
		nodeClaims, nodes := test.NodeClaimsAndNodes(5, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
		for i := range nodes {
			initNode(nodeClaims[i], nodes[i])
		}
		markUnhealthy(nodes[0], "BadNode")
		env.Clock.Step(31 * time.Minute)
		Expect(candidatesOf(repair)).To(HaveLen(1))
		commands := generateMoves(repair)
		Expect(commands).To(HaveLen(1))
		// The unhealthy (NotReady) node doesn't count against the Unhealthy budget, so the move passes.
		Expect(checkBefore(commands[0], planner.Step1)).To(Succeed())

		// The Unhealthy budget drops to zero after the move was planned.
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0", Reasons: []v1.DisruptionReason{v1.DisruptionReasonUnhealthy}}}
		ExpectApplied(ctx, env.Client, nodePool)
		err := checkBefore(commands[0], planner.Step1)
		Expect(planner.StoppedBy(err)).To(Equal(planner.CheckBudget), "%v", err)
	})

	It("should propagate replacement simulation errors", func() {
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)
		Expect(candidatesOf(repair)).To(HaveLen(1))

		injectedErr := errors.New("injected pending pod list failure")
		failingClient := &podListErrorClient{Client: env.Client, err: injectedErr}
		failingProvisioner := provisioning.NewProvisioner(
			failingClient,
			recorder,
			cloudProvider,
			cluster,
			env.Clock,
			deviceallocation.NewController(failingClient),
			virtualpods.NewVirtualPodCache(failingClient),
			store,
		)
		_, failingRepair := newRepairOnlyController(func(c *planner.Clients) { c.Provisioner = failingProvisioner })

		commands, err := generate(failingRepair)
		Expect(commands).To(BeEmpty())
		Expect(err).To(MatchError(ContainSubstring(injectedErr.Error())))
	})

	It("should explicitly exclude standalone NodeClaims that have no safe replacement template", Label("P2.31"), func() {
		standaloneClaim, standaloneNode := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
			corev1.LabelTopologyZone: "test-zone-1a",
		}}})
		initNode(standaloneClaim, standaloneNode)
		markUnhealthy(standaloneNode, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)

		Expect(steps().Moves()).To(BeEmpty())
		Expect(recorder.DetectedEvent("repair requires a NodePool to construct and budget a safe replacement")).To(BeTrue())
	})

	// A node whose unhealthy condition does not match any RepairPolicy is left alone.
	It("should not repair a node whose condition does not match any policy", func() {
		initNode(nodeClaim, node)
		markUnhealthy(node, "SomeOtherCondition")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(0))
	})

	// Feature-gate off: repair does nothing even for an unhealthy node past toleration.
	It("should not repair when the NodeRepair feature gate is disabled", func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: new(false)}}))
		// NewRounds doesn't register repair, and repair itself takes no candidate.
		Expect(lo.ContainsBy(newRounds().First, isRepairMethod)).To(BeFalse())
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(0))
	})

	It("should not repair when --legacy-node-repair is set", func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{LegacyNodeRepair: new(true), FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
		// NewRounds registers legacy repair instead of repair, and repair itself takes no candidate.
		Expect(lo.ContainsBy(newRounds().First, isRepairMethod)).To(BeFalse())
		initNode(nodeClaim, node)
		markUnhealthy(node, "BadNode")
		env.Clock.Step(31 * time.Minute)

		ExpectSingletonReconciled(ctx, repairController)
		Expect(steps().Moves()).To(HaveLen(0))
	})

	Context("uninitialized nodes", func() {
		// registerNode applies a node/nodeclaim that registered but never initialized and syncs cluster state. Cluster
		// state skips an uninitialized node until registration syncs its instance type label.
		registerNode := func(nc *v1.NodeClaim, n *corev1.Node) {
			n.Labels = lo.Assign(n.Labels, map[string]string{v1.NodeRegisteredLabelKey: "true", corev1.LabelInstanceTypeStable: "default-instance-type"})
			nc.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
			nc.StatusConditions().SetTrue(v1.ConditionTypeRegistered)
			ExpectApplied(ctx, env.Client, nc, n)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))
		}

		It("should repair an unhealthy node that never initialized", Label("P2.16"), func() {
			registerNode(nodeClaim, node)
			markUnhealthy(node, "BadNode")
			env.Clock.Step(31 * time.Minute)

			ExpectSingletonReconciled(ctx, repairController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.DeleteDecision))

			ExpectStepsReconciled(cmds[0].Sources()[0].NodeClaim)
			ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaim)
			ExpectNotFound(ctx, env.Client, nodeClaim)
			ExpectMetricCounterValue(disruption.NodeClaimsUnhealthyDisruptedTotal, 1, map[string]string{
				"condition":           "bad_node",
				metrics.NodePoolLabel: nodePool.Name,
			})
		})

		It("should not repair a node that never registered", func() {
			node.Labels = lo.Assign(node.Labels, map[string]string{corev1.LabelInstanceTypeStable: "default-instance-type"})
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
			ExpectApplied(ctx, env.Client, nodeClaim, node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nodeClaim))
			markUnhealthy(node, "BadNode")
			env.Clock.Step(31 * time.Minute)

			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(BeEmpty())
			Expect(recorder.DetectedEvent("Node isn't initialized nor registered")).To(BeTrue())
		})

		It("should not repair before the toleration duration elapses", func() {
			registerNode(nodeClaim, node)
			markUnhealthy(node, "BadNode")
			env.Clock.Step(29 * time.Minute)

			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(BeEmpty())
		})

		It("should repair without disruption budget", func() {
			nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0"}}
			ExpectApplied(ctx, env.Client, nodePool)
			registerNode(nodeClaim, node)
			markUnhealthy(node, "BadNode")
			env.Clock.Step(31 * time.Minute)

			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(HaveLen(1))
		})

		It("should not consume disruption budget for initialized nodes", func() {
			nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
			ExpectApplied(ctx, env.Client, nodePool)
			registerNode(nodeClaim, node)
			markUnhealthy(node, "BadNode")
			env.Clock.Step(31 * time.Minute)
			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(HaveLen(1))

			// Five healthy nodes keep the second repair under the 20% circuit breaker.
			nodeClaims, nodes := test.NodeClaimsAndNodes(5, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
			for i := range nodes {
				initNode(nodeClaims[i], nodes[i])
			}
			markUnhealthy(nodes[0], "BadNode")
			env.Clock.Step(31 * time.Minute)
			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(HaveLen(2))
		})

		It("should measure the toleration from when the last reboot finished", func() {
			registerNode(nodeClaim, node)
			markUnhealthy(node, "BadNode")
			env.Clock.Step(40 * time.Minute)
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			nodeClaim.StatusConditions(status.WithClock(env.Clock)).SetFalse(v1.ConditionTypeRebooting, v1.RebootReasonSucceeded, "node rebooted and rejoined the cluster")
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nodeClaim))

			env.Clock.Step(29 * time.Minute)
			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(BeEmpty())

			env.Clock.Step(2 * time.Minute)
			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(HaveLen(1))
		})

		It("should not repair a rebooting node", func() {
			registerNode(nodeClaim, node)
			markUnhealthy(node, "BadNode")
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			nodeClaim.StatusConditions().SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonIssued, "rebooting")
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nodeClaim))
			env.Clock.Step(31 * time.Minute)

			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(BeEmpty())
		})

		It("should repair a node nominated for pending pods", func() {
			registerNode(nodeClaim, node)
			markUnhealthy(node, "BadNode")
			env.Clock.Step(31 * time.Minute)
			cluster.NominateNodeForPod(ctx, node.Spec.ProviderID)

			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(HaveLen(1))
		})

		It("should not repair a node carrying the do-not-repair annotation", func() {
			node.Annotations = lo.Assign(node.Annotations, map[string]string{v1.DoNotRepairAnnotationKey: "true"})
			registerNode(nodeClaim, node)
			markUnhealthy(node, "BadNode")
			env.Clock.Step(31 * time.Minute)

			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(BeEmpty())
		})

		It("should stop repairing a NodePool when more than 20% of its nodes are unhealthy", func() {
			nodeClaims, nodes := test.NodeClaimsAndNodes(3, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels()}})
			for i := range nodes {
				registerNode(nodeClaims[i], nodes[i])
			}
			markUnhealthy(nodes[0], "BadNode")
			markUnhealthy(nodes[1], "BadNode")
			env.Clock.Step(31 * time.Minute)

			ExpectSingletonReconciled(ctx, repairController)
			Expect(steps().Moves()).To(BeEmpty())
		})
	})
})
