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

// Specs that pin what the fork does today in the cases behavior_comparison.md (section 5, "Tests to add") lists as
// untested. Each asserts the current behavior, also where that behavior is a known gap.

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// evictionHoldClient holds each eviction request until released: an eviction the eviction queue has already sent when
// something else happens.
type evictionHoldClient struct {
	client.Client
	held    atomic.Bool
	release chan struct{}
}

func (c *evictionHoldClient) SubResource(name string) client.SubResourceClient {
	if name != "eviction" {
		return c.Client.SubResource(name)
	}
	return &evictionHoldSubResource{SubResourceClient: c.Client.SubResource(name), c: c}
}

type evictionHoldSubResource struct {
	client.SubResourceClient
	c *evictionHoldClient
}

func (s *evictionHoldSubResource) Create(ctx context.Context, obj client.Object, sub client.Object, opts ...client.SubResourceCreateOption) error {
	s.c.held.Store(true)
	<-s.c.release
	return s.SubResourceClient.Create(ctx, obj, sub, opts...)
}

// comparisonNodes are n NodeClaims and nodes of the cheapest instance type in nodePool, each with room for 32 CPUs,
// Consolidatable, and with a finalizer that keeps a deleted NodeClaim readable, as the termination finalizer does.
func comparisonNodes(nodePool *v1.NodePool, n int) ([]*v1.NodeClaim, []*corev1.Node) {
	nodeClaims, nodes := test.NodeClaimsAndNodes(n, v1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			v1.NodePoolLabelKey:            nodePool.Name,
			corev1.LabelInstanceTypeStable: leastExpensiveInstance.Name,
			v1.CapacityTypeLabelKey:        leastExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
			corev1.LabelTopologyZone:       leastExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
		}},
		Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100"),
		}},
	})
	for _, nc := range nodeClaims {
		nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		nc.Finalizers = append(nc.Finalizers, "test/keep")
	}
	return nodeClaims, nodes
}

// expectComparisonReopened expects the node open again: no taint, no DisruptionReason or drain record on its
// NodeClaim, not marked for deletion, and none of its pods on the eviction queue.
func expectComparisonReopened(nc *v1.NodeClaim, node *corev1.Node) {
	GinkgoHelper()
	Expect(ExpectExists(ctx, env.Client, node).Spec.Taints).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
	nc = ExpectExists(ctx, env.Client, nc)
	Expect(nc.DeletionTimestamp.IsZero()).To(BeTrue())
	Expect(nc.StatusConditions().Get(v1.ConditionTypeDisruptionReason)).To(BeNil())
	Expect(nc.StatusConditions().Get(v1.ConditionTypeDrained)).To(BeNil())
	Expect(nc.Annotations).ToNot(HaveKey(v1.NodeClaimTerminationTimestampAnnotationKey))
	Expect(cluster.Node(nc.Status.ProviderID).MarkedForDeletion()).To(BeFalse(), "marked for deletion")
	pods := comparisonNodePods(node.Name)
	Expect(lo.SomeBy(pods, func(p *corev1.Pod) bool { return evictionQueue.Has(p) })).To(BeFalse(), "a pod on the eviction queue")
}

// comparisonRSPod is a pod a ReplicaSet owns, created with opts.
func comparisonRSPod(opts test.PodOptions) *corev1.Pod {
	GinkgoHelper()
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	opts.ObjectMeta.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
	}}
	pod := test.Pod(opts)
	ExpectApplied(ctx, env.Client, pod)
	return pod
}

// comparisonNodePods are the pods bound to a node.
func comparisonNodePods(name string) []*corev1.Pod {
	GinkgoHelper()
	list := &corev1.PodList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())
	return lo.FilterMap(list.Items, func(p corev1.Pod, _ int) (*corev1.Pod, bool) { return &p, p.Spec.NodeName == name })
}

// withoutConsolidatable removes the Consolidatable condition, as on a NodeClaim whose consolidateAfter hasn't passed.
func withoutConsolidatable(nodeClaims ...*v1.NodeClaim) {
	for _, nc := range nodeClaims {
		nc.Status.Conditions = lo.Reject(nc.Status.Conditions, func(c status.Condition, _ int) bool { return c.Type == v1.ConditionTypeConsolidatable })
	}
}

var _ = Describe("Behavior comparison", func() {
	var nodePool *v1.NodePool
	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		ExpectApplied(ctx, env.Client, nodePool)
	})
	AfterEach(func() {
		for _, nc := range ExpectNodeClaims(ctx, env.Client) {
			ExpectFinalizersRemoved(ctx, env.Client, nc)
		}
	})
	// pdbStatus sets a PDB's status as the disruption controller would.
	pdbStatus := func(pdb *policyv1.PodDisruptionBudget, allowed, healthy, desired, expected int32) {
		GinkgoHelper()
		pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, DisruptionsAllowed: allowed,
			CurrentHealthy: healthy, DesiredHealthy: desired, ExpectedPods: expected}
		Expect(env.Client.Status().Update(ctx, pdb)).To(Succeed())
	}
	// emptyNode is an initialized, empty, consolidatable node of nodePool.
	emptyNode := func() (*v1.NodeClaim, *corev1.Node) {
		GinkgoHelper()
		ncs, ns := comparisonNodes(nodePool, 1)
		ExpectApplied(ctx, env.Client, ncs[0], ns[0])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, ns, ncs)
		return ncs[0], ns[0]
	}

	// behavior_comparison.md section 5, item 1 (unit analog; other cases in drift_test.go "Pods whose eviction is blocked").
	It("plans room on the replacement for a do-not-disrupt Deployment pod on a drifted node with a terminationGracePeriod", Label("P2.20", "P4.11", "P7.6"), func() {
		np := backoffNodePool()
		nc, node, _ := driftedNodeClaimAndNode(np.Name, -time.Hour, nil)
		nc.Spec.TerminationGracePeriod = &metav1.Duration{Duration: 5 * time.Minute}
		ExpectApplied(ctx, env.Client, np, nc, node)
		pod := comparisonRSPod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})
		ExpectManualBinding(ctx, env.Client, pod, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})

		ExpectSingletonReconciled(ctx, disruptionController)

		// The pod is deleted at the deadline and its ReplicaSet recreates it: the move launches a node with room for it.
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Launches()).To(HaveLen(1))
		Expect(newNodeBinds(moves[0])).To(ConsistOf(pod.Name))
	})

	// behavior_comparison.md section 5, item 2 (unit analog of the kind run).
	It("deletes the source a shared PDB let drain, gives up the other after the drain timeout, holds it back, and stays within limits.nodes", Label("P2.19", "P3.9", "P3.15", "P5.6", "P7.1"), func() {
		nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("3")}
		ExpectApplied(ctx, env.Client, nodePool)
		nodeClaims, nodes := comparisonNodes(nodePool, 3)
		// The third node takes the others' pods, and isn't a candidate itself.
		nodes[2].Annotations = lo.Assign(nodes[2].Annotations, map[string]string{v1.DoNotDisruptAnnotationKey: "true"})
		for i := range nodes {
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		paced := map[string]string{"app": "paced"}
		for _, n := range nodes[:2] {
			p := bindPodTo(n, nil)
			p.Labels = lo.Assign(p.Labels, paced)
			ExpectApplied(ctx, env.Client, p)
			ExpectPodsStateUpdated(p)
		}
		ExpectPodsStateUpdated(bindPodTo(nodes[2], nil))
		// One PDB selects a pod on each source and allows one disruption: the first eviction uses it up.
		pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: paced, MaxUnavailable: fromInt(1)})
		ExpectApplied(ctx, env.Client, pdb)
		pdbStatus(pdb, 1, 1, 2, 2)

		moves := generateMoves(disruption.NewMultiNodeConsolidation(disruption.WithDelay(0)))
		Expect(moves).ToNot(BeEmpty())
		move := moves[0]
		Expect(move.Sources()).To(HaveLen(2))
		Expect(move.Launches()).To(BeEmpty())
		Expect(executeMoves(move).Started).To(HaveLen(1))
		under := move.Sources()[0].NodeClaim

		env.Clock.Step(termination.MinDrainTime)
		ExpectStepReconciled(under)
		Expect(drainStarted(under)).To(BeTrue())
		ExpectEvictionsCompleted(move)
		ExpectStepReconciled(under)
		// One source emptied and was deleted; the PDB holds the other's pod.
		drained, held := lo.FilterReject(move.Sources(), func(c *planner.Candidate, _ int) bool {
			return !ExpectExists(ctx, env.Client, c.NodeClaim).DeletionTimestamp.IsZero()
		})
		Expect(drained).To(HaveLen(1))
		Expect(held).To(HaveLen(1))
		Expect(comparisonNodePods(held[0].Node.Name)).To(HaveLen(1))
		Expect(steps().Moves()).To(HaveLen(1))

		// A pod that fits on none of the nodes goes pending while the other source drains: the NodePool is at its limit.
		other := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name}})
		ExpectProvisioned(ctx, env.Client, cluster, cloudProvider, prov, other)
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(3))

		env.Clock.Step(options.FromContext(ctx).DisruptionDrainTimeout + time.Second)
		ExpectStepReconciled(under)
		Expect(steps().Moves()).To(BeEmpty())
		expectComparisonReopened(held[0].NodeClaim, held[0].Node)
		Expect(steps().HeldBack(held[0].Key())).To(BeTrue())
		// Reopening the held source doesn't take the NodePool over its limit.
		ExpectProvisioned(ctx, env.Client, cluster, cloudProvider, prov, other)
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(3))
	})

	// behavior_comparison.md section 5, item 6.
	Context("A node that becomes Consolidatable after a pass that found nothing", func() {
		// markConsolidatable sets Consolidatable on the NodeClaims, as the nodeclaim disruption controller does once
		// consolidateAfter passes, and tells cluster state. Nothing else changes.
		markConsolidatable := func(nodeClaims ...*v1.NodeClaim) {
			GinkgoHelper()
			for _, nc := range nodeClaims {
				nc = ExpectExists(ctx, env.Client, nc)
				nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
				ExpectApplied(ctx, env.Client, nc)
				ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))
			}
		}
		// pass runs a disruption pass and returns the moves it queued.
		pass := func() []*planner.Move {
			GinkgoHelper()
			ExpectSingletonReconciled(ctx, disruptionController)
			return steps().Moves()
		}
		// The controller doesn't call a method that has no candidates, so emptiness never sees an empty list, the only
		// case in which it marks the cluster consolidated.
		It("is removed by emptiness on the next pass", Label("P2.24", "P6.6"), func() {
			ncs, ns := comparisonNodes(nodePool, 1)
			withoutConsolidatable(ncs...)
			ExpectApplied(ctx, env.Client, ncs[0], ns[0])
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, ns, ncs)
			Expect(pass()).To(BeEmpty())

			markConsolidatable(ncs...)
			moves := pass()
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Facts.Reason).To(Equal(v1.DisruptionReasonEmpty))
		})
		// U-G6: single-node and multi-node consolidation mark the cluster consolidated after a pass in which another
		// candidate gave nothing, and Consolidatable changing doesn't mark it unconsolidated.
		It("isn't consolidated until the cluster's consolidated state expires 5 minutes later, after a pass in which another candidate gave nothing", Label("P2.24", "P5.20"), func() {
			ncs, ns := comparisonNodes(nodePool, 2)
			// The pod on the first node fits only there, so that node can't be consolidated.
			ns[0].Labels = lo.Assign(ns[0].Labels, map[string]string{deviceLabel: "only-here"})
			withoutConsolidatable(ncs[1])
			for i := range ns {
				ExpectApplied(ctx, env.Client, ncs[i], ns[i])
			}
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, ns, ncs)
			ExpectPodsStateUpdated(bindPodTo(ns[0], map[string]string{deviceLabel: "only-here"}), bindPodTo(ns[1], nil))
			Expect(pass()).To(BeEmpty())

			markConsolidatable(ncs[1])
			Expect(pass()).To(BeEmpty())
			env.Clock.Step(4*time.Minute + 50*time.Second)
			Expect(pass()).To(BeEmpty())
			env.Clock.Step(15 * time.Second)
			moves := pass()
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Facts.Reason).To(Equal(v1.DisruptionReasonUnderutilized))
			Expect(moves[0].Sources()[0].Node.Name).To(Equal(ns[1].Name))
		})
	})

	// behavior_comparison.md section 5, item 8: a static drift drain no longer gives up, as upstream's termination doesn't.
	It("keeps draining a static drift move without a deadline past the drain timeout, and removes the source once the PDB allows", Label("P1.30", "P5.6", "P7.3"), func() {
		static := test.StaticNodePool(v1.NodePool{Spec: v1.NodePoolSpec{
			Replicas: new(int64(1)),
			Disruption: v1.Disruption{Budgets: []v1.Budget{
				{Nodes: "100%", Reasons: []v1.DisruptionReason{v1.DisruptionReasonDrifted}},
				{Nodes: "0", Reasons: []v1.DisruptionReason{v1.DisruptionReasonUnderutilized, v1.DisruptionReasonEmpty}},
			}},
		}})
		ExpectApplied(ctx, env.Client, static)
		ncs, ns := test.NodeClaimsAndNodes(1, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            static.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}, Finalizers: []string{"test/keep"}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		source, sourceNC := ns[0], ncs[0]
		sourceNC.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		ExpectApplied(ctx, env.Client, sourceNC, source)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, ns, ncs)
		pod := bindPodTo(source, nil)
		pod.Labels = lo.Assign(pod.Labels, map[string]string{"app": "held"})
		ExpectApplied(ctx, env.Client, pod)
		ExpectPodsStateUpdated(pod)

		ExpectSingletonReconciled(ctx, disruptionController)
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		move := moves[0]
		Expect(move.Facts.Reason).To(Equal(v1.DisruptionReasonDrifted))
		Expect(move.Launches()).To(HaveLen(1))
		replacement := move.Launches()[0].Name
		ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, move)
		env.Clock.Step(termination.MinDrainTime)
		ExpectStepReconciled(sourceNC)
		Expect(drainStarted(sourceNC)).To(BeTrue())
		// A PDB now holds the source's pod for longer than the drain timeout.
		pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"app": "held"}, MaxUnavailable: fromInt(1)})
		ExpectApplied(ctx, env.Client, pdb)
		pdbStatus(pdb, 0, 0, 1, 1)
		ExpectEvictionsCompleted(move)
		disruptionmetrics.DrainsAbandonedTotal.Reset()
		env.Clock.Step(options.FromContext(ctx).DisruptionDrainTimeout + time.Second)
		ExpectStepReconciled(sourceNC)
		// Still draining: the source stays closed, its pod stays queued, and nothing was given up.
		Expect(steps().Moves()).To(HaveLen(1))
		Expect(ExpectExists(ctx, env.Client, source).Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
		Expect(drainStarted(sourceNC)).To(BeTrue())
		Expect(evictionQueue.Has(pod)).To(BeTrue())
		_, abandoned := FindMetricWithLabelValues("karpenter_voluntary_disruption_drains_abandoned_total", map[string]string{"nodepool": static.Name})
		Expect(abandoned).To(BeFalse())
		Expect(ExpectNodeClaims(ctx, env.Client)).To(ContainElement(HaveField("Name", replacement)))

		// The PDB allows the eviction again: the drain finishes and the source is removed.
		pdbStatus(pdb, 1, 1, 1, 1)
		ExpectEvictionsCompleted(move)
		ExpectStepsReconciled(sourceNC)
		Expect(steps().Moves()).To(BeEmpty())
		Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeFalse())
	})

	// behavior_comparison.md section 5, item 10 (the disruption half; budget parsing is in pkg/apis).
	Context("Budgets", func() {
		It("freezes nothing with a budget of 0 whose reasons are an explicit empty list", Label("P3.19", "P7.13"), func() {
			// kubectl sends `reasons: []`, which the API server keeps; a Go client omits the empty list and gets the
			// default reasons instead.
			Expect(env.Client.Patch(ctx, nodePool, client.RawPatch(types.MergePatchType,
				[]byte(`{"spec":{"disruption":{"budgets":[{"nodes":"0","reasons":[]}]}}}`)))).To(Succeed())
			stored := ExpectExists(ctx, env.Client, nodePool)
			Expect(stored.Spec.Disruption.Budgets).To(HaveLen(1))
			Expect(stored.Spec.Disruption.Budgets[0].Reasons).ToNot(BeNil())
			Expect(stored.Spec.Disruption.Budgets[0].Reasons).To(BeEmpty())
			emptyNode()

			ExpectSingletonReconciled(ctx, disruptionController)
			moves := steps().Moves()
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Facts.Reason).To(Equal(v1.DisruptionReasonEmpty))
		})
		It("freezes an empty node with a budget of 0 whose empty reasons list a Go client sent, since the API server defaults it", Label("P3.20"), func() {
			nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0", Reasons: []v1.DisruptionReason{}}}
			ExpectApplied(ctx, env.Client, nodePool)
			Expect(ExpectExists(ctx, env.Client, nodePool).Spec.Disruption.Budgets[0].Reasons).To(ConsistOf(
				v1.DisruptionReasonEmpty, v1.DisruptionReasonDrifted, v1.DisruptionReasonUnderutilized))
			emptyNode()

			ExpectSingletonReconciled(ctx, disruptionController)
			Expect(steps().Moves()).To(BeEmpty())
		})
		It("doesn't remove an empty node when a budget for Drifted only has a cron that doesn't parse, beside a valid Empty budget", Label("P3.22", "P7.14"), func() {
			nodePool.Spec.Disruption.Budgets = []v1.Budget{
				{Nodes: "100%", Reasons: []v1.DisruptionReason{v1.DisruptionReasonDrifted}, Schedule: new("a b c d e"), Duration: &metav1.Duration{Duration: time.Hour}},
				{Nodes: "100%", Reasons: []v1.DisruptionReason{v1.DisruptionReasonEmpty}},
			}
			ExpectApplied(ctx, env.Client, nodePool)
			emptyNode()

			ExpectSingletonReconciled(ctx, disruptionController)
			// The broken budget fails closed for every reason, Empty included.
			Expect(steps().Moves()).To(BeEmpty())
		})
	})

	// behavior_comparison.md section 5, item 11.
	It("removes a source without evicting its pod that tolerates the disrupted taint", Label("P3.14", "P3.15"), func() {
		nodeClaims, nodes := comparisonNodes(nodePool, 2)
		for i := range nodes {
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		ExpectPodsStateUpdated(bindPodTo(nodes[0], nil), bindPodTo(nodes[0], nil), bindPodTo(nodes[0], nil))
		moved := bindPodTo(nodes[1], nil)
		tolerating := comparisonRSPod(test.PodOptions{Tolerations: []corev1.Toleration{{Key: v1.DisruptedTaintKey, Operator: corev1.TolerationOpExists}}})
		ExpectManualBinding(ctx, env.Client, tolerating, nodes[1])
		ExpectPodsStateUpdated(moved, tolerating)

		ExpectSingletonReconciled(ctx, disruptionController)
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		move := moves[0]
		Expect(move.Sources()).To(HaveLen(1))
		Expect(move.Sources()[0].Node.Name).To(Equal(nodes[1].Name))
		sourceNC := move.Sources()[0].NodeClaim

		env.Clock.Step(termination.MinDrainTime)
		ExpectStepReconciled(sourceNC)
		Expect(drainStarted(sourceNC)).To(BeTrue())
		Expect(evictionQueue.Has(moved)).To(BeTrue())
		Expect(evictionQueue.Has(tolerating)).To(BeFalse())
		ExpectStepsReconciled(sourceNC)
		Expect(steps().Moves()).To(BeEmpty())
		// The source is deleted with the tolerating pod still on it; it stays until the instance terminates.
		Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeFalse())
		stored := ExpectExists(ctx, env.Client, tolerating)
		Expect(stored.DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(stored.Spec.NodeName).To(Equal(nodes[1].Name))
	})

	// behavior_comparison.md section 5, item 12.
	Context("Legacy repair", func() {
		BeforeEach(func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{LegacyNodeRepair: new(true), FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
			useRepairPolicies([]cloudprovider.RepairPolicy{
				{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
			})
			// Legacy repair runs alone, so the specs see its moves only.
			disruptionController = disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, nodePoolBackoff, clusterCost,
				disruption.WithExecutor(newExecutor()), disruption.WithRounds(planner.Rounds{First: []planner.Method{disruption.NewLegacyRepair(cloudProvider, env.Clock)}}))
		})
		// unhealthy makes an initialized node with labels, unhealthy since now.
		unhealthy := func(labels map[string]string) (*v1.NodeClaim, *corev1.Node) {
			GinkgoHelper()
			nc, n := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels, Finalizers: []string{v1.TerminationFinalizer}}})
			ExpectApplied(ctx, env.Client, nc, n)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{n}, []*v1.NodeClaim{nc})
			n = ExpectExists(ctx, env.Client, n)
			n.Status.Conditions = append(n.Status.Conditions, corev1.NodeCondition{
				Type: "BadNode", Status: corev1.ConditionFalse, LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			ExpectApplied(ctx, env.Client, n)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
			return nc, n
		}
		poolLabels := func() map[string]string {
			return map[string]string{v1.NodePoolLabelKey: nodePool.Name, v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: "test-zone-1a"}
		}
		deleting := func(nc *v1.NodeClaim) bool { return !ExpectExists(ctx, env.Client, nc).DeletionTimestamp.IsZero() }
		pass := func() []*planner.Move {
			GinkgoHelper()
			ExpectSingletonReconciled(ctx, disruptionController)
			return steps().Moves()
		}
		It("leaves an unhealthy node whose pod has nowhere to go", Label("P2.30", "P3.10"), func() {
			nc, n := unhealthy(poolLabels())
			ExpectPodsStateUpdated(bindPodTo(n, map[string]string{deviceLabel: "nowhere"}))
			env.Clock.Step(31 * time.Minute)
			Expect(pass()).To(BeEmpty())
			Expect(deleting(nc)).To(BeFalse())
		})
		It("leaves an unhealthy NodeClaim that has no NodePool", Label("P2.30", "P2.31"), func() {
			labels := poolLabels()
			delete(labels, v1.NodePoolLabelKey)
			nc, _ := unhealthy(labels)
			env.Clock.Step(31 * time.Minute)
			Expect(pass()).To(BeEmpty())
			Expect(deleting(nc)).To(BeFalse())
		})
		It("leaves an unhealthy node while it is nominated for a pending pod, and deletes it once the nomination ends", Label("P2.11", "P2.30"), func() {
			nc, n := unhealthy(poolLabels())
			env.Clock.Step(31 * time.Minute)
			cluster.NominateNodeForPod(ctx, n.Spec.ProviderID)
			Expect(pass()).To(BeEmpty())
			Expect(deleting(nc)).To(BeFalse())

			env.Clock.Step(time.Minute)
			moves := pass()
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Facts.Reason).To(Equal(v1.DisruptionReasonUnhealthy))
		})
	})

	// behavior_comparison.md section 5, item 14.
	It("lets an eviction already sent go through after the move reopens the node", Label("P7.19"), func() {
		hold := &evictionHoldClient{Client: env.Client, release: make(chan struct{})}
		*evictionQueue = lo.FromPtr(terminator.NewQueue(env.Clock, hold, recorder))
		nodeClaims, nodes := comparisonNodes(nodePool, 2)
		for i := range nodes {
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		ExpectPodsStateUpdated(bindPodTo(nodes[0], nil), bindPodTo(nodes[0], nil))
		moved := bindPodTo(nodes[1], nil)
		ExpectPodsStateUpdated(moved)

		ExpectSingletonReconciled(ctx, disruptionController)
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		move := moves[0]
		source, sourceNC := move.Sources()[0].Node, move.Sources()[0].NodeClaim
		Expect(source.Name).To(Equal(nodes[1].Name))
		env.Clock.Step(termination.MinDrainTime)
		ExpectStepReconciled(sourceNC)
		Expect(drainStarted(sourceNC)).To(BeTrue())
		Expect(evictionQueue.Has(moved)).To(BeTrue())

		// The eviction queue has sent the pod's eviction, and the API server hasn't answered yet.
		done := make(chan error, 1)
		go func() {
			_, err := evictionQueue.Reconcile(ctx, moved)
			done <- err
		}()
		Eventually(hold.held.Load).Should(BeTrue())

		// A pod with do-not-disrupt binds to the source, so the move stops and reopens it.
		blocked := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})
		ExpectApplied(ctx, env.Client, blocked)
		ExpectManualBinding(ctx, env.Client, blocked, source)
		ExpectStepReconciled(sourceNC)
		Expect(steps().Moves()).To(BeEmpty())
		Expect(evictionQueue.Has(moved)).To(BeFalse())

		close(hold.release)
		Expect(<-done).To(Succeed())
		// The node stays, open, and the pod was evicted anyway.
		expectComparisonReopened(sourceNC, source)
		Expect(ExpectExists(ctx, env.Client, moved).DeletionTimestamp.IsZero()).To(BeFalse())
	})
})
