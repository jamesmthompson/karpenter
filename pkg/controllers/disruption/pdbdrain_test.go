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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// Two moves whose pods share a PDB that allows one disruption at a time can't drain together: the first drain's
// eviction takes the PDB's allowance, and the second move's check before step 2 would find a pod it can't evict now
// and stop it, after its replacement launched. The PDBs of the pods a move evicts are in its footprint, and a move
// waits before step 2 while another move drains under one of them (Executor.admitDrain).
var _ = Describe("Moves whose pods share a PodDisruptionBudget", func() {
	var it *cloudprovider.InstanceType
	var nodePool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	BeforeEach(func() {
		var ok bool
		it, ok = lo.Find(cloudProvider.InstanceTypes, func(it *cloudprovider.InstanceType) bool {
			// No reserved offering: a reservation's few slots would go to the first moves' replacements.
			return it.Capacity.Cpu().Cmp(resource.MustParse("2")) == 0 && !lo.SomeBy(it.Offerings, func(o *cloudprovider.Offering) bool {
				return o.CapacityType() == v1.CapacityTypeReserved
			})
		})
		Expect(ok).To(BeTrue())
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "100%"}}}}})
		ExpectApplied(ctx, env.Client, nodePool)
		// Three 2-cpu nodes, each with a 1.5-cpu pod: a node, or a replacement of it (2 cpu), holds one such pod, so a
		// move's pod can only go to its own replacement.
		nodeClaims, nodes = nil, nil
		for range 3 {
			capacity := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourcePods: resource.MustParse("10")}
			nc, n := test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: it.Name,
					v1.CapacityTypeLabelKey:        it.Offerings.Cheapest().Requirements.Get(v1.CapacityTypeLabelKey).Any(),
					corev1.LabelTopologyZone:       it.Offerings.Cheapest().Requirements.Get(corev1.LabelTopologyZone).Any(),
				}},
				Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID(), Capacity: capacity, Allocatable: capacity},
			})
			// A finalizer keeps a deleted NodeClaim readable, as the termination finalizer does.
			nc.Finalizers = append(nc.Finalizers, "test/keep")
			ExpectApplied(ctx, env.Client, nc, n)
			nodeClaims, nodes = append(nodeClaims, nc), append(nodes, n)
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
	})
	AfterEach(func() {
		for _, nc := range ExpectNodeClaims(ctx, env.Client) {
			ExpectFinalizersRemoved(ctx, env.Client, nc)
		}
	})

	// podOn binds a ReplicaSet's 1.5-cpu pod labeled app to node (no label for ""), before any move is planned.
	podOn := func(node *corev1.Node, app string) *corev1.Pod {
		GinkgoHelper()
		p := rsPod(test.PodOptions{
			ObjectMeta:           metav1.ObjectMeta{Labels: lo.Ternary(app == "", nil, map[string]string{"app": app})},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1500m")}},
		})
		ExpectManualBinding(ctx, env.Client, p, node)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
		ExpectPodsStateUpdated(p)
		return p
	}
	// podsOn binds two of a ReplicaSet's 750m-cpu pods labeled app to node: a replacement of the node holds both.
	podsOn := func(node *corev1.Node, app string) {
		GinkgoHelper()
		for range 2 {
			p := rsPod(test.PodOptions{
				ObjectMeta:           metav1.ObjectMeta{Labels: map[string]string{"app": app}},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("750m")}},
			})
			ExpectManualBinding(ctx, env.Client, p, node)
			ExpectPodsStateUpdated(p)
		}
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
	}
	// pdbAllowing is a PDB of the pods labeled app that allows n disruptions.
	pdbAllowing := func(app string, n int32) *policyv1.PodDisruptionBudget {
		GinkgoHelper()
		pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"app": app}, MaxUnavailable: fromInt(n)})
		ExpectApplied(ctx, env.Client, pdb)
		allow(pdb, n)
		return pdb
	}
	// pdbFor is a PDB of the pods labeled app that allows one disruption.
	pdbFor := func(app string) *policyv1.PodDisruptionBudget { GinkgoHelper(); return pdbAllowing(app, 1) }
	// replace plans a move that replaces node with a node of it (drift's replacement from the template).
	replace := func(n *corev1.Node) *planner.Move {
		GinkgoHelper()
		nct := pscheduling.NewNodeClaimTemplate(nodePool)
		nct.InstanceTypeOptions = []*cloudprovider.InstanceType{it}
		moves, err := generate(&replaceFromTemplate{Drift: plannerMethod[*disruption.Drift](), node: n.Name, nc: &pscheduling.NodeClaim{NodeClaimTemplate: *nct}})
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		return moves[0]
	}
	// start plans a move replacing each node, runs its step 1 and has its replacement launch and initialize, one move
	// after the other, then waits MinDrainTime. Each move's simulation then puts the pods of the moves before it on their
	// own replacements.
	start := func(ns ...*corev1.Node) []*planner.Move {
		GinkgoHelper()
		moves := lo.Map(ns, func(n *corev1.Node, _ int) *planner.Move {
			m := replace(n)
			out := disruptionController.Executor().Execute(ctx, []*planner.Move{m})
			Expect(out.Started).To(HaveLen(1), "%v", out)
			ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, m)
			// Cluster state sees the launches initialized, or the next move's destinations check would refuse them.
			for _, n := range ExpectNodes(ctx, env.Client) {
				ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
			}
			for _, nc := range ExpectNodeClaims(ctx, env.Client) {
				ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))
			}
			return m
		})
		env.Clock.Step(termination.MinDrainTime)
		return moves
	}
	// drained starts the move's drain and evicts its pods; the evicted pods' replacements aren't Ready yet.
	drained := func(m *planner.Move) {
		GinkgoHelper()
		ExpectStepReconciled(m.Sources()[0].NodeClaim)
		Expect(drainStarted(m.Sources()[0].NodeClaim)).To(BeTrue())
		ExpectEvictionsCompleted(m)
	}
	// waiting expects the move in flight, its drain not started, and its replacement still there.
	waiting := func(m *planner.Move) {
		GinkgoHelper()
		nc := m.Sources()[0].NodeClaim
		Expect(moveFor(nc)).To(BeIdenticalTo(m), "the move is still in flight")
		Expect(drainStarted(nc)).To(BeFalse())
		for _, l := range m.Launches() {
			ExpectExists(ctx, env.Client, &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: l.Name}})
		}
	}

	It("holds the second move before step 2 until the first one's drain finishes, then drains it", Label("P4.4"), func() {
		pdb := pdbFor("paced")
		podOn(nodes[0], "paced")
		podOn(nodes[1], "paced")
		moves := start(nodes[0], nodes[1])
		first, second := moves[0], moves[1]

		drained(first)
		allow(pdb, 0)
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)
		// Waiting for another drain isn't waiting for the launches: the launch timeout doesn't stop it.
		env.Clock.Step(steps().MaxRetryDuration())
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)

		// The first drain finishes, and the evicted pod's replacement is Ready.
		ExpectStepReconciled(first.Sources()[0].NodeClaim)
		Expect(moveFor(first.Sources()[0].NodeClaim)).To(BeNil())
		allow(pdb, 1)
		ExpectStepsReconciled(second.Sources()[0].NodeClaim)
		Expect(ExpectExists(ctx, env.Client, second.Sources()[0].NodeClaim).DeletionTimestamp.IsZero()).To(BeFalse(), "the second move removed its source")
		for _, l := range second.Launches() {
			ExpectExists(ctx, env.Client, &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: l.Name}})
		}
	})
	It("holds the second move while a PDB that allows 1 still reads 1: the first move's pod counts against it", Label("P4.4"), func() {
		pdbFor("paced")
		podOn(nodes[0], "paced")
		podOn(nodes[1], "paced")
		moves := start(nodes[0], nodes[1])
		first, second := moves[0], moves[1]
		// The PDB's status hasn't caught up with the first move's eviction.
		drained(first)
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)
	})
	It("drains two moves of 1 pod each at once under a PDB that allows 3, and holds a third move of 2 pods", Label("P4.4"), func() {
		pdb := pdbAllowing("wide", 3)
		podOn(nodes[0], "wide")
		podOn(nodes[1], "wide")
		podsOn(nodes[2], "wide")
		moves := start(nodes[0], nodes[1], nodes[2])
		a, b, c := moves[0], moves[1], moves[2]

		drained(a)
		// The PDB's status counts a's evicted pod: 2 more allowed, and b's 1 pod with a's draining one is 2.
		allow(pdb, 2)
		drained(b)
		Expect(moveFor(a.Sources()[0].NodeClaim)).ToNot(BeNil(), "the first drain is still going")
		// a's and b's pods with c's 2 are 4, more than the PDB allows even before the two evictions.
		allow(pdb, 3)
		ExpectStepReconciled(c.Sources()[0].NodeClaim)
		waiting(c)

		// a's drain ends and its evicted pod is Ready again: b's 1 pod and c's 2 are 3.
		ExpectStepReconciled(a.Sources()[0].NodeClaim)
		Expect(moveFor(a.Sources()[0].NodeClaim)).To(BeNil())
		ExpectStepReconciled(c.Sources()[0].NodeClaim)
		Expect(drainStarted(c.Sources()[0].NodeClaim)).To(BeTrue())
	})
	It("holds the second move after the first drain ends until the PDB allows the first move's evicted pod again", Label("P4.4"), func() {
		pdb := pdbFor("paced")
		podOn(nodes[0], "paced")
		podOn(nodes[1], "paced")
		moves := start(nodes[0], nodes[1])
		first, second := moves[0], moves[1]
		drained(first)
		allow(pdb, 0)
		// The first drain ends before its evicted pod's replacement is Ready.
		ExpectStepReconciled(first.Sources()[0].NodeClaim)
		Expect(moveFor(first.Sources()[0].NodeClaim)).To(BeNil())
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)

		allow(pdb, 1)
		ExpectStepsReconciled(second.Sources()[0].NodeClaim)
		Expect(ExpectExists(ctx, env.Client, second.Sources()[0].NodeClaim).DeletionTimestamp.IsZero()).To(BeFalse(), "the second move removed its source")
	})
	It("holds a PDB after the drain that ended for at most the drain hold, then lets the next move's checks judge it", Label("P4.4"), func() {
		pdb := pdbFor("paced")
		podOn(nodes[0], "paced")
		podOn(nodes[1], "paced")
		moves := start(nodes[0], nodes[1])
		first, second := moves[0], moves[1]
		drained(first)
		allow(pdb, 0)
		ExpectStepReconciled(first.Sources()[0].NodeClaim)
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)

		// The PDB never allows the pod again: past the hold, the second move goes on to its checks before step 2, and
		// the empty check stops it (as it would have without the hold).
		env.Clock.Step(planner.DrainHold)
		ExpectStepsReconciled(second.Sources()[0].NodeClaim)
		Expect(moveFor(second.Sources()[0].NodeClaim)).To(BeNil(), "the move stopped")
		Expect(ExpectExists(ctx, env.Client, second.Sources()[0].NodeClaim).DeletionTimestamp.IsZero()).To(BeTrue(), "the source was given back")
	})
	It("drains moves under different PDBs, or none, at the same time", Label("P4.4"), func() {
		x := pdbFor("x")
		pdbFor("y")
		podOn(nodes[0], "x")
		podOn(nodes[1], "y")
		podOn(nodes[2], "")
		moves := start(nodes[0], nodes[1], nodes[2])
		a, b, c := moves[0], moves[1], moves[2]

		drained(a)
		allow(x, 0)
		for _, m := range []*planner.Move{b, c} {
			ExpectStepReconciled(m.Sources()[0].NodeClaim)
			Expect(drainStarted(m.Sources()[0].NodeClaim)).To(BeTrue())
		}
		Expect(moveFor(a.Sources()[0].NodeClaim)).ToNot(BeNil(), "the first drain is still going")
	})
	It("ends the wait when the context ends, without stopping the move", Label("P4.4"), func() {
		pdb := pdbFor("paced")
		podOn(nodes[0], "paced")
		podOn(nodes[1], "paced")
		moves := start(nodes[0], nodes[1])
		first, second := moves[0], moves[1]
		drained(first)
		allow(pdb, 0)
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)
		ExpectStepReconciled(first.Sources()[0].NodeClaim)
		allow(pdb, 1)

		// The other drain is over, but the reconcile's context ended: the move neither drains nor stops.
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		res, err := steps().Reconcile(cancelled, second)
		Expect(err).ToNot(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		waiting(second)

		ExpectStepsReconciled(second.Sources()[0].NodeClaim)
		Expect(ExpectExists(ctx, env.Client, second.Sources()[0].NodeClaim).DeletionTimestamp.IsZero()).To(BeFalse())
	})
})

// allow sets how many disruptions a PDB allows now, as the disruption controller would.
func allow(pdb *policyv1.PodDisruptionBudget, n int32) {
	GinkgoHelper()
	pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, DisruptionsAllowed: n, CurrentHealthy: 2, DesiredHealthy: 1, ExpectedPods: 2}
	Expect(env.Client.Status().Update(ctx, pdb)).To(Succeed())
}
