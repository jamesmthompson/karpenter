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
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// Two moves whose pods share a PDB that allows one disruption at a time can't drain together: the first drain's
// eviction takes the PDB's allowance, and the second move's check before step 2 would find a pod it can't evict now
// and stop it, after its replacement launched. The PDBs of the pods a move evicts are in its footprint, and a move
// waits before step 2 while another move drains under one of them (pdbDrains, planner/blocked.go).
var _ = Describe("Moves whose pods share a PodDisruptionBudget", func() {
	var it *cloudprovider.InstanceType
	var nodePool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	// tgp is the terminationGracePeriod of the nodes' NodeClaims: a drift move's drain of them has a deadline then, and
	// what it can't evict by then is deleted.
	var tgp *metav1.Duration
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
		tgp = nil
	})
	// The nodes are made after every BeforeEach, so a Context can give their NodeClaims a terminationGracePeriod (tgp).
	JustBeforeEach(func() {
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
			nc.Spec.TerminationGracePeriod = tgp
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
	// podsOn binds n of a ReplicaSet's pods labeled app, 1.5 cpu between them, to node: a replacement of the node holds
	// them all.
	podsOn := func(node *corev1.Node, app string, n int) {
		GinkgoHelper()
		for range n {
			p := rsPod(test.PodOptions{
				ObjectMeta:           metav1.ObjectMeta{Labels: map[string]string{"app": app}},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: *resource.NewMilliQuantity(int64(1500/n), resource.DecimalSI)}},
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
		// An eventual move's wait for another drain isn't bounded by the wait for its launches: it isn't stopped.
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
	It("stops a graceful move that waits for another drain under its PDB longer than the wait for its launches, reopens its source and keeps its launch", Label("P4.4", "P5.3"), func() {
		pdb := pdbFor("paced")
		podOn(nodes[0], "paced")
		podOn(nodes[1], "paced")
		first := start(nodes[0])[0]
		// The second move is graceful: a consolidation's replace, made the same way, planned while the PDB allows.
		nct := pscheduling.NewNodeClaimTemplate(nodePool)
		nct.InstanceTypeOptions = []*cloudprovider.InstanceType{it}
		moves, err := generate(&gracefulReplace{&replaceFromTemplate{Drift: plannerMethod[*disruption.Drift](), node: nodes[1].Name, nc: &pscheduling.NodeClaim{NodeClaimTemplate: *nct}}})
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		second := moves[0]
		Expect(second.Facts.Class).To(Equal(planner.Graceful))
		Expect(disruptionController.Executor().Execute(ctx, []*planner.Move{second}).Started).To(HaveLen(1))
		ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, second)
		env.Clock.Step(termination.MinDrainTime)
		drained(first)
		allow(pdb, 0)
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)

		disruptionmetrics.FailedValidationsTotal.Reset()
		env.Clock.Step(steps().MaxRetryDuration())
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		// Stopped as upstream abandons a command whose validation fails: reopened, counted, and its launch kept.
		Expect(moveFor(second.Sources()[0].NodeClaim)).To(BeNil())
		expectReopened(second.Sources()[0].NodeClaim, nodes[1])
		ExpectMetricCounterValue(disruptionmetrics.FailedValidationsTotal, 1, map[string]string{"consolidation_type": "single"})
		for _, l := range second.Launches() {
			ExpectExists(ctx, env.Client, &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: l.Name}})
		}
		// The drift drain it waited on goes on.
		Expect(moveFor(first.Sources()[0].NodeClaim)).To(BeIdenticalTo(first))
	})
	It("holds the second move while the first, under a PDB that allows 1, has a pod left to evict", Label("P4.4"), func() {
		pdbFor("paced")
		podOn(nodes[0], "paced")
		podOn(nodes[1], "paced")
		moves := start(nodes[0], nodes[1])
		first, second := moves[0], moves[1]
		// The first drain started; its pod isn't evicted yet.
		ExpectStepReconciled(first.Sources()[0].NodeClaim)
		Expect(drainStarted(first.Sources()[0].NodeClaim)).To(BeTrue())
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)
	})
	It("drains two moves of 1 pod each at once under a PDB that allows 3, and holds a third move of 2 pods", Label("P4.4"), func() {
		pdb := pdbAllowing("wide", 3)
		podOn(nodes[0], "wide")
		podOn(nodes[1], "wide")
		podsOn(nodes[2], "wide", 2)
		moves := start(nodes[0], nodes[1], nodes[2])
		a, b, c := moves[0], moves[1], moves[2]

		// a's and b's drains start; neither pod is evicted yet: with c's 2, 4 pods against the 3 the PDB allows.
		for _, m := range []*planner.Move{a, b} {
			ExpectStepReconciled(m.Sources()[0].NodeClaim)
			Expect(drainStarted(m.Sources()[0].NodeClaim)).To(BeTrue())
		}
		ExpectStepReconciled(c.Sources()[0].NodeClaim)
		waiting(c)
		// a's pod is evicted: the PDB allows 2, and b's pod left with c's 2 is 3.
		ExpectEvictionsCompleted(a)
		allow(pdb, 2)
		ExpectStepReconciled(c.Sources()[0].NodeClaim)
		waiting(c)
		// b's pod is evicted too: nothing is left to evict under the PDB, and it allows 1.
		ExpectEvictionsCompleted(b)
		allow(pdb, 1)
		ExpectStepReconciled(c.Sources()[0].NodeClaim)
		Expect(drainStarted(c.Sources()[0].NodeClaim)).To(BeTrue())
	})
	It("drains the next move as soon as the PDB allows a disruption again, after a move that evicted 3 pods (pdbpacelim)", Label("P4.4"), func() {
		pdb := pdbFor("paced")
		podsOn(nodes[0], "paced", 3)
		podOn(nodes[1], "paced")
		moves := start(nodes[0], nodes[1])
		first, second := moves[0], moves[1]
		// The first move drains alone; the PDB lets its 3 pods go.
		allow(pdb, 3)
		drained(first)
		ExpectStepReconciled(first.Sources()[0].NodeClaim)
		Expect(moveFor(first.Sources()[0].NodeClaim)).To(BeNil(), "the first drain ended")
		// Its last evicted pod's replacement isn't Ready.
		allow(pdb, 0)
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		waiting(second)
		// It is Ready, 10 s later: the PDB allows one disruption, and the second move drains, without the 2-minute hold.
		env.Clock.Step(10 * time.Second)
		allow(pdb, 1)
		ExpectStepReconciled(second.Sources()[0].NodeClaim)
		Expect(drainStarted(second.Sources()[0].NodeClaim)).To(BeTrue())
	})
	Context("drift moves whose drains have a deadline (a terminationGracePeriod)", func() {
		BeforeEach(func() { tgp = &metav1.Duration{Duration: 5 * time.Minute} })
		It("drains drift moves with a deadline side by side under a PDB that allows no disruption (driftblock)", Label("P4.4"), func() {
			pdbAllowing("blocked", 0)
			podOn(nodes[0], "blocked")
			podOn(nodes[1], "blocked")
			moves := start(nodes[0], nodes[1])
			// The pods are never evicted; each drain deletes them at its deadline. Waiting can't help.
			for _, m := range moves {
				ExpectStepReconciled(m.Sources()[0].NodeClaim)
				Expect(drainStarted(m.Sources()[0].NodeClaim)).To(BeTrue())
			}
		})
		It("keeps a move's launch in flight for its blocked pod: provisioning launches for another pending pod (driftblock)", func() {
			pdbAllowing("blocked", 0)
			blocked := podOn(nodes[0], "blocked")
			// The other nodes have no room for a 1.5-cpu pod.
			podOn(nodes[1], "")
			podOn(nodes[2], "")
			m := replace(nodes[0])
			Expect(disruptionController.Executor().Execute(ctx, []*planner.Move{m}).Started).To(HaveLen(1))
			// The replacement launched and hasn't registered: provisioning sees it in flight.
			Expect(m.Launches()).To(HaveLen(1))
			nc := &v1.NodeClaim{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: m.Launches()[0].Name}, nc)).To(Succeed())
			nc, err := ExpectNodeClaimDeployedNoNode(ctx, env.Client, cloudProvider, nc)
			Expect(err).ToNot(HaveOccurred())
			cluster.UpdateNodeClaim(nc)
			// The PDB keeps the source's pod from being evicted now, but the move's drain deletes it at its deadline,
			// and the move planned its launch for it. Another pod of the Deployment is pending.
			other := pendingPod("blocked")
			results, err := prov.Simulate(ctx)
			Expect(err).ToNot(HaveOccurred())
			// The simulation may place either pod on the launch in flight; the other gets a new NodeClaim. Before, the
			// pending pod took the launch's room and provisioning launched nothing.
			Expect(results.NewNodeClaims).To(HaveLen(1), "provisioning launches for the pending pod")
			Expect(results.NewNodeClaims[0].Pods).To(ConsistOf(Or(HaveField("UID", other.UID), HaveField("UID", blocked.UID))))
		})
		It("drains moves with a deadline side by side under a PDB that allows 1 but none now", Label("P4.4"), func() {
			pdb := pdbFor("paced")
			podOn(nodes[0], "paced")
			podOn(nodes[1], "paced")
			moves := start(nodes[0], nodes[1])
			allow(pdb, 0)
			for _, m := range moves {
				ExpectStepReconciled(m.Sources()[0].NodeClaim)
				Expect(drainStarted(m.Sources()[0].NodeClaim)).To(BeTrue())
			}
		})
	})
	// Pods that aren't a move's can take the room on its replacement once it is a node: kube-scheduler binds pods there
	// as soon as it is ready. The check before step 2 then finds no room for the move's pods. As mainline, the move
	// drains anyway when that is the only reason, and provisioning launches for its pods left over.
	Context("pods that aren't a move's on its replacement", func() {
		// outsidePodOn binds a pod of another Deployment, created after the move launched, to node.
		outsidePodOn := func(node *corev1.Node) *corev1.Pod {
			GinkgoHelper()
			p := rsPod(test.PodOptions{
				ObjectMeta:           metav1.ObjectMeta{Labels: map[string]string{"app": "scale-up"}},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1500m")}},
			})
			ExpectManualBinding(ctx, env.Client, p, node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
			ExpectPodsStateUpdated(p)
			return p
		}
		// replacementOf is the node the move's one launch became.
		replacementOf := func(m *planner.Move) *corev1.Node {
			GinkgoHelper()
			Expect(m.Launches()).To(HaveLen(1))
			n := cluster.NodeByNodeClaim(m.Launches()[0].Name)
			Expect(n).ToNot(BeNil())
			return n.Node
		}
		It("drains when only those pods took the room, and provisioning launches for the pod left over (slowterm)", func() {
			moved := podOn(nodes[0], "")
			podOn(nodes[1], "")
			podOn(nodes[2], "")
			m := start(nodes[0])[0]
			outsidePodOn(replacementOf(m))
			ExpectStepReconciled(m.Sources()[0].NodeClaim)
			Expect(drainStarted(m.Sources()[0].NodeClaim)).To(BeTrue(), "the move drains, as mainline would")
			Expect(moveFor(m.Sources()[0].NodeClaim)).To(BeIdenticalTo(m))
			Expect(evictionQueue.Has(moved)).To(BeTrue())

			ExpectEvictionsCompleted(m)
			ExpectStepsReconciled(m.Sources()[0].NodeClaim)
			Expect(ExpectExists(ctx, env.Client, m.Sources()[0].NodeClaim).DeletionTimestamp.IsZero()).To(BeFalse(), "the move removed its source")
			// The evicted pod's Deployment recreates it, and provisioning launches a node for it.
			again := pendingPod("")
			results, err := prov.Simulate(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(results.NewNodeClaims).To(HaveLen(1))
			Expect(results.NewNodeClaims[0].Pods).To(ConsistOf(HaveField("UID", again.UID)))
		})
		It("still stops when a pod of the move's would fit nowhere even without those pods", Label("P3.10"), func() {
			podOn(nodes[0], "")
			podOn(nodes[1], "")
			podOn(nodes[2], "")
			m := start(nodes[0])[0]
			outsidePodOn(replacementOf(m))
			// A pod bound to the source before kube-scheduler saw the taint, that no node can take.
			bindPodTo(nodes[0], map[string]string{deviceLabel: "nowhere"})
			ExpectStepReconciled(m.Sources()[0].NodeClaim)
			Expect(moveFor(m.Sources()[0].NodeClaim)).To(BeNil(), "the move stopped")
			Expect(drainStarted(m.Sources()[0].NodeClaim)).To(BeFalse())
			expectReopened(m.Sources()[0].NodeClaim, nodes[0])
		})
		It("still stops when no pods but the move's are on its replacement", Label("P3.10"), func() {
			podOn(nodes[0], "")
			podOn(nodes[1], "")
			podOn(nodes[2], "")
			m := start(nodes[0])[0]
			// A second pod bound to the source before kube-scheduler saw the taint: the replacement holds one.
			podOn(nodes[0], "")
			ExpectStepReconciled(m.Sources()[0].NodeClaim)
			Expect(moveFor(m.Sources()[0].NodeClaim)).To(BeNil(), "the move stopped")
			expectReopened(m.Sources()[0].NodeClaim, nodes[0])
		})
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
	// An eviction updates the PDB's status, so start from the stored PDB.
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(pdb), pdb)).To(Succeed())
	pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, DisruptionsAllowed: n, CurrentHealthy: 2, DesiredHealthy: 1, ExpectedPods: 2}
	Expect(env.Client.Status().Update(ctx, pdb)).To(Succeed())
}

// pendingPod is a pending 1.5-cpu pod a ReplicaSet owns, labeled app (no label for "").
func pendingPod(app string) *corev1.Pod {
	GinkgoHelper()
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	p := test.UnschedulablePod(test.PodOptions{
		ObjectMeta: metav1.ObjectMeta{
			Labels: lo.Ternary(app == "", nil, map[string]string{"app": app}),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
			}},
		},
		ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1500m")}},
	})
	ExpectApplied(ctx, env.Client, p)
	return p
}

// gracefulReplace is replaceFromTemplate as a graceful method: its moves are held to what consolidation's are.
type gracefulReplace struct{ *replaceFromTemplate }

func (g *gracefulReplace) Facts() planner.Facts {
	f := g.Drift.Facts()
	f.Class, f.Metric = planner.Graceful, "single"
	return f
}
