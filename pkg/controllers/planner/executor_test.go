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

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// checkFunc is a predicate of one check, before every step, that runs a function.
func checkFunc(f func(context.Context, disruption.Step) error) []disruption.Check {
	return []disruption.Check{{Name: "test", Steps: []disruption.Step{disruption.StepLaunch, disruption.StepUnbind, disruption.StepRemove},
		Run: func(ctx context.Context, _ *disruption.Reader, _ *disruption.Move, step disruption.Step) error {
			return f(ctx, step)
		}}}
}

// testGenerator is the generator of moves a spec builds by hand: they have no reason, class or labels, and the cost
// bit.
type testGenerator struct{}

func (testGenerator) Reason() v1.DisruptionReason       { return "" }
func (testGenerator) Class() string                     { return "" }
func (testGenerator) BudgetReason() v1.DisruptionReason { return "" }
func (testGenerator) ConsolidationType() string         { return "" }
func (testGenerator) Priority() disruption.Priority     { return disruption.PriorityCost }
func (testGenerator) Delay() time.Duration              { return 0 }

func pass(context.Context, disruption.Step) error { return nil }

func stop(_ context.Context, step disruption.Step) error {
	return &disruption.PredicateError{Check: "test", Step: step, Err: errors.New("stopped")}
}

// driftGenerator ranks a spec's move with the drift bit.
type driftGenerator struct{ testGenerator }

func (driftGenerator) Priority() disruption.Priority { return disruption.PriorityDrift }

// driftRanked is a generator's moves with the drift bit instead of its own.
type driftRanked struct{ disruption.Generator }

func (driftRanked) Priority() disruption.Priority { return disruption.PriorityDrift }

// fakeMove is a provisioning move with nothing to create. It binds a pod of its own to each of nodes, and places the
// pending pods pending on a new node, so its footprint holds those nodes and pods. check is its predicate. Execute
// doesn't score a move that deletes nothing, so a spec orders fake moves by setting Score.
func fakeMove(name string, nodes []string, check func(context.Context, disruption.Step) error, pending ...types.UID) *disruption.Move {
	pod := func(uid types.UID) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: string(uid), UID: uid}}
	}
	dm := &disruption.Move{ID: uuid.New(), Generator: testGenerator{}, Predicate: checkFunc(check)}
	for _, n := range nodes {
		dm.Actions = append(dm.Actions, disruption.Action{Kind: disruption.BindPod, Node: n, Pod: pod(types.UID(name + "/" + n))})
	}
	for _, uid := range pending {
		dm.Actions = append(dm.Actions, disruption.Action{Kind: disruption.BindPod, Node: disruption.NewNodeName(0), Pod: pod(uid), Pending: true})
	}
	return dm
}

var _ = Describe("Executor", func() {
	It("starts moves whose predicates pass, stops those whose predicates fail, and defers a move that conflicts with a started move", func() {
		ok, stopped, conflicting := fakeMove("ok", []string{"n1"}, pass), fakeMove("stopped", []string{"n2"}, stop), fakeMove("conflicting", []string{"n1"}, pass)
		// ok scores higher than conflicting, so stage 4 tries it first and conflicting, which shares n1, waits.
		ok.Score, conflicting.Score = 2, 1
		out := pl.Execute(ctx, []*disruption.Move{conflicting, stopped, ok})
		Expect(out.Started).To(ConsistOf(ok))
		Expect(lo.Keys(out.Stopped)).To(ConsistOf(stopped))
		Expect(disruption.PredicateCheck(out.Stopped[stopped])).To(Equal("test"))
		Expect(out.Deferred).To(ConsistOf(conflicting))
		Expect(out.Failed).To(BeEmpty())
	})
	It("starts a conflicting move when the move ahead of it was stopped by its predicate", func() {
		first, fallback := fakeMove("first", []string{"n1"}, stop), fakeMove("fallback", []string{"n1"}, pass)
		first.Score = 1
		out := pl.Execute(ctx, []*disruption.Move{fallback, first})
		Expect(lo.Keys(out.Stopped)).To(ConsistOf(first))
		Expect(out.Started).To(ConsistOf(fallback))
		Expect(out.Deferred).To(BeEmpty())
	})
	It("starts a lower-ranked move that overlaps only a higher-ranked move its predicate stopped", Label("P4.2"), func() {
		// A 2-node merge and a single-node delete share a node. The merge ranks higher and is tried first and stopped, so
		// the single-node delete stays eligible and starts in the same pass.
		merge, single := fakeMove("merge", []string{"n1", "n2"}, stop), fakeMove("single", []string{"n1"}, pass)
		merge.Score, single.Score = 2, 1
		out := pl.Execute(ctx, []*disruption.Move{single, merge})
		Expect(lo.Keys(out.Stopped)).To(ConsistOf(merge))
		Expect(out.Started).To(ConsistOf(single))
		Expect(out.Deferred).To(BeEmpty())
	})
	It("defers only moves that conflict with a started move, not moves that conflict with a deferred one", Label("P4.2"), func() {
		// a starts; b shares n1 with a and is deferred; c shares n2 only with b, which didn't start, so c starts.
		a, b, c := fakeMove("a", []string{"n1"}, pass), fakeMove("b", []string{"n1", "n2"}, pass), fakeMove("c", []string{"n2"}, pass)
		a.Score, b.Score, c.Score = 3, 2, 1
		out := pl.Execute(ctx, []*disruption.Move{c, b, a})
		Expect(out.Started).To(Equal([]*disruption.Move{a, c}))
		Expect(out.Deferred).To(ConsistOf(b))
	})
	It("defers a move that conflicts with a move of an earlier plan of the same pass", Label("P4.2"), func() {
		drift := fakeMove("drift", []string{"n1"}, pass)
		earlier := pl.Execute(ctx, []*disruption.Move{drift})
		Expect(earlier.Started).To(HaveLen(1))
		conflicting, independent := fakeMove("conflicting", []string{"n1"}, pass), fakeMove("independent", []string{"n2"}, pass)
		out := pl.Execute(ctx, []*disruption.Move{conflicting, independent}, drift.Footprint())
		Expect(out.Started).To(ConsistOf(independent))
		Expect(out.Deferred).To(ConsistOf(conflicting))
	})
	It("starts at most one of several moves that place the same pending pod", func() {
		// Two moves remove different nodes but place the same pending pod P; a third move places P too.
		moveA, moveB := fakeMove("move-a", []string{"a"}, pass, "p"), fakeMove("move-b", []string{"b"}, pass, "p")
		other := fakeMove("other", nil, pass, "p")
		moveA.Score, moveB.Score = 2, 1
		out := pl.Execute(ctx, []*disruption.Move{other, moveB, moveA})
		Expect(out.Started).To(Equal([]*disruption.Move{moveA}))
		Expect(out.Deferred).To(ConsistOf(moveB, other))
	})
	It("doesn't run overlapping moves from different plans at the same time", Label("P4.4"), func() {
		// Two copies execute plans touching the same node concurrently. The executor serializes them.
		var running, maxRunning atomic.Int32
		slow := func(context.Context, disruption.Step) error {
			n := running.Add(1)
			defer running.Add(-1)
			for {
				m := maxRunning.Load()
				if n <= m || maxRunning.CompareAndSwap(m, n) {
					break
				}
			}
			for range 1000 {
				_ = running.Load()
			}
			return nil
		}
		ExpectParallelized(
			func() {
				pl.Execute(ctx, []*disruption.Move{fakeMove("a", []string{"shared"}, slow)})
			},
			func() {
				pl.Execute(ctx, []*disruption.Move{fakeMove("b", []string{"shared"}, slow)})
			},
		)
		Expect(maxRunning.Load()).To(BeEquivalentTo(1))
	})
})

var _ = Describe("Predicate", func() {
	It("checks the limits of every NodePool in the move's footprint", Label("P3.6"), func() {
		it := fake.InstanceTypesAssorted()[0]
		limited := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Limits: v1.Limits{corev1.ResourceCPU: resource.MustParse("1")}}})
		roomy := test.NodePool()
		nc, n := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: limited.Name, corev1.LabelInstanceTypeStable: it.Name}},
			Status:     v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}, Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
		})
		ExpectApplied(ctx, env.Client, limited, roomy, nc, n)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{n}, []*v1.NodeClaim{nc})

		over := planner.LaunchOnlyMove(pl, limited.Name)
		Expect(over.Footprint().Limits.Has(limited.Name)).To(BeTrue())
		err := over.Check(ctx, nil, disruption.StepLaunch)
		Expect(disruption.PredicateCheck(err)).To(Equal(disruption.CheckLimits), "%v", err)
		Expect(planner.LaunchOnlyMove(pl, roomy.Name).Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
	})
})

var _ = Describe("Footprint", func() {
	launchIn := func(pool string, checks ...disruption.Check) *disruption.Move {
		return disruption.NewProvisioningMove(testGenerator{}, append(checks, disruption.NotRechecked("test")),
			[]*disruption.Replacement{{NodeClaim: &pscheduling.NodeClaim{NodeClaimTemplate: pscheduling.NodeClaimTemplate{NodePoolName: pool}}}}, pscheduling.Results{})
	}
	It("holds a NodePool's limits only for a move that rechecks them", func() {
		Expect(launchIn("a").Footprint().Limits.Len()).To(BeZero())
		Expect(planner.LaunchOnlyMove(pl, "a").Footprint().Limits.Has("a")).To(BeTrue())
	})
	It("doesn't make a provisioning move wait for a move that adds nodes in the same NodePool", Label("P1.6", "P4.4", "P6.2"), func() {
		Expect(launchIn("a").Footprint().Overlaps(planner.LaunchOnlyMove(pl, "a").Footprint())).To(BeFalse())
	})
	It("makes two moves that recheck the same NodePool's limits wait for each other", Label("P3.6", "P4.4"), func() {
		Expect(planner.LaunchOnlyMove(pl, "a").Footprint().Overlaps(planner.LaunchOnlyMove(pl, "a").Footprint())).To(BeTrue())
		Expect(planner.LaunchOnlyMove(pl, "a").Footprint().Overlaps(planner.LaunchOnlyMove(pl, "b").Footprint())).To(BeFalse())
	})
	It("rejects a move built with no checks", func() {
		Expect(func() { disruption.NewProvisioningMove(testGenerator{}, nil, nil, pscheduling.Results{}) }).To(Panic())
	})
})

var _ = Describe("Parallel emptiness", func() {
	var nodePool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	var emptiness *disruption.Emptiness

	BeforeEach(func() {
		it := fake.InstanceTypesAssorted()[0]
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes = test.NodeClaimsAndNodes(3, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: it.Name,
				v1.CapacityTypeLabelKey:        it.Offerings[0].Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       it.Offerings[0].Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: it.Allocatable(), Capacity: it.Capacity},
		})
		ExpectApplied(ctx, env.Client, nodePool)
		for i := range nodeClaims {
			nodeClaims[i].StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		emptiness = disruption.NewEmptiness(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue), disruption.WithDelay(0))
	})

	// emptinessMoves generates emptiness's moves, one per empty node, and adds a check before step 2 that waits until
	// together of them are in step 2 at the same time, or gives up after a few seconds. It returns whether they met.
	emptinessMoves := func(together int) ([]*disruption.Move, *atomic.Bool) {
		GinkgoHelper()
		candidates, err := disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost).Reader().Candidates(ctx, emptiness.Class(), emptiness.ShouldDisrupt)
		Expect(err).ToNot(HaveOccurred())
		moves, err := emptiness.Generate(ctx, map[string]int{nodePool.Name: len(candidates)}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		var arrived atomic.Int32
		met := &atomic.Bool{}
		for _, m := range moves {
			m.Predicate = append(m.Predicate, disruption.Check{Name: "together", Steps: []disruption.Step{disruption.StepLaunch},
				Run: func(context.Context, *disruption.Reader, *disruption.Move, disruption.Step) error {
					arrived.Add(1)
					for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
						if arrived.Load() >= int32(together) {
							met.Store(true)
							return nil
						}
					}
					return nil
				}})
		}
		return moves, met
	}

	It("runs every empty node's move at the same time when the budget allows them all", Label("P4.4"), func() {
		moves, met := emptinessMoves(3)
		Expect(moves).To(HaveLen(3))
		out := pl.Execute(ctx, moves)
		Expect(out.Started).To(HaveLen(3))
		Expect(met.Load()).To(BeTrue(), "the three moves were in step 2 together")
		for _, n := range nodes {
			Expect(ExpectStateNodeExists(cluster, n).MarkedForDeletion()).To(BeTrue())
		}
	})

	It("gives the last of the budget to the higher-ranked move, even when it is admitted later", Label("P3.4", "P3.5", "P4.3", "P6.10"), func() {
		moves, _ := emptinessMoves(0)
		moves = moves[:2]
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
		ExpectApplied(ctx, env.Client, nodePool)
		ordered := disruption.ExecutionOrder(moves)
		higher, lower := ordered[0], ordered[1]
		// A drift-ranked move on the higher-ranked move's node holds it back for a while, then its predicate stops it.
		slow := fakeMove("slow", []string{disruption.NodeKey(higher.Sources()[0].StateNode)}, func(context.Context, disruption.Step) error {
			time.Sleep(500 * time.Millisecond)
			return &disruption.PredicateError{Check: "test", Step: disruption.StepLaunch, Err: errors.New("stopped")}
		})
		slow.Generator = driftGenerator{}
		out := pl.Execute(ctx, []*disruption.Move{lower, higher, slow})
		Expect(out.Started).To(ConsistOf(higher))
		Expect(disruption.PredicateCheck(out.Stopped[lower])).To(Equal(disruption.CheckBudget))
	})

	It("gives budget to a higher-priority move of a later plan before a lower-priority move of an earlier plan", Label("P4.3"), func() {
		moves, _ := emptinessMoves(0)
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
		ExpectApplied(ctx, env.Client, nodePool)
		ordered := disruption.ExecutionOrder(moves[:2])
		cost, drift := ordered[0], ordered[1]
		drift.Generator = driftRanked{drift.Generator}
		// A move on the cost move's node holds it back, awaiting admission, while the drift move's plan is ranked.
		holding := make(chan struct{})
		slow := fakeMove("slow", []string{disruption.NodeKey(cost.Sources()[0].StateNode)}, func(context.Context, disruption.Step) error {
			close(holding)
			time.Sleep(500 * time.Millisecond)
			return &disruption.PredicateError{Check: "test", Step: disruption.StepLaunch, Err: errors.New("stopped")}
		})
		slow.Generator = driftGenerator{}
		var earlier disruption.Outcome
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			earlier = pl.Execute(ctx, []*disruption.Move{cost, slow})
		}()
		Eventually(holding).Should(BeClosed())
		later := pl.Execute(ctx, []*disruption.Move{drift})
		Eventually(done).Should(BeClosed())
		Expect(later.Started).To(ConsistOf(drift))
		Expect(disruption.PredicateCheck(earlier.Stopped[cost])).To(Equal(disruption.CheckBudget))
	})

	It("runs as many at once as the budget has left, and the budget check stops the rest", Label("P3.4", "P6.10"), func() {
		moves, met := emptinessMoves(2)
		Expect(moves).To(HaveLen(3))
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "2"}}
		ExpectApplied(ctx, env.Client, nodePool)
		out := pl.Execute(ctx, moves)
		Expect(out.Started).To(HaveLen(2))
		Expect(met.Load()).To(BeTrue(), "two moves were in step 2 together")
		Expect(out.Stopped).To(HaveLen(1))
		for _, err := range out.Stopped {
			Expect(disruption.PredicateCheck(err)).To(Equal(disruption.CheckBudget))
		}
	})
})

// pausingClient is the API server client of an executor whose budget read, for moves executed with pauseKey in their
// context, pauses once, after it has read the NodePools' node counts (Executor.admit), until resume is closed or a second
// passes.
type pausingClient struct {
	client.Client
	armed, once *atomic.Bool
}

type pauseKey struct{}

func (c pausingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*v1.NodePoolList); ok && ctx.Value(pauseKey{}) != nil && c.once.CompareAndSwap(false, true) {
		c.armed.Store(true)
	}
	return c.Client.List(ctx, list, opts...)
}

// pausingClock pauses the first Now after armed is set, which in a budget read is after the node counts are read.
type pausingClock struct {
	clock.Clock
	armed          *atomic.Bool
	paused, resume chan struct{}
}

func (c pausingClock) Now() time.Time {
	if c.armed.CompareAndSwap(true, false) {
		close(c.paused)
		select {
		case <-c.resume:
		case <-time.After(time.Second):
		}
	}
	return c.Clock.Now()
}

var _ = Describe("Budget admission", func() {
	It("doesn't admit a move past the budget when an executing move marks its node and releases while the move reads budgets", Label("P3.4"), func() {
		it := fake.InstanceTypesAssorted()[0]
		// The budget's schedule makes reading it read the clock, after the node counts.
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "2", Schedule: lo.ToPtr("* * * * *"), Duration: &metav1.Duration{Duration: time.Hour}}},
		}}})
		nodeClaims, nodes := test.NodeClaimsAndNodes(3, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: it.Name,
				v1.CapacityTypeLabelKey:        it.Offerings[0].Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       it.Offerings[0].Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: it.Allocatable(), Capacity: it.Capacity},
		})
		ExpectApplied(ctx, env.Client, nodePool)
		for i := range nodeClaims {
			nodeClaims[i].StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		emptiness := disruption.NewEmptiness(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue), disruption.WithDelay(0))
		candidates, err := disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost).Reader().Candidates(ctx, emptiness.Class(), emptiness.ShouldDisrupt)
		Expect(err).ToNot(HaveOccurred())
		moves, err := emptiness.Generate(ctx, map[string]int{nodePool.Name: 3}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(3))
		a, b, m := moves[0], moves[1], moves[2]

		armed := &atomic.Bool{}
		clk := pausingClock{Clock: env.Clock, armed: armed, paused: make(chan struct{}), resume: make(chan struct{})}
		executor := disruption.NewExecutor(disruption.NewChecks(clk, cluster, pausingClient{Client: env.Client, armed: armed, once: &atomic.Bool{}}, prov, cloudProvider, recorder, queue, clusterCost))
		gate := func(step disruption.Step, parked chan struct{}, until func() bool) disruption.Check {
			return disruption.Check{Name: "gate", Steps: []disruption.Step{step}, Run: func(context.Context, *disruption.Reader, *disruption.Move, disruption.Step) error {
				close(parked)
				for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && !until(); time.Sleep(10 * time.Millisecond) {
				}
				return nil
			}}
		}
		mMarked := func() bool { return ExpectStateNodeExists(cluster, m.Sources()[0].StateNode.Node).MarkedForDeletion() }
		// a, executing, waits before step 1 until m has read the node counts; then it marks its node and releases.
		aParked, bParked := make(chan struct{}), make(chan struct{})
		a.Predicate = append(a.Predicate, gate(disruption.StepLaunch, aParked, func() bool {
			select {
			case <-clk.paused:
				return true
			default:
				return false
			}
		}))
		// b, executing, has passed its budget check before step 2 and waits there until m has marked its node.
		b.Predicate = append(b.Predicate, gate(disruption.StepLaunch, bParked, mMarked))

		var outA, outB, outM disruption.Outcome
		aDone, bDone := make(chan struct{}), make(chan struct{})
		go func() { defer GinkgoRecover(); defer close(aDone); outA = executor.Execute(ctx, []*disruption.Move{a}) }()
		go func() { defer GinkgoRecover(); defer close(bDone); outB = executor.Execute(ctx, []*disruption.Move{b}) }()
		Eventually(aParked).Should(BeClosed())
		Eventually(bParked).Should(BeClosed())
		go func() { <-aDone; close(clk.resume) }()
		outM = executor.Execute(context.WithValue(ctx, pauseKey{}, true), []*disruption.Move{m})
		Eventually(aDone).Should(BeClosed())
		Eventually(bDone).Should(BeClosed())

		Expect(outA.Started).To(HaveLen(1))
		Expect(outB.Started).To(HaveLen(1))
		Expect(outM.Started).To(BeEmpty(), "a budget of 2 admitted a third move")
		Expect(disruption.PredicateCheck(outM.Stopped[m])).To(Equal(disruption.CheckBudget))
	})
})
