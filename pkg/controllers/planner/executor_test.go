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
	"slices"
	"sync"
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
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// checkFunc is a check, before every step, that runs a function.
func checkFunc(f func(context.Context) error) []planner.Check {
	return []planner.Check{{Name: "test", Steps: []planner.Step{planner.Step1, planner.Step2, planner.Step3},
		Run: func(ctx context.Context, _ *planner.Reader, _ *planner.Move) error { return f(ctx) }}}
}

func pass(context.Context) error { return nil }

func stop(context.Context) error { return planner.Fail("stopped") }

// fakeMove is a provisioning move with nothing to create. It binds a pod of its own to each of nodes, and places the
// pending pods pending on a new node, so its footprint holds those nodes and pods. check is its method's check. Its
// savings are 0, so a spec orders fake moves by setting Score.
func fakeMove(name string, nodes []string, check func(context.Context) error, pending ...types.UID) *planner.Move {
	pod := func(uid types.UID) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: string(uid), UID: uid}}
	}
	m := &planner.Move{ID: uuid.New(), Facts: planner.Facts{Priority: planner.PriorityCost, Checks: checkFunc(check)}}
	for _, n := range nodes {
		m.Actions = append(m.Actions, planner.Action{Kind: planner.BindPod, Node: n, Pod: pod(types.UID(name + "/" + n))})
	}
	for _, uid := range pending {
		m.Actions = append(m.Actions, planner.Action{Kind: planner.BindPod, Node: planner.NewNodeName(0), Pod: pod(uid), Pending: true})
	}
	return m
}

// driftFakeMove is a fake move ranked with the drift bit.
func driftFakeMove(name string, nodes []string, check func(context.Context) error) *planner.Move {
	m := fakeMove(name, nodes, check)
	m.Facts.Priority = planner.PriorityDrift
	return m
}

func newExecutor() *planner.Executor {
	return planner.NewExecutor(clients(), planner.NewSteps(clients(), recorder))
}

var _ = Describe("Executor", func() {
	var exec *planner.Executor
	BeforeEach(func() { exec = newExecutor() })

	It("starts moves whose checks pass, stops those whose checks fail, and defers a move that conflicts with a started move", func() {
		ok, stopped, conflicting := fakeMove("ok", []string{"n1"}, pass), fakeMove("stopped", []string{"n2"}, stop), fakeMove("conflicting", []string{"n1"}, pass)
		// ok scores higher than conflicting, so the executor tries it first and conflicting, which shares n1, waits.
		ok.Score, conflicting.Score = 2, 1
		out := exec.Execute(ctx, []*planner.Move{conflicting, stopped, ok})
		Expect(out.Started).To(ConsistOf(ok))
		Expect(lo.Keys(out.Stopped)).To(ConsistOf(stopped))
		Expect(planner.StoppedBy(out.Stopped[stopped])).To(Equal("test"))
		Expect(out.Deferred).To(ConsistOf(conflicting))
		Expect(out.Failed).To(BeEmpty())
	})
	It("starts a conflicting move when the move ahead of it was stopped by its check", func() {
		first, fallback := fakeMove("first", []string{"n1"}, stop), fakeMove("fallback", []string{"n1"}, pass)
		first.Score = 1
		out := exec.Execute(ctx, []*planner.Move{fallback, first})
		Expect(lo.Keys(out.Stopped)).To(ConsistOf(first))
		Expect(out.Started).To(ConsistOf(fallback))
		Expect(out.Deferred).To(BeEmpty())
	})
	It("starts a lower-ranked move that overlaps only a higher-ranked move its check stopped", Label("P4.2"), func() {
		// A 2-node merge and a single-node delete share a node. The merge ranks higher and is tried first and stopped, so
		// the single-node delete stays eligible and starts in the same pass.
		merge, single := fakeMove("merge", []string{"n1", "n2"}, stop), fakeMove("single", []string{"n1"}, pass)
		merge.Score, single.Score = 2, 1
		out := exec.Execute(ctx, []*planner.Move{single, merge})
		Expect(lo.Keys(out.Stopped)).To(ConsistOf(merge))
		Expect(out.Started).To(ConsistOf(single))
		Expect(out.Deferred).To(BeEmpty())
	})
	It("defers only moves that conflict with a started move, not moves that conflict with a deferred one", Label("P4.2"), func() {
		// a starts; b shares n1 with a and is deferred; c shares n2 only with b, which didn't start, so c starts.
		a, b, c := fakeMove("a", []string{"n1"}, pass), fakeMove("b", []string{"n1", "n2"}, pass), fakeMove("c", []string{"n2"}, pass)
		a.Score, b.Score, c.Score = 3, 2, 1
		out := exec.Execute(ctx, []*planner.Move{c, b, a})
		Expect(out.Started).To(Equal([]*planner.Move{a, c}))
		Expect(out.Deferred).To(ConsistOf(b))
	})
	It("defers a move that conflicts with a move of an earlier plan of the same pass", Label("P4.2"), func() {
		drift := fakeMove("drift", []string{"n1"}, pass)
		earlier := exec.Execute(ctx, []*planner.Move{drift})
		Expect(earlier.Started).To(HaveLen(1))
		conflicting, independent := fakeMove("conflicting", []string{"n1"}, pass), fakeMove("independent", []string{"n2"}, pass)
		out := exec.Execute(ctx, []*planner.Move{conflicting, independent}, drift.Footprint())
		Expect(out.Started).To(ConsistOf(independent))
		Expect(out.Deferred).To(ConsistOf(conflicting))
	})
	It("starts at most one of several moves that place the same pending pod", func() {
		// Two moves remove different nodes but place the same pending pod P; a third move places P too.
		moveA, moveB := fakeMove("move-a", []string{"a"}, pass, "p"), fakeMove("move-b", []string{"b"}, pass, "p")
		other := fakeMove("other", nil, pass, "p")
		moveA.Score, moveB.Score = 2, 1
		out := exec.Execute(ctx, []*planner.Move{other, moveB, moveA})
		Expect(out.Started).To(Equal([]*planner.Move{moveA}))
		Expect(out.Deferred).To(ConsistOf(moveB, other))
	})
	It("doesn't run overlapping moves from different plans at the same time", Label("P4.4"), func() {
		// Two copies execute plans touching the same node concurrently. The executor serializes them.
		var running, maxRunning atomic.Int32
		slow := func(context.Context) error {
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
				exec.Execute(ctx, []*planner.Move{fakeMove("a", []string{"shared"}, slow)})
			},
			func() {
				exec.Execute(ctx, []*planner.Move{fakeMove("b", []string{"shared"}, slow)})
			},
		)
		Expect(maxRunning.Load()).To(BeEquivalentTo(1))
	})
})

// rechecking is a move that closes a source of its own and adds a node in pool, so that its limits check rechecks
// pool's limits.
func rechecking(src, pool string) *planner.Move {
	return &planner.Move{ID: uuid.New(), Actions: []planner.Action{
		{Kind: planner.CloseNode, Source: source(src)},
		{Kind: planner.AddNode, Launch: launch(pool)},
	}}
}

// provisioningIn is a provisioning move: it adds a node in pool, and has no source.
func provisioningIn(pool string) *planner.Move {
	return &planner.Move{ID: uuid.New(), Actions: []planner.Action{{Kind: planner.AddNode, Launch: launch(pool)}}}
}

var _ = Describe("Checks", func() {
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

		limits := func(m *planner.Move) planner.Check {
			GinkgoHelper()
			c, ok := lo.Find(m.Checks(), func(c planner.Check) bool { return c.Name == planner.CheckLimits })
			Expect(ok).To(BeTrue(), "the move has a limits check")
			return c
		}
		over := rechecking("src", limited.Name)
		Expect(over.Footprint().Limits.Has(limited.Name)).To(BeTrue())
		err := limits(over).Run(ctx, reader(nil), over)
		Expect(planner.IsFailure(err)).To(BeTrue(), "%v", err)
		within := rechecking("src", roomy.Name)
		Expect(limits(within).Run(ctx, reader(nil), within)).To(Succeed())
		// A move that adds nodes in both NodePools fails on the one over its limits.
		both := rechecking("src", roomy.Name)
		both.Actions = append(both.Actions, planner.Action{Kind: planner.AddNode, Launch: launch(limited.Name)})
		Expect(both.Footprint().Limits.HasAll(roomy.Name, limited.Name)).To(BeTrue())
		err = limits(both).Run(ctx, reader(nil), both)
		Expect(planner.IsFailure(err)).To(BeTrue(), "%v", err)
	})
})

var _ = Describe("Footprint", func() {
	It("holds a NodePool's limits only for a move that rechecks them", func() {
		Expect(provisioningIn("a").Footprint().Limits.Len()).To(BeZero())
		Expect(rechecking("src", "a").Footprint().Limits.Has("a")).To(BeTrue())
	})
	It("doesn't make a provisioning move wait for a move that adds nodes in the same NodePool", Label("P1.6", "P4.4", "P6.2"), func() {
		Expect(provisioningIn("a").Footprint().Overlaps(rechecking("src", "a").Footprint())).To(BeFalse())
	})
	It("makes two moves that recheck the same NodePool's limits wait for each other", Label("P3.6", "P4.4"), func() {
		Expect(rechecking("src-1", "a").Footprint().Overlaps(rechecking("src-2", "a").Footprint())).To(BeTrue())
		Expect(rechecking("src-1", "a").Footprint().Overlaps(rechecking("src-2", "b").Footprint())).To(BeFalse())
	})
})

// emptyNodes makes n empty, consolidatable nodes of a NodePool whose budget allows every disruption.
func emptyNodes(n int) (*v1.NodePool, []*v1.NodeClaim, []*corev1.Node) {
	it := fake.InstanceTypesAssorted()[0]
	nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
		ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
		ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
		Budgets:             []v1.Budget{{Nodes: "100%"}},
	}}})
	nodeClaims, nodes := test.NodeClaimsAndNodes(n, v1.NodeClaim{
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
	return nodePool, nodeClaims, nodes
}

// emptinessMoves generates, through a pass of exec's reader, a move deleting each empty candidate, with emptiness's
// facts and no delay.
func emptinessMoves(exec *planner.Executor) []*planner.Move {
	GinkgoHelper()
	m := &testMethod{facts: emptyFacts(), generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
		for _, c := range cs {
			if c.IsEmpty() && p.Allows(ctx, c) {
				p.Add(ctx, planner.Delete(c))
			}
		}
		return nil
	}}
	p, err := planner.NewPass(exec.Reader(), recorder, planner.NewMemory()).Generate(ctx, m, nil)
	Expect(err).ToNot(HaveOccurred())
	return p.Moves()
}

// withCheck adds a check to a move's own.
func withCheck(m *planner.Move, c planner.Check) {
	m.Facts.Checks = slices.Concat(m.Facts.Checks, []planner.Check{c})
}

var _ = Describe("Parallel emptiness", func() {
	var nodePool *v1.NodePool
	var nodes []*corev1.Node
	var exec *planner.Executor

	BeforeEach(func() {
		nodePool, _, nodes = emptyNodes(3)
		exec = newExecutor()
	})

	// togetherMoves generates the empty nodes' moves, and adds a check before step 1 that waits until together of them
	// are there at the same time, or gives up after a few seconds. It returns whether they met.
	togetherMoves := func(together int) ([]*planner.Move, *atomic.Bool) {
		GinkgoHelper()
		moves := emptinessMoves(exec)
		var arrived atomic.Int32
		met := &atomic.Bool{}
		for _, m := range moves {
			withCheck(m, planner.Check{Name: "together", Steps: []planner.Step{planner.Step1},
				Run: func(context.Context, *planner.Reader, *planner.Move) error {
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
		moves, met := togetherMoves(3)
		Expect(moves).To(HaveLen(3))
		out := exec.Execute(ctx, moves)
		Expect(out.Started).To(HaveLen(3))
		Expect(met.Load()).To(BeTrue(), "the three moves were in step 2 together")
		for _, n := range nodes {
			Expect(ExpectStateNodeExists(cluster, n).MarkedForDeletion()).To(BeTrue())
		}
	})

	It("gives the last of the budget to the higher-ranked move, even when it is admitted later", Label("P3.4", "P3.5", "P4.3", "P6.10"), func() {
		moves := emptinessMoves(exec)[:2]
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
		ExpectApplied(ctx, env.Client, nodePool)
		ordered := planner.Rank(moves)
		higher, lower := ordered[0], ordered[1]
		// A drift-ranked move on the higher-ranked move's node holds it back for a while, then its check stops it.
		slow := driftFakeMove("slow", []string{higher.Sources()[0].Key()}, func(context.Context) error {
			time.Sleep(500 * time.Millisecond)
			return planner.Fail("stopped")
		})
		out := exec.Execute(ctx, []*planner.Move{lower, higher, slow})
		Expect(out.Started).To(ConsistOf(higher))
		Expect(planner.StoppedBy(out.Stopped[lower])).To(Equal(planner.CheckBudget))
	})

	It("gives budget to a higher-priority move of a later plan before a lower-priority move of an earlier plan", Label("P4.3"), func() {
		moves := emptinessMoves(exec)
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
		ExpectApplied(ctx, env.Client, nodePool)
		ordered := planner.Rank(moves[:2])
		cost, drift := ordered[0], ordered[1]
		drift.Facts.Priority = planner.PriorityDrift
		// A move on the cost move's node holds it back, awaiting admission, while the drift move's plan is ranked.
		holding := make(chan struct{})
		// Shadow mode (-tags test_instrument) runs a failed check again, so the check closes holding once.
		var closeOnce sync.Once
		slow := driftFakeMove("slow", []string{cost.Sources()[0].Key()}, func(context.Context) error {
			closeOnce.Do(func() { close(holding) })
			time.Sleep(500 * time.Millisecond)
			return planner.Fail("stopped")
		})
		var earlier planner.Result
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			earlier = exec.Execute(ctx, []*planner.Move{cost, slow})
		}()
		Eventually(holding).Should(BeClosed())
		later := exec.Execute(ctx, []*planner.Move{drift})
		Eventually(done).Should(BeClosed())
		Expect(later.Started).To(ConsistOf(drift))
		Expect(planner.StoppedBy(earlier.Stopped[cost])).To(Equal(planner.CheckBudget))
	})

	It("runs as many at once as the budget has left, and the budget check stops the rest", Label("P3.4", "P6.10"), func() {
		moves, met := togetherMoves(2)
		Expect(moves).To(HaveLen(3))
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "2"}}
		ExpectApplied(ctx, env.Client, nodePool)
		out := exec.Execute(ctx, moves)
		Expect(out.Started).To(HaveLen(2))
		Expect(met.Load()).To(BeTrue(), "two moves were in step 2 together")
		Expect(out.Stopped).To(HaveLen(1))
		for _, err := range out.Stopped {
			Expect(planner.StoppedBy(err)).To(Equal(planner.CheckBudget))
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
		nodePool, _, _ := emptyNodes(3)
		moves := emptinessMoves(newExecutor())
		Expect(moves).To(HaveLen(3))
		// The budget's schedule makes reading it read the clock, after the node counts.
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "2", Schedule: lo.ToPtr("* * * * *"), Duration: &metav1.Duration{Duration: time.Hour}}}
		ExpectApplied(ctx, env.Client, nodePool)
		a, b, m := moves[0], moves[1], moves[2]

		armed := &atomic.Bool{}
		clk := pausingClock{Clock: env.Clock, armed: armed, paused: make(chan struct{}), resume: make(chan struct{})}
		c := clients()
		c.KubeClient = pausingClient{Client: env.Client, armed: armed, once: &atomic.Bool{}}
		c.Clock = clk
		executor := planner.NewExecutor(c, planner.NewSteps(clients(), recorder))
		gate := func(parked chan struct{}, until func() bool) planner.Check {
			return planner.Check{Name: "gate", Steps: []planner.Step{planner.Step1}, Run: func(context.Context, *planner.Reader, *planner.Move) error {
				close(parked)
				for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && !until(); time.Sleep(10 * time.Millisecond) {
				}
				return nil
			}}
		}
		mMarked := func() bool { return ExpectStateNodeExists(cluster, m.Sources()[0].Node).MarkedForDeletion() }
		// a, executing, waits before step 1 until m has read the node counts; then it marks its node and releases.
		aParked, bParked := make(chan struct{}), make(chan struct{})
		withCheck(a, gate(aParked, func() bool {
			select {
			case <-clk.paused:
				return true
			default:
				return false
			}
		}))
		// b, executing, has passed its budget check before step 1 and waits there until m has marked its node.
		withCheck(b, gate(bParked, mMarked))

		var outA, outB, outM planner.Result
		aDone, bDone := make(chan struct{}), make(chan struct{})
		go func() { defer GinkgoRecover(); defer close(aDone); outA = executor.Execute(ctx, []*planner.Move{a}) }()
		go func() { defer GinkgoRecover(); defer close(bDone); outB = executor.Execute(ctx, []*planner.Move{b}) }()
		Eventually(aParked).Should(BeClosed())
		Eventually(bParked).Should(BeClosed())
		go func() { <-aDone; close(clk.resume) }()
		outM = executor.Execute(context.WithValue(ctx, pauseKey{}, true), []*planner.Move{m})
		Eventually(aDone).Should(BeClosed())
		Eventually(bDone).Should(BeClosed())

		Expect(clk.paused).To(BeClosed(), "m's budget read paused")
		Expect(outA.Started).To(HaveLen(1))
		Expect(outB.Started).To(HaveLen(1))
		Expect(outM.Started).To(BeEmpty(), "a budget of 2 admitted a third move")
		Expect(planner.StoppedBy(outM.Stopped[m])).To(Equal(planner.CheckBudget))
	})
})
