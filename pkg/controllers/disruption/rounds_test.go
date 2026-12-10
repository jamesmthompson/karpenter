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
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// observedMethod is a method whose Generate calls before first and after last, and records the budgets it was given
// and the moves it returned.
type observedMethod struct {
	disruption.Method
	before func()
	after  func()
	mu     sync.Mutex
	calls  []map[string]int
	moves  []*disruption.Move
}

func (o *observedMethod) Generate(ctx context.Context, budgets disruption.BudgetsLeft, candidates ...*disruption.Candidate) ([]*disruption.Move, error) {
	if o.before != nil {
		o.before()
	}
	o.mu.Lock()
	o.calls = append(o.calls, lo.Assign(budgets))
	o.mu.Unlock()
	moves, err := o.Method.Generate(ctx, budgets, candidates...)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.moves = append(o.moves, moves...)
	if o.after != nil {
		o.after()
	}
	return moves, err
}

// gatedClock is a generation budget clock on real time that runs gate before every read.
type gatedClock struct{ gate func() }

func (c gatedClock) Now() time.Time                  { c.gate(); return time.Now() }
func (c gatedClock) Since(t time.Time) time.Duration { return c.Now().Sub(t) }

// observed returns the methods (with a move delay of delay), emptiness and each consolidation method wrapped in an
// observedMethod.
func observed(delay time.Duration) ([]disruption.Method, map[string]*observedMethod) {
	byType := map[string]*observedMethod{}
	methods := lo.Map(disruption.NewMethods(ctx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost, disruption.WithDelay(delay)),
		func(m disruption.Method, _ int) disruption.Method {
			switch m.ConsolidationType() {
			case "empty", "single", "multi":
				o := &observedMethod{Method: m}
				byType[m.ConsolidationType()] = o
				return o
			}
			return m
		})
	return methods, byType
}

var _ = Describe("Execution in rounds", func() {
	var rs = test.ReplicaSet()

	// pool returns a NodePool with the budget given.
	pool := func(budget string) *v1.NodePool {
		return test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: budget}},
		}}})
	}
	// nodesIn applies n consolidatable nodes in np, the first empty of them empty and each of the others with one small
	// pod, and returns them.
	nodesIn := func(np *v1.NodePool, n, empty int) []*corev1.Node {
		nodeClaims, nodes := test.NodeClaimsAndNodes(n, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            np.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		for i := range nodes {
			nodeClaims[i].StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		for _, node := range nodes[empty:] {
			pod := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
			}}}, ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}})
			ExpectApplied(ctx, env.Client, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			ExpectPodsStateUpdated(pod)
		}
		return nodes
	}
	// sourcePools is the NodePools of the sources of the consolidation moves a method generated.
	sourcePools := func(o *observedMethod) []string {
		o.mu.Lock()
		defer o.mu.Unlock()
		return lo.Uniq(lo.FlatMap(o.moves, func(m *disruption.Move, _ int) []string {
			return lo.Map(m.Sources(), func(c *disruption.Candidate, _ int) string { return c.NodePool.Name })
		}))
	}
	providerID := func(n *corev1.Node) string { return n.Spec.ProviderID }

	BeforeEach(func() {
		rs = test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
	})

	It("starts empty-node deletes before multi-node consolidation finishes generating", Label("P5.2"), func() {
		np := pool("100%")
		ExpectApplied(ctx, env.Client, np)
		nodes := nodesIn(np, 4, 1)
		methods, byType := observed(0)
		var sawDelete atomic.Bool
		byType["multi"].before = func() {
			// Multi-node generation doesn't finish until the empty node's move has started, or a while has passed.
			deadline := time.Now().Add(10 * time.Second)
			for time.Now().Before(deadline) && !queue.HasAny(providerID(nodes[0])) {
				time.Sleep(10 * time.Millisecond)
			}
			sawDelete.Store(queue.HasAny(providerID(nodes[0])))
		}
		ExpectSingletonReconciled(ctx, newController(env.Client, prov, queue, false, methods...))
		Expect(sawDelete.Load()).To(BeTrue(), "the empty node's delete had not started while multi-node consolidation generated")
	})
	It("generates no consolidation for a NodePool whose budget the empty-node deletes use up", Label("P3.3"), func() {
		np := pool("1")
		ExpectApplied(ctx, env.Client, np)
		nodes := nodesIn(np, 3, 1)
		methods, byType := observed(0)
		ExpectSingletonReconciled(ctx, newController(env.Client, prov, queue, false, methods...))
		Expect(queue.HasAny(providerID(nodes[0]))).To(BeTrue())
		for _, t := range []string{"single", "multi"} {
			Expect(byType[t].calls).To(BeEmpty(), "%s consolidation generated", t)
		}
		Expect(queue.HasAny(providerID(nodes[1])) || queue.HasAny(providerID(nodes[2]))).To(BeFalse())
	})
	It("still generates consolidation, in the same pass, for a NodePool with budget left", Label("P3.3"), func() {
		full, roomy := pool("1"), pool("100%")
		ExpectApplied(ctx, env.Client, full, roomy)
		fullNodes := nodesIn(full, 3, 1)
		roomyNodes := nodesIn(roomy, 3, 0)
		methods, byType := observed(0)
		ExpectSingletonReconciled(ctx, newController(env.Client, prov, queue, false, methods...))
		Expect(queue.HasAny(providerID(fullNodes[0]))).To(BeTrue())
		Expect(byType["single"].calls).ToNot(BeEmpty())
		Expect(byType["single"].calls[0]).To(HaveKeyWithValue(full.Name, 0))
		Expect(append(sourcePools(byType["single"]), sourcePools(byType["multi"])...)).To(ContainElement(roomy.Name))
		Expect(append(sourcePools(byType["single"]), sourcePools(byType["multi"])...)).ToNot(ContainElement(full.Name))
		Expect(lo.SomeBy(roomyNodes, func(n *corev1.Node) bool { return queue.HasAny(providerID(n)) })).To(BeTrue())
	})
	It("generates the second round against budgets read once, before the first round executes", Label("P3.3", "P5.2"), func() {
		// The budget allows 2; the empty-node delete needs 1, so consolidation has 1 left. Read after the delete had
		// marked its node, the budget would count that node twice, as disrupting and as the first round's need, and
		// leave none.
		np := pool("2")
		ExpectApplied(ctx, env.Client, np)
		nodes := nodesIn(np, 4, 1)
		methods, byType := observed(0)
		var emptyGenerated atomic.Bool
		byType["empty"].after = func() { emptyGenerated.Store(true) }
		// Once emptiness has generated, the second round's methods don't start until the empty node's delete has
		// started: their generation budget check waits for it.
		clk := gatedClock{gate: func() {
			if !emptyGenerated.Load() {
				return
			}
			deadline := time.Now().Add(10 * time.Second)
			for time.Now().Before(deadline) && !queue.HasAny(providerID(nodes[0])) {
				time.Sleep(10 * time.Millisecond)
			}
		}}
		pl := planner.New(env.Clock, env.Client, cluster, prov, cloudProvider, recorder, queue, clusterCost, planner.DefaultOptions())
		opts := append(pl.Install(ctx, checkedMethods(methods)...), disruption.WithGenerationBudget(time.Hour, clk))
		ExpectSingletonReconciled(ctx, disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, queue, clusterCost, opts...))
		Expect(queue.HasAny(providerID(nodes[0]))).To(BeTrue())
		for _, t := range []string{"single", "multi"} {
			Expect(byType[t].calls).To(HaveLen(1), "%s consolidation generated", t)
			Expect(byType[t].calls[0]).To(HaveKeyWithValue(np.Name, 1), "%s consolidation's budget", t)
		}
	})
	It("makes an empty-node delete generated early wait its whole delay, and checks it after", Label("P3.5", "P5.1"), func() {
		np := pool("100%")
		ExpectApplied(ctx, env.Client, np)
		nodes := nodesIn(np, 3, 1)
		methods, byType := observed(15 * time.Second)
		generated := make(chan struct{})
		var once sync.Once
		byType["single"].before = func() {
			// Single-node generation takes 10s of the clock, after the empty node's move was generated.
			once.Do(func() { env.Clock.Step(10 * time.Second); close(generated) })
		}
		c := newController(env.Client, prov, queue, true, methods...)
		var done atomic.Bool
		go func() {
			defer GinkgoRecover()
			ExpectSingletonReconciled(ctx, c)
			done.Store(true)
		}()
		<-generated
		Eventually(env.Clock.HasWaiters).Should(BeTrue())
		// 10s after it was generated, the empty node's move is still waiting.
		Consistently(func() bool { return queue.HasAny(providerID(nodes[0])) }, time.Second).Should(BeFalse())
		env.Clock.Step(5 * time.Second)
		// 15s after: it has run its checks and started.
		Eventually(func() bool { return queue.HasAny(providerID(nodes[0])) }, 10*time.Second).Should(BeTrue())
		Eventually(func() bool {
			if env.Clock.HasWaiters() {
				env.Clock.Step(15 * time.Second)
			}
			return done.Load()
		}, 20*time.Second, 50*time.Millisecond).Should(BeTrue())
	})
})
