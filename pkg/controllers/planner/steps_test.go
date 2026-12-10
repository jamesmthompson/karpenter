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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// finishing is a test method that deletes its candidates and records what became of its moves.
type finishing struct {
	testMethod
	outcomes []planner.Outcome
}

func (f *finishing) Finished(_ context.Context, _ *planner.Move, o planner.Outcome) {
	f.outcomes = append(f.outcomes, o)
}

func deleting(facts planner.Facts) *finishing {
	f := &finishing{}
	f.facts = facts
	f.generate = func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
		for _, c := range cs {
			if p.Allows(ctx, c) {
				p.Add(ctx, planner.Delete(c))
			}
		}
		return nil
	}
	return f
}

func tainted(n *corev1.Node) bool {
	got := ExpectExists(ctx, env.Client, n)
	return lo.ContainsBy(got.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) })
}

var _ = Describe("Executor and steps", func() {
	var nodePool *v1.NodePool
	var exec *planner.Executor
	BeforeEach(func() {
		nodePool = test.NodePool()
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "100%"}}
		ExpectApplied(ctx, env.Client, nodePool)
		exec = planner.NewExecutor(clients(), planner.NewSteps(clients(), recorder))
	})
	plan := func(m planner.Method, before ...*planner.Move) *planner.Plan {
		p, err := planner.NewPass(exec.Reader(), recorder, planner.NewMemory()).Generate(ctx, m, before)
		Expect(err).ToNot(HaveOccurred())
		return p
	}
	reconcile := func(m *planner.Move) {
		_, err := exec.Steps().Reconcile(ctx, m)
		Expect(err).ToNot(HaveOccurred())
	}

	It("closes an empty node at step 1, then removes it once MinDrainTime has passed, and tells the method", Label("P5.4"), func() {
		ncs, nodes := nodesOf(nodePool, 1, nil)
		m := deleting(emptyFacts())
		res := exec.Execute(ctx, plan(m).Moves())
		Expect(res.Started).To(HaveLen(1))
		mv := res.Started[0]
		Expect(tainted(nodes[0])).To(BeTrue())
		Expect(exec.Steps().Busy(nodes[0].Spec.ProviderID)).To(BeTrue())
		Expect(cluster.NodeByNodeClaim(ncs[0].Name).MarkedForDeletion()).To(BeTrue())

		reconcile(mv)
		ExpectExists(ctx, env.Client, ncs[0])
		env.Clock.Step(10 * time.Second)
		reconcile(mv)
		ExpectNotFound(ctx, env.Client, ncs[0])
		Expect(m.outcomes).To(Equal([]planner.Outcome{planner.Completed}))
		Expect(exec.Steps().IsEmpty()).To(BeTrue())
	})

	It("reopens a source a pod bound to before step 2, when the move unbinds nothing", Label("P5.4"), func() {
		ncs, nodes := nodesOf(nodePool, 1, nil)
		m := deleting(emptyFacts())
		res := exec.Execute(ctx, plan(m).Moves())
		Expect(res.Started).To(HaveLen(1))
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, nodes[0])
		env.Clock.Step(10 * time.Second)
		reconcile(res.Started[0])
		ExpectExists(ctx, env.Client, ncs[0])
		Expect(tainted(nodes[0])).To(BeFalse())
		Expect(cluster.NodeByNodeClaim(ncs[0].Name).MarkedForDeletion()).To(BeFalse())
		Expect(m.outcomes).To(Equal([]planner.Outcome{planner.Stopped}))
		Expect(exec.Steps().HasAny(nodes[0].Spec.ProviderID)).To(BeFalse())
		Expect(exec.Steps().HeldBack(nodes[0].Spec.ProviderID)).To(BeTrue(), "it yields the next pass")
	})

	It("stops a move whose budget an earlier move used, with its check named, writing nothing", Label("P3.4"), func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
		ExpectApplied(ctx, env.Client, nodePool)
		_, nodes := nodesOf(nodePool, 2, nil)
		first := &testMethod{facts: emptyFacts(), generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			p.Add(ctx, planner.Delete(cs[0]))
			return nil
		}}
		second := &testMethod{facts: emptyFacts(), generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			p.Add(ctx, planner.Delete(cs[1]))
			return nil
		}}
		// Both are planned before either executes.
		a, b := plan(first).Moves(), plan(second).Moves()
		Expect(exec.Execute(ctx, a).Started).To(HaveLen(1))
		res := exec.Execute(ctx, b)
		Expect(res.Stopped).To(HaveLen(1))
		Expect(planner.StoppedBy(res.Stopped[b[0]])).To(Equal(planner.CheckBudget))
		stopped := b[0].Sources()[0].Name()
		Expect(tainted(lo.Must(lo.Find(nodes, func(n *corev1.Node) bool { return n.Name == stopped })))).To(BeFalse())
	})

	It("resumes, as a move of its own, the drain of a node a restart interrupted, and removes it once empty", Label("P5.11", "P3.2"), func() {
		ncs, nodes := nodesOf(nodePool, 1, nil)
		nodes[0].Spec.Taints = append(nodes[0].Spec.Taints, v1.DisruptedNoScheduleTaint)
		ExpectApplied(ctx, env.Client, nodes[0])
		ncs[0].StatusConditions().SetUnknownWithReason(v1.ConditionTypeDrained, "Draining", "Draining")
		ncs[0].StatusConditions().SetTrueWithReason(v1.ConditionTypeDisruptionReason, string(v1.DisruptionReasonDrifted), string(v1.DisruptionReasonDrifted))
		ExpectApplied(ctx, env.Client, ncs[0])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, ncs)
		sn := cluster.NodeByNodeClaim(ncs[0].Name)
		Expect(planner.Draining(sn)).To(BeTrue())

		exec.Steps().Resume(ctx, sn)
		moves := exec.Steps().Moves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Facts.Class).To(Equal(planner.Eventual))
		Expect(cluster.NodeByNodeClaim(ncs[0].Name).MarkedForDeletion()).To(BeTrue())
		reconcile(moves[0])
		ExpectNotFound(ctx, env.Client, ncs[0])
	})

	It("defers a move that shares a node with a higher-ranked move that started", Label("P4.2"), func() {
		nodesOf(nodePool, 2, nil)
		var moves []*planner.Move
		m := &testMethod{facts: emptyFacts(), generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			for range 2 {
				mv := planner.Delete(cs[0])
				Expect(p.Add(ctx, mv)).To(BeTrue())
				moves = append(moves, mv)
			}
			return nil
		}}
		plan(m)
		res := exec.Execute(ctx, moves)
		Expect(res.Started).To(HaveLen(1))
		Expect(res.Deferred).To(HaveLen(1))
	})
})
