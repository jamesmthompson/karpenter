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
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// testMethod is a method the specs configure: its facts, the candidates it takes, and how it generates.
type testMethod struct {
	facts    planner.Facts
	accept   func(c *planner.Candidate) (bool, string)
	generate func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error
	calls    int
}

func (t *testMethod) Facts() planner.Facts { return t.facts }

func (t *testMethod) ShouldDisrupt(_ context.Context, c *planner.Candidate) (bool, string) {
	if t.accept == nil {
		return true, ""
	}
	return t.accept(c)
}

func (t *testMethod) Generate(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
	t.calls++
	if t.generate == nil {
		return nil
	}
	return t.generate(ctx, p, cs)
}

// deleteEach is a generator that deletes every candidate the plan allows, in Each's order, recording the order.
func deleteEach(visited *[]string, opts ...planner.EachOption) func(context.Context, *planner.Plan, []*planner.Candidate) error {
	return func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
		for c := range planner.Each(p, cs, (*planner.Candidate).Key, opts...) {
			if visited != nil {
				*visited = append(*visited, c.Name())
			}
			if p.Allows(ctx, c) {
				p.Add(ctx, planner.Delete(c))
			}
		}
		return nil
	}
}

func newPass(mem *planner.Memory) *planner.Pass { return planner.NewPass(reader(nil), recorder, mem) }

func emptyFacts() planner.Facts {
	return planner.Facts{Reason: v1.DisruptionReasonEmpty, Class: planner.Graceful, Priority: planner.PriorityCost, Metric: "empty"}
}

func names(ms []*planner.Move) []string {
	return lo.FlatMap(ms, func(m *planner.Move, _ int) []string {
		return lo.Map(m.Sources(), func(c *planner.Candidate, _ int) string { return c.Name() })
	})
}

var _ = Describe("Plan", func() {
	var nodePool *v1.NodePool
	BeforeEach(func() {
		nodePool = test.NodePool()
		ExpectApplied(ctx, env.Client, nodePool)
	})

	It("charges the budget with each move it takes and with the moves planned before it, whose sources it leaves out", Label("P3.1"), func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "3"}}
		ExpectApplied(ctx, env.Client, nodePool)
		nodesOf(nodePool, 5, nil)
		mem := planner.NewMemory()
		pass := newPass(mem)
		first := &testMethod{facts: emptyFacts(), generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			p.Add(ctx, planner.Delete(cs[0]))
			return nil
		}}
		p1, err := pass.Generate(ctx, first, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(p1.Moves()).To(HaveLen(1))

		var seen []string
		second := &testMethod{facts: emptyFacts(), generate: deleteEach(&seen)}
		p2, err := pass.Generate(ctx, second, p1.Moves())
		Expect(err).ToNot(HaveOccurred())
		Expect(seen).To(HaveLen(4))
		Expect(seen).ToNot(ContainElement(names(p1.Moves())[0]))
		Expect(p2.Moves()).To(HaveLen(2), "the budget of 3 less the move planned before")
	})

	It("gives a move its method's facts and the checks its actions require, then its method's", Label("P3.18"), func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "100%"}}
		ExpectApplied(ctx, env.Client, nodePool)
		own := planner.Check{Name: "own", Run: func(context.Context, *planner.Reader, *planner.Move) error { return nil }}
		nodesOf(nodePool, 1, nil)
		nodesOf(nodePool, 1, func(int) []*corev1.Pod { return test.Pods(1, test.PodOptions{}) })
		var added []*planner.Move
		facts := planner.Facts{Reason: v1.DisruptionReasonUnderutilized, Class: planner.Graceful, Checks: []planner.Check{own}}
		m := &testMethod{facts: facts, generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			for _, c := range cs {
				mv := planner.Delete(c)
				Expect(p.Add(ctx, mv)).To(BeTrue())
				added = append(added, mv)
			}
			return nil
		}}
		_, err := newPass(planner.NewMemory()).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(added).To(HaveLen(2))
		checkNames := func(mv *planner.Move) []string {
			return lo.Map(mv.Checks(), func(c planner.Check, _ int) string { return c.Name })
		}
		for _, mv := range added {
			Expect(mv.Facts.Reason).To(Equal(v1.DisruptionReasonUnderutilized))
			Expect(mv.CreatedAt).To(Equal(env.Clock.Now()))
			if mv.Sources()[0].IsEmpty() {
				Expect(checkNames(mv)).To(Equal([]string{planner.CheckSources, planner.CheckBudget, "own", planner.CheckEmpty}))
			} else {
				Expect(checkNames(mv)).To(Equal([]string{planner.CheckSources, planner.CheckBudget, "own", planner.CheckDestinations,
					planner.CheckBalanced, planner.CheckEmpty}))
			}
		}
	})

	It("runs a method's own checks in Allows and Add, and publishes a failing check's events only there", func() {
		nodesOf(nodePool, 1, nil)
		backedOff := planner.Check{Name: "backoff", Run: func(_ context.Context, _ *planner.Reader, m *planner.Move) error {
			return planner.Fail("backed off").Publish(disruptionevents.NodePoolBlocked(m.Sources()[0].NodePool))
		}}
		facts := emptyFacts()
		facts.Checks = []planner.Check{backedOff}
		var allowed, added bool
		m := &testMethod{facts: facts, generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			allowed, added = p.Allows(ctx, cs[0]), p.Add(ctx, planner.Delete(cs[0]))
			return nil
		}}
		_, err := newPass(planner.NewMemory()).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(allowed).To(BeFalse())
		Expect(added).To(BeFalse())
		Expect(recorder.Calls(events.DisruptionBlocked)).To(Equal(2))
	})

	It("publishes why the method doesn't take a node when planning, and its sources check stops a move it no longer takes, publishing nothing", Label("P2.21"), func() {
		nodesOf(nodePool, 1, nil)
		var refuse bool
		var added []*planner.Move
		m := &testMethod{facts: emptyFacts(),
			accept: func(*planner.Candidate) (bool, string) { return !refuse, "not today" },
			generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
				for _, c := range cs {
					mv := planner.Delete(c)
					p.Add(ctx, mv)
					added = append(added, mv)
				}
				return nil
			}}
		_, err := newPass(planner.NewMemory()).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(added).To(HaveLen(1))
		Expect(recorder.Calls(events.Unconsolidatable)).To(Equal(0))

		refuse = true
		sources, _ := lo.Find(added[0].Checks(), func(c planner.Check) bool { return c.Name == planner.CheckSources })
		err = sources.Run(ctx, reader(nil), added[0])
		Expect(planner.IsFailure(err)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("not today"))
		Expect(recorder.Calls(events.Unconsolidatable)).To(Equal(0))

		_, err = newPass(planner.NewMemory()).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(recorder.Calls(events.Unconsolidatable)).To(Equal(2), "for the node and its NodeClaim")
	})

	It("stops a Search method when the time budget runs out, and resumes it there next pass", Label("P5.3"), func() {
		nodesOf(nodePool, 3, nil)
		mem := planner.NewMemory()
		var visited []string
		facts := emptyFacts()
		facts.Search = true
		m := &testMethod{facts: facts, generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			for c := range planner.Each(p, cs, (*planner.Candidate).Key) {
				visited = append(visited, c.Name())
				env.Clock.Step(2 * time.Second)
			}
			return nil
		}}
		pass := newPass(mem)
		pass.StartTimeBudget(3 * time.Second)
		_, err := pass.Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(visited).To(HaveLen(2))
		Expect(pass.StoppedIn()).To(Equal([]string{"empty"}))
		all, err := reader(nil).Candidates(ctx, planner.Graceful)
		Expect(err).ToNot(HaveOccurred())

		first := visited
		visited = nil
		pass = newPass(mem)
		pass.StartTimeBudget(3 * time.Second)
		_, err = pass.Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(visited[0]).To(Equal(all[2].Name()))
		Expect(lo.Uniq(append(first, visited...))).To(HaveLen(3))
	})

	It("records a Search method the time budget ran out before, and still runs the others", Label("P5.3"), func() {
		nodesOf(nodePool, 1, nil)
		facts := emptyFacts()
		facts.Search = true
		search := &testMethod{facts: facts}
		other := &testMethod{facts: planner.Facts{Reason: v1.DisruptionReasonDrifted, Class: planner.Eventual}}
		pass := newPass(planner.NewMemory())
		pass.StartTimeBudget(0)
		for _, m := range []*testMethod{search, other} {
			_, err := pass.Generate(ctx, m, nil)
			Expect(err).ToNot(HaveOccurred())
		}
		Expect(search.calls).To(Equal(0))
		Expect(other.calls).To(Equal(1))
		Expect(pass.NotReached()).To(Equal([]string{"empty"}))
	})

	It("skips a Search method that swept every item and found nothing until the cluster changes, over as many passes as AtMost takes", Label("P2.24"), func() {
		nodesOf(nodePool, 5, nil)
		mem := planner.NewMemory()
		facts := emptyFacts()
		facts.Search = true
		facts.Checks = []planner.Check{{Name: "never", Run: func(context.Context, *planner.Reader, *planner.Move) error { return planner.Fail("never") }}}
		var visited []string
		m := &testMethod{facts: facts, generate: deleteEach(&visited, planner.AtMost(2))}
		for range 3 {
			_, err := newPass(mem).Generate(ctx, m, nil)
			Expect(err).ToNot(HaveOccurred())
		}
		Expect(visited).To(HaveLen(6))
		Expect(lo.Uniq(visited)).To(HaveLen(5))
		Expect(visited[5]).To(Equal(visited[0]), "the third pass wraps round to the start")
		_, err := newPass(mem).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(m.calls).To(Equal(3), "it found nothing and the cluster hasn't changed")

		env.Clock.Step(time.Second)
		cluster.MarkUnconsolidated()
		_, err = newPass(mem).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(m.calls).To(Equal(4))
	})

	It("doesn't count a search the budget refused as having found nothing", Label("P2.24"), func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0"}}
		ExpectApplied(ctx, env.Client, nodePool)
		nodesOf(nodePool, 2, nil)
		mem := planner.NewMemory()
		facts := emptyFacts()
		facts.Search = true
		m := &testMethod{facts: facts, generate: deleteEach(nil)}
		// With no budget left in any NodePool, a Search method doesn't generate.
		for range 2 {
			p, err := newPass(mem).Generate(ctx, m, nil)
			Expect(err).ToNot(HaveOccurred())
			Expect(p.Moves()).To(BeEmpty())
		}
		Expect(m.calls).To(Equal(0))
		Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0))
		// Nothing changed in the cluster but the budget: the method wasn't marked as having found nothing.
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "100%"}}
		ExpectApplied(ctx, env.Client, nodePool)
		p, err := newPass(mem).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(m.calls).To(Equal(1))
		Expect(p.Moves()).To(HaveLen(2))
	})

	It("needs a move's sources empty before step 2 when it unbinds nothing, and the source being removed empty before step 3", func() {
		_, nodes := nodesOf(nodePool, 1, nil)
		cs, err := reader(nil).Candidates(ctx, planner.Graceful)
		Expect(err).ToNot(HaveOccurred())
		mv := planner.Delete(cs[0])
		mv.Facts = emptyFacts()
		empty, _ := lo.Find(mv.Checks(), func(c planner.Check) bool { return c.Name == planner.CheckEmpty })
		Expect(empty.RunsBefore(planner.Step1)).To(BeFalse())
		Expect(empty.Run(ctx, reader(nil).Before(planner.Step2, nil), mv)).To(Succeed())

		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, nodes[0])
		err = empty.Run(ctx, reader(nil).Before(planner.Step2, nil), mv)
		Expect(planner.IsFailure(err)).To(BeTrue())
		err = empty.Run(ctx, reader(nil).Before(planner.Step3, cs[0]), mv)
		Expect(planner.IsFailure(err)).To(BeTrue())
	})
})

var _ = Describe("Pass.Run", func() {
	It("generates the second round against the budget and nodes the first round leaves, counting the first round once", Label("P3.3"), func() {
		nodePool := test.NodePool()
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "3"}}
		ExpectApplied(ctx, env.Client, nodePool)
		nodesOf(nodePool, 5, nil)
		exec := planner.NewExecutor(clients(), planner.NewSteps(clients(), recorder))
		first := &testMethod{facts: emptyFacts(), generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			for _, c := range cs[:2] {
				p.Add(ctx, planner.Delete(c))
			}
			return nil
		}}
		second := &testMethod{facts: emptyFacts(), generate: deleteEach(nil)}
		res, err := planner.NewPass(exec.Reader(), recorder, planner.NewMemory()).Run(ctx, exec,
			planner.Rounds{First: []planner.Method{first}, Second: []planner.Method{second}}, planner.DefaultOptions())
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Started).To(HaveLen(3), "the budget of 3: two from the first round, one from the second")
		Expect(res.Stopped).To(BeEmpty())
	})
})
