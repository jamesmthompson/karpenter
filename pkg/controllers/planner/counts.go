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

package planner

import (
	"context"

	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// This file is how the framework enforces a counted rule: a cap on how many of something the moves in flight may take
// together, such as a NodePool's disruption budget. A rule says what a move needs from each of its keys and how much
// each key has left; the framework applies it in one way everywhere, as a move rule (countedMoveRule): planning
// (Plan.Allows, Covered, Takes and Add, against counts read once per pass and charged with each move planned), the
// rule's check before step 1, reading the cluster afresh, and the executor's admission, which charges the moves
// executing and those ranked ahead. Adding a rule is writing a countedRule in a file of its own and listing it in
// countedRules.

// countedRules are the counted rules every move with sources is held to, in the order their checks run.
var countedRules = []countedRule{budgetRule{}}

// countedRule is a cap on what the moves in flight take together.
type countedRule interface {
	// name is the name of the rule's check before step 1, which labels FailedValidationsTotal and ConsolidationRejected.
	name() string
	// need is what a move with facts f that removes sources takes from each key; nil if nothing.
	need(f Facts, sources []*Candidate) map[string]int
	// read prepares reading what each key has left for moves with facts f. It does the reads that may call the API
	// server and returns the read of the counts themselves, which admission calls under the executor's lock, where it
	// counts the moves executing: a move marks its sources before it releases, so it is counted in one or the other.
	read(ctx context.Context, r *Reader, f Facts) (func() tally, error)
	// refusal says why a key with left can't take need, for the check's failure and the logs.
	refusal(f Facts, key string, left, need int) string
}

// countedMoveRule is counted rule i (of countedRules) as a move rule. Its check before step 1 reads what each key has
// left now. At planning, what each key has left is read once in the pass for each budget reason (planningCount), and
// each plan gets its own copy, less what the moves before it need, to charge with each move it takes (Plan.counts). A
// Search method doesn't generate when the rule leaves no key anything. A refusal at planning is recorded
// (Plan.refused), so finding nothing doesn't mean there is nothing.
func countedMoveRule(r countedRule, i int) moveRule {
	refused := func(p *Plan, sources []*Candidate) string {
		need := r.need(p.facts, sources)
		if key, left, ok := p.counts[i].covers(need, nil); !ok {
			p.refused = true
			return r.refusal(p.facts, key, left, need[key])
		}
		return ""
	}
	return moveRule{
		name:    r.name(),
		applies: hasSources,
		check: func(ctx context.Context, rd *Reader, m *Move) error {
			read, err := r.read(ctx, rd, m.Facts)
			if err != nil {
				return err
			}
			need := r.need(m.Facts, m.Sources())
			if key, left, ok := read().covers(need, nil); !ok {
				return Fail("%s", r.refusal(m.Facts, key, left, need[key]))
			}
			return nil
		},
		read: func(ctx context.Context, ps *Pass, f Facts) error {
			_, err := ps.planningCount(ctx, r, f)
			return err
		},
		start: func(ctx context.Context, p *Plan, before []*Move) (bool, error) {
			t, err := p.pass.planningCount(ctx, r, p.facts)
			if err != nil {
				return false, err
			}
			t = t.clone()
			for _, b := range before {
				t.charge(r.need(p.facts, b.Sources()))
			}
			if p.counts == nil {
				p.counts = make([]tally, len(countedRules))
			}
			p.counts[i] = t
			return !p.facts.Search || t.anyLeft(), nil
		},
		allows: func(_ context.Context, p *Plan, m *Move) bool { return refused(p, m.Sources()) == "" },
		judge: func(ctx context.Context, p *Plan, m *Move, _ bool) bool {
			if why := refused(p, m.Sources()); why != "" {
				log.FromContext(ctx).V(1).Info("not proposing a move, the budget left in the pass doesn't cover it", "move", m.String(), "reason", why)
				return false
			}
			return true
		},
		took: func(p *Plan, m *Move) { p.counts[i].charge(r.need(p.facts, m.Sources())) },
	}
}

// Covered returns, in order, the candidates the budget (and every counted rule) left in the pass covers together: each
// is kept if it is covered with those kept before it. It takes nothing from the budget. Leaving one out is a refusal
// for budget.
func (p *Plan) Covered(_ context.Context, cs []*Candidate) []*Candidate {
	left := lo.Map(p.counts, func(t tally, _ int) tally { return t.clone() })
	out := lo.Filter(cs, func(c *Candidate, _ int) bool {
		for i, r := range countedRules {
			if _, _, ok := left[i].covers(r.need(p.facts, []*Candidate{c}), nil); !ok {
				return false
			}
		}
		for i, r := range countedRules {
			left[i].charge(r.need(p.facts, []*Candidate{c}))
		}
		return true
	})
	if len(out) < len(cs) {
		p.refused = true
	}
	return out
}

// countedAdmission holds the moves executing together to the counted rules before step 1: a move is admitted when
// every counted rule has left what it needs after what the executing moves and the moves ranked ahead of it still
// awaiting admission need (holders). Sources of every reason count against a NodePool's budget, as a node marked for
// deletion counts against every reason's budget.
//
// A rule's counts are read under the executor's lock (countedRule.read), in the same step as the executing moves are
// counted: a move marks its sources before it releases (under the lock), so every executing move is counted either as
// marked or as executing, never neither. What may call the API server (listing NodePools) is read before the lock.
//
// If a key of a rule is used up and no executing or higher-ranked awaiting move holds any of it, the move is admitted
// anyway, and the rule's check stops it.
type countedAdmission struct{ e *Executor }

func newCountedAdmission(e *Executor) any { return countedAdmission{e: e} }

func (c countedAdmission) admit(ctx context.Context, m *Move, s Step) (admission, error) {
	if s != Step1 {
		return nil, nil
	}
	needs := lo.Map(countedRules, func(r countedRule, _ int) map[string]int { return r.need(m.Facts, m.Sources()) })
	reads := make([]func() tally, len(countedRules))
	reading := false
	for i, r := range countedRules {
		if len(needs[i]) == 0 {
			continue
		}
		read, err := r.read(ctx, c.e.base, m.Facts)
		if err != nil {
			return nil, err
		}
		reads[i], reading = read, true
	}
	if !reading {
		return nil, nil
	}
	return func() (bool, func()) {
		holders := append(lo.Values(c.e.inflight), c.e.aheadOf(m)...)
		for i, r := range countedRules {
			if reads[i] == nil {
				continue
			}
			left, held := reads[i](), sets.New[string]()
			for _, o := range holders {
				need := r.need(o.Facts, o.Sources())
				left.charge(need)
				held.Insert(lo.Keys(need)...)
			}
			// Only the keys another move holds can block m here; elsewhere the rule's check decides.
			if _, _, ok := left.covers(needs[i], held); !ok {
				return false, nil
			}
		}
		return true, nil
	}, nil
}

// planningCount is what r has left for planning moves with facts f, read once in the pass for each budget reason
// (planningRead); a plan copies it to charge.
func (ps *Pass) planningCount(ctx context.Context, r countedRule, f Facts) (tally, error) {
	key := r.name() + "/" + string(f.Budget())
	ps.mu.Lock()
	t, ok := ps.counts[key]
	ps.mu.Unlock()
	if ok {
		return t, nil
	}
	t, err := planningRead(ctx, ps, r, f)
	if err != nil {
		return tally{}, err
	}
	ps.mu.Lock()
	ps.counts[key] = t
	ps.mu.Unlock()
	return t, nil
}

// planningReader is a counted rule that reads its counts for planning in its own way, to report what it read: the
// budget publishes its metrics and NodePoolBlockedForDisruptionReason events. Other rules plan from read.
type planningReader interface {
	planning(ctx context.Context, ps *Pass, f Facts) (tally, error)
}

// planningRead is what r has left for planning a pass's moves with facts f.
func planningRead(ctx context.Context, ps *Pass, r countedRule, f Facts) (tally, error) {
	if pr, ok := r.(planningReader); ok {
		return pr.planning(ctx, ps, f)
	}
	read, err := r.read(ctx, ps.reader, f)
	if err != nil {
		return tally{}, err
	}
	return read(), nil
}

// tally is what each key of a counted rule has left: left[key], or rest for a key not in left.
type tally struct {
	left map[string]int
	rest int
}

func (t tally) of(key string) int {
	if n, ok := t.left[key]; ok {
		return n
	}
	return t.rest
}

// covers returns the first key, among those in only (all if only is nil), that has less left than need, and whether
// every key had enough.
func (t tally) covers(need map[string]int, only sets.Set[string]) (key string, left int, ok bool) {
	for k, n := range need {
		if only != nil && !only.Has(k) {
			continue
		}
		if l := t.of(k); l < n {
			return k, l, false
		}
	}
	return "", 0, true
}

// charge takes need from what each key has left, down to 0.
func (t tally) charge(need map[string]int) {
	for k, n := range need {
		t.left[k] = max(t.of(k)-n, 0)
	}
}

// anyLeft reports whether any key has something left.
func (t tally) anyLeft() bool {
	return t.rest > 0 || lo.SomeBy(lo.Values(t.left), func(n int) bool { return n > 0 })
}

// clone is a copy of t that charge can change.
func (t tally) clone() tally {
	left := make(map[string]int, len(t.left))
	for k, n := range t.left {
		left[k] = n
	}
	return tally{left: left, rest: t.rest}
}
