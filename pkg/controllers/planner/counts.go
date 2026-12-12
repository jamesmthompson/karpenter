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
)

// This file is how the framework enforces a counted rule: a cap on how many of something the moves in flight may take
// together, such as a NodePool's disruption budget. A rule says what a move needs from each of its keys and how much
// each key has left; the framework applies it in one way everywhere: planning (Plan.Allows, Covered, Takes and Add,
// against counts read once per pass and charged with each move planned), the rule's check before step 1, reading the
// cluster afresh, and the executor's admission, which charges the moves executing and those ranked ahead. Adding a
// rule is writing a countedRule in a file of its own and listing it in countedRules.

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

// refusal says why counts, one per rule of the plan, don't cover removing sources; "" if they do.
func (p *Plan) refusal(counts []tally, sources []*Candidate) string {
	return refusal(p.rules, counts, p.facts, sources, nil)
}

// refusal is the first rule whose counts don't cover what a move with facts f removing sources needs, among the keys
// in only[i] for rule i (all keys if only is nil or only[i] is nil), and why; "" if every rule's counts do.
func refusal(rules []countedRule, counts []tally, f Facts, sources []*Candidate, only []sets.Set[string]) string {
	for i, r := range rules {
		var in sets.Set[string]
		if only != nil {
			in = only[i]
		}
		need := r.need(f, sources)
		if key, left, ok := counts[i].covers(need, in); !ok {
			return r.refusal(f, key, left, need[key])
		}
	}
	return ""
}

// charge takes what a move with facts f removing sources needs from counts, one per rule.
func charge(rules []countedRule, counts []tally, f Facts, sources []*Candidate) {
	for i, r := range rules {
		counts[i].charge(r.need(f, sources))
	}
}

// needsCount reports whether a move with facts f removing sources needs anything of a counted rule.
func needsCount(f Facts, sources []*Candidate) bool {
	return lo.SomeBy(countedRules, func(r countedRule) bool { return len(r.need(f, sources)) > 0 })
}

// countCheck is a counted rule's check before step 1: what each key has left now covers what the move needs.
func countCheck(r countedRule) Check {
	return Check{Name: r.name(), Run: func(ctx context.Context, rd *Reader, m *Move) error {
		read, err := r.read(ctx, rd, m.Facts)
		if err != nil {
			return err
		}
		need := r.need(m.Facts, m.Sources())
		if key, left, ok := read().covers(need, nil); !ok {
			return Fail("%s", r.refusal(m.Facts, key, left, need[key]))
		}
		return nil
	}}
}

// planningCounts are what each counted rule has left for planning moves with facts f: each rule's counts are read once
// in the pass for each budget reason (planningRead), and each plan gets its own copy to charge.
func (ps *Pass) planningCounts(ctx context.Context, f Facts) ([]tally, error) {
	out := make([]tally, len(countedRules))
	for i, r := range countedRules {
		key := r.name() + "/" + string(f.Budget())
		ps.mu.Lock()
		t, ok := ps.counts[key]
		ps.mu.Unlock()
		if !ok {
			var err error
			if t, err = planningRead(ctx, ps, r, f); err != nil {
				return nil, err
			}
			ps.mu.Lock()
			ps.counts[key] = t
			ps.mu.Unlock()
		}
		out[i] = t.clone()
	}
	return out, nil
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

// clone is a copy of t that charge can change.
func (t tally) clone() tally {
	left := make(map[string]int, len(t.left))
	for k, n := range t.left {
		left[k] = n
	}
	return tally{left: left, rest: t.rest}
}
