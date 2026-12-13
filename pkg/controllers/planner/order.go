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
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
)

// This file is the ranking between moves, whichever method made them: the priority bits a method states (Facts.Priority),
// the order the executor tries a plan's moves in (Rank), the order across plans in which moves get what a counted rule
// has left (ahead), the higher-ranked moves a move waits for or is deferred by (dependencies), and the identical moves
// of the second round's methods, kept once, from the method listed first (dedupe). It starts with the order in which
// a pass's methods generate and execute (Rounds, Pass.Run).

// Rounds are a pass's methods, in the order they generate. The first round's moves start executing as soon as the
// round is generated; the second round generates meanwhile, against the budget and nodes the first round leaves.
type Rounds struct {
	First, Second []Method
}

// Run runs a pass: it generates the first round, has exec execute it, generates the second round meanwhile (its
// methods at once if opts.ParallelGeneration) and executes it once the first round's moves have started. The Search
// methods share opts.ConsolidationTimeBudget, from when the first of them starts. A move of the second round that
// shares a node or pod with one of the first is deferred. It logs the pass and returns what became of every move.
func (ps *Pass) Run(ctx context.Context, exec *Executor, rounds Rounds, opts Options) (Result, error) {
	start := ps.reader.Clock.Now()
	var counts []string
	add := func(p *Plan, plan []*Move) []*Move {
		if n := len(p.Moves()); n > 0 {
			counts = append(counts, fmt.Sprintf("%s%s:%d", p.facts.Metric, p.facts.Reason, n))
		}
		return append(plan, p.Moves()...)
	}
	// The first round's methods that aren't Search methods generate each on its own: where two of their moves share a
	// node, ranking decides which runs, not the order they generate in. Its Search methods (emptiness) generate after
	// them, against the budget and nodes their moves take.
	var first []*Move
	search, others := lo.FilterReject(rounds.First, func(m Method, _ int) bool { return m.Facts().Search })
	for _, m := range others {
		p, err := ps.Generate(ctx, m, nil)
		if err != nil {
			return Result{}, err
		}
		first = add(p, first)
	}
	for _, m := range search {
		ps.startTimeBudgetFor(m, opts)
		p, err := ps.Generate(ctx, m, first)
		if err != nil {
			return Result{}, err
		}
		first = add(p, first)
	}
	// What the first round takes is read before it executes, since executing a move rewrites it: its sources (for the
	// second round's budget and candidates) and footprints. So is what the rules read once in the pass for the second
	// round (moveRule.read: its budgets).
	before := lo.Map(first, func(m *Move, _ int) *Move { return &Move{Facts: m.Facts, Actions: slices.Clone(m.Actions)} })
	footprints := lo.Map(first, func(m *Move, _ int) Footprint { return m.Footprint() })
	for _, m := range rounds.Second {
		for _, r := range moveRules {
			if r.read == nil {
				continue
			}
			if err := r.read(ctx, ps, m.Facts()); err != nil {
				return Result{}, err
			}
		}
	}
	ranked := exec.ranked(first)
	executed := make(chan Result, 1)
	go func() { executed <- ranked.execute(ctx) }()
	second, err := ps.generateTogether(ctx, rounds.Second, before, opts)
	if err != nil {
		<-executed
		return Result{}, err
	}
	var all []*Move
	all = append(all, first...)
	for _, p := range second {
		all = add(p, all)
	}
	res := Result{}
	if moves := all[len(first):]; len(moves) > 0 {
		res = exec.Execute(ctx, moves, footprints...)
	}
	res = res.merge(<-executed)
	if len(all) > 0 {
		ps.log(ctx, counts, len(all), res, start)
	}
	return res, nil
}

// generateTogether generates the second round's plans, each against the moves before. The methods start together, so
// they share one fresh listing of each class's candidates, taken by the first that needs it. They plan independently,
// so two can make the identical move: the plans keep it once, in the method that comes first in methods (dedupe).
func (ps *Pass) generateTogether(ctx context.Context, methods []Method, before []*Move, opts Options) ([]*Plan, error) {
	ps.mu.Lock()
	ps.listings = map[Class]*classListing{}
	ps.mu.Unlock()
	for _, m := range methods {
		ps.startTimeBudgetFor(m, opts)
	}
	plans, errs := make([]*Plan, len(methods)), make([]error, len(methods))
	// One after another, the methods the time budget didn't reach last time go first, then those it stopped, so that
	// one that spends the budget every pass doesn't keep those after it from ever generating.
	order := lo.Range(len(methods))
	sort.SliceStable(order, func(a, b int) bool {
		return ps.memory.state(methods[order[a]]).behind > ps.memory.state(methods[order[b]]).behind
	})
	var wg sync.WaitGroup
	for _, i := range order {
		m := methods[i]
		if !opts.ParallelGeneration {
			plans[i], errs[i] = ps.generate(ctx, m, before, true)
			continue
		}
		wg.Go(func() { plans[i], errs[i] = ps.generate(ctx, m, before, true) })
	}
	wg.Wait()
	dedupe(ctx, plans)
	return plans, errors.Join(errs...)
}

// Priority is a move's bits in the ranking. Moves compare by their bits as a number, so a higher bit beats any
// combination of lower ones, and a move that sets two bits beats a move with only the higher of them. The bits are
// the whole policy: giving two bits the same value merges them, so that the later keys decide between their moves.
type Priority uint8

// The bits, from least to most significant.
const (
	// PriorityCost: moves made to save cost or to place pending pods at the lowest cost.
	PriorityCost Priority = 1 << iota
	// PriorityDrift: drift moves.
	PriorityDrift
	// PriorityStaticDrift: static drift moves.
	PriorityStaticDrift
	// PriorityRepair: repair moves.
	PriorityRepair
)

// Rank returns moves in the order the executor tries them:
//
//  1. by priority bits, higher first;
//  2. then moves that place pending pods;
//  3. then by savings, highest first, whichever method made the move, so a small move with a high Balanced score
//     can't block a much larger one it conflicts with;
//  4. then by the score from generation (highest first), disruption cost (lowest first) and ID.
func Rank(moves []*Move) []*Move {
	out := append([]*Move(nil), moves...)
	savings := make(map[*Move]float64, len(out))
	for _, m := range out {
		savings[m] = m.Savings()
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Facts.Priority != b.Facts.Priority {
			return a.Facts.Priority > b.Facts.Priority
		}
		if a.placesPendingPods() != b.placesPendingPods() {
			return a.placesPendingPods()
		}
		if savings[a] != savings[b] {
			return savings[a] > savings[b]
		}
		if a.Score != b.Score {
			return a.Score > b.Score
		}
		if a.disruptionCost() != b.disruptionCost() {
			return a.disruptionCost() < b.disruptionCost()
		}
		return a.ID.String() < b.ID.String()
	})
	return out
}

// placesPendingPods reports whether the move binds at least one pending pod.
func (m *Move) placesPendingPods() bool {
	return lo.ContainsBy(m.Actions, func(a Action) bool { return a.Kind == BindPod && a.Pending })
}

// disruptionCost sums the sources' RescheduleDisruptionCost.
func (m *Move) disruptionCost() float64 {
	return lo.SumBy(m.Sources(), func(c *Candidate) float64 { return c.RescheduleDisruptionCost })
}

// ranking is, in an executor, each move's position in the order it ranked them (rank), each plan's below every earlier
// plan's, and the moves that will ask for admission and haven't been admitted yet (awaiting). What a counted rule has
// left goes to awaiting moves by priority bits, then rank (ahead). The executor's lock guards it.
type ranking struct {
	rank     map[*Move]int
	next     int
	awaiting map[*Move]bool
}

func newRanking() ranking { return ranking{rank: map[*Move]int{}, awaiting: map[*Move]bool{}} }

// rankedPlan is a plan the executor has ranked and not yet run.
type rankedPlan struct {
	e       *Executor
	ordered []*Move
}

// ranked ranks a plan's moves, so that they get what the counted rules have left ahead of the plans ranked after it.
func (e *Executor) ranked(moves []*Move) rankedPlan {
	ordered := Rank(moves)
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, m := range ordered {
		e.ranking.rank[m] = e.ranking.next
		e.ranking.next++
		if rechecked(m) {
			e.ranking.awaiting[m] = true
		}
	}
	return rankedPlan{e: e, ordered: ordered}
}

// admittedLocked records, under the executor's lock, that m no longer awaits admission: the moves after it may get
// what it was ahead for.
func (e *Executor) admittedLocked(m *Move) {
	if e.ranking.awaiting[m] {
		delete(e.ranking.awaiting, m)
		e.cond.Broadcast()
	}
}

// stopAwaiting records that m no longer awaits admission, and forgets its rank: it was admitted, deferred or gave up.
func (e *Executor) stopAwaiting(m *Move) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.ranking.rank, m)
	e.admittedLocked(m)
}

// aheadOf are the moves ahead of m that still await admission.
func (e *Executor) aheadOf(m *Move) []*Move {
	var out []*Move
	for other := range e.ranking.awaiting {
		if e.ahead(other, m) {
			out = append(out, other)
		}
	}
	return out
}

// moveDependencies are, for each move in rank order, the higher-ranked moves it waits for (waitFor) and those of them it
// conflicts with (conflictsWith), and whether it shares a node or pod with a move of an earlier plan (blocked).
type moveDependencies struct {
	waitFor, conflictsWith [][]int
	blocked                []bool
}

// dependencies computes the moves' dependencies from their footprints as planned, before anything runs: running a
// move adds the destinations it claims to its footprint.
func dependencies(ordered []*Move, earlier []Footprint) moveDependencies {
	d := moveDependencies{waitFor: make([][]int, len(ordered)), conflictsWith: make([][]int, len(ordered)), blocked: make([]bool, len(ordered))}
	footprints := lo.Map(ordered, func(m *Move, _ int) Footprint { return m.Footprint() })
	for i, f := range footprints {
		d.blocked[i] = lo.SomeBy(earlier, func(b Footprint) bool { return b.sharesNodesOrPods(f) })
		for j, prev := range footprints[:i] {
			if prev.overlaps(f) {
				d.waitFor[i] = append(d.waitFor[i], j)
			}
			if prev.sharesNodesOrPods(f) {
				d.conflictsWith[i] = append(d.conflictsWith[i], j)
			}
		}
	}
	return d
}

// deferred reports whether move i is deferred, once the higher-ranked moves it waits for are done: it shares a node or
// pod with a move of an earlier plan, or with a higher-ranked move that started or failed. One that shares them only
// with moves a check stopped is still tried: it is the stopped move's fallback.
func (d moveDependencies) deferred(i int, errs []error, deferred []bool) bool {
	return d.blocked[i] || lo.SomeBy(d.conflictsWith[i], func(j int) bool { return !deferred[j] && !IsStop(errs[j]) })
}

// ahead reports whether a gets budget before b: it has the higher priority bits, or the same bits and the higher rank.
// So a move's priority decides first across plans as within one.
func (e *Executor) ahead(a, b *Move) bool {
	if a.Facts.Priority != b.Facts.Priority {
		return a.Facts.Priority > b.Facts.Priority
	}
	return e.ranking.rank[a] < e.ranking.rank[b]
}

// SameAs reports whether o makes the same changes as m, whichever method made each: the same sources, the same
// launches (NodePool, requirements and instance types) and refills, terminate-first or not, and the same pods bound
// and unbound to the same nodes.
func (m *Move) SameAs(o *Move) bool {
	return m.changes() == o.changes()
}

// changes describes the changes a move makes, for SameAs: its sources and pod actions sorted, its launches in order
// (a pod's new node is its launch's index).
func (m *Move) changes() string {
	sources := lo.Map(m.Sources(), func(c *Candidate, _ int) string { return c.Key() })
	launches := lo.Map(m.Launches(), func(l *Launch, _ int) string {
		its := lo.Map(l.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
		slices.Sort(its)
		return l.NodePoolName + "{" + l.Requirements.String() + "}" + strings.Join(its, ",")
	})
	var pods []string
	for _, a := range m.Actions {
		if a.Pod != nil {
			pods = append(pods, string(a.Kind)+":"+string(a.Pod.UID)+">"+a.Node)
		}
	}
	slices.Sort(sources)
	slices.Sort(pods)
	return fmt.Sprintf("%v|%v|%d|%s|%v", sources, launches, len(m.Refills), m.TerminateFirst, pods)
}

// dedupe drops from each plan, in order, the moves identical to a move a plan before it kept (Move.SameAs), so the
// first method to make a move makes it, and its label and planning metrics count it once. It then publishes what
// each plan held back for the moves it kept and for the moves it judged but didn't take.
func dedupe(ctx context.Context, plans []*Plan) {
	var kept []*Move
	for _, p := range plans {
		if p == nil {
			continue
		}
		dropped := map[*Move]bool{}
		p.moves = lo.Filter(p.moves, func(m *Move, _ int) bool {
			if first, ok := lo.Find(kept, m.SameAs); ok {
				log.FromContext(ctx).V(1).Info("dropping a move identical to one an earlier method made", "move", m.String(), "kept", first.String())
				dropped[m] = true
				return false
			}
			return true
		})
		kept = append(kept, p.moves...)
		for _, h := range p.held {
			if !dropped[h.move] {
				h.publish()
			}
		}
		p.held, p.holding = nil, false
	}
}
