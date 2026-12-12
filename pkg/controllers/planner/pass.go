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
	"time"

	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
)

// Memory is what the planner keeps about each method between passes: where its search stopped, and whether it found
// nothing. Methods are compared by identity, so a method is a pointer.
type Memory struct {
	mu     sync.Mutex
	states map[Method]*methodState
}

func NewMemory() *Memory { return &Memory{states: map[Method]*methodState{}} }

func (mem *Memory) state(m Method) *methodState {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	if mem.states[m] == nil {
		mem.states[m] = &methodState{}
	}
	return mem.states[m]
}

// FoundNothing reports whether m found nothing at the cluster's consolidation state at, so that a pass skips it until
// the state changes.
func (mem *Memory) FoundNothing(m Method, at time.Time) bool {
	st := mem.state(m)
	return st.idle && st.idleAt.Equal(at)
}

// Pass is one run of the disruption controller's planning: the methods' plans, the candidates of each class listed
// once, and the time budget the Search methods share.
type Pass struct {
	// reader reads as checks do; planning publishes what candidacy finds.
	reader, planning *Reader
	recorder         events.Recorder
	memory           *Memory

	mu       sync.Mutex
	deadline time.Time
	listings map[Class]*classListing
	// pools are each budget reason's NodePool budgets, read once in the pass: before the first round executes, so
	// cluster state doesn't count the first round's sources as disrupting when the second round charges them again.
	pools map[v1.DisruptionReason]map[string]PoolBudget
	// stoppedIn are the Search methods (Facts.Metric) the time budget stopped partway, and notReached those it ran
	// out before, in order.
	stoppedIn, notReached []string
}

type classListing struct {
	once       sync.Once
	candidates []*Candidate
	err        error
}

// NewPass starts a pass. reader reads as checks do; recorder publishes planning's events.
func NewPass(reader *Reader, recorder events.Recorder, memory *Memory) *Pass {
	return &Pass{reader: reader, planning: reader.Planning(recorder), recorder: recorder, memory: memory, listings: map[Class]*classListing{},
		pools: map[v1.DisruptionReason]map[string]PoolBudget{}}
}

// StartTimeBudget starts the time budget the Search methods share: they generate for at most d from now, on the
// reader's clock.
func (ps *Pass) StartTimeBudget(d time.Duration) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.deadline = ps.reader.Clock.Now().Add(d)
}

func (ps *Pass) timeBudgetDeadline() time.Time {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.deadline
}

func (ps *Pass) outOfTime() bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return !ps.deadline.IsZero() && !ps.reader.Clock.Now().Before(ps.deadline)
}

// StoppedIn are the Search methods the time budget stopped partway; NotReached are those it ran out before.
func (ps *Pass) StoppedIn() []string {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return append([]string(nil), ps.stoppedIn...)
}
func (ps *Pass) NotReached() []string {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return append([]string(nil), ps.notReached...)
}

// stopped records that the time budget stopped a Search method partway, in the pass and in
// ConsolidationTimeoutsTotal.
func (ps *Pass) stopped(p *Plan) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	p.state.behind = behindStopped
	ps.stoppedIn = append(ps.stoppedIn, p.facts.Metric)
	countf("generation-stopped-in/%s", p.facts.Metric)
	disruptionmetrics.ConsolidationTimeoutsTotal.Inc(map[string]string{disruptionmetrics.ConsolidationTypeLabel: p.facts.Metric})
}

// Generate runs one method: it lists the candidates of the method's class, leaves out the sources of the moves
// before (planned earlier in the pass) and the nodes the method doesn't take, and has the method generate against the
// budget the moves before leave. A Search method that found nothing and whose cluster hasn't changed since, or that
// the time budget ran out before, doesn't generate.
func (ps *Pass) Generate(ctx context.Context, m Method, before []*Move) (*Plan, error) {
	return ps.generate(ctx, m, before, false)
}

// generate is Generate; a holding plan holds back what Add publishes and counts until Pass.dedupe.
func (ps *Pass) generate(ctx context.Context, m Method, before []*Move, holding bool) (*Plan, error) {
	facts := m.Facts()
	defer metrics.Measure(disruptionmetrics.EvaluationDurationSeconds, map[string]string{metrics.ReasonLabel: strings.ToLower(string(facts.Reason)),
		disruptionmetrics.ConsolidationTypeLabel: facts.Metric})()
	p := &Plan{pass: ps, method: m, facts: facts, state: ps.memory.state(m), swept: true, holding: holding}
	if facts.Search {
		at := ps.reader.Cluster.ConsolidationState()
		if p.state.idle && p.state.idleAt.Equal(at) {
			return p, nil
		}
		p.state.idle = false
		if ps.outOfTime() {
			ps.mu.Lock()
			ps.notReached = append(ps.notReached, facts.Metric)
			p.state.behind = behindNotReached
			countf("generation-not-reached/%s", facts.Metric)
			ps.mu.Unlock()
			return p, nil
		}
		p.state.startSweep(at)
	}
	budgets, err := ps.planningBudgets(ctx, facts)
	if err != nil {
		return p, err
	}
	planned := sets.New[string]()
	for _, b := range before {
		budgets.charge(b.Sources())
		planned.Insert(lo.Map(b.Sources(), func(c *Candidate, _ int) string { return c.Key() })...)
	}
	p.budgets = budgets
	// A Search method doesn't generate when no NodePool has budget left for it.
	if facts.Search && !lo.SomeBy(lo.Values(budgets), func(n int) bool { return n > 0 }) {
		countf("generation-skipped/%s", facts.Metric)
		return p, nil
	}
	all, err := ps.candidates(ctx, facts.Class)
	if err != nil {
		return p, err
	}
	candidates := lo.Filter(all, func(c *Candidate, _ int) bool {
		if planned.Has(c.Key()) {
			return false
		}
		ok, why := m.ShouldDisrupt(ctx, c)
		if !ok && why != "" && c.NodeClaim != nil {
			if facts.Class == Graceful {
				ps.recorder.Publish(disruptionevents.Unconsolidatable(c.Node, c.NodeClaim, why)...)
			} else {
				ps.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim, why)...)
			}
		}
		return ok
	})
	disruptionmetrics.EligibleNodes.Set(float64(len(candidates)), map[string]string{metrics.ReasonLabel: strings.ToLower(string(facts.Reason))})
	p.state.behind = 0
	if err := m.Generate(ctx, p, candidates); err != nil {
		return p, fmt.Errorf("generating %s moves, %w", facts.Reason, err)
	}
	// A method with no candidates isn't marked as having found nothing: a node that becomes its candidate without
	// changing the cluster's consolidation state (turning Consolidatable) is tried the next pass.
	if len(candidates) > 0 {
		p.finish()
	}
	return p, nil
}

// candidates are the candidates of a class, listed once in the pass by the first method that needs them. A listing
// decides only which moves are generated; their checks read the cluster afresh.
func (ps *Pass) candidates(ctx context.Context, class Class) ([]*Candidate, error) {
	ps.mu.Lock()
	l := ps.listings[class]
	if l == nil {
		l = &classListing{}
		ps.listings[class] = l
	}
	ps.mu.Unlock()
	l.once.Do(func() { l.candidates, l.err = ps.planning.Candidates(ctx, class) })
	return l.candidates, l.err
}

// planningBudgets are what the budgets for the method's budget reason have left. Each reason's are read once in the
// pass, publishing a NodePoolBlockedForDisruptionReason event for each NodePool with nodes whose budget allows no
// disruption.
func (ps *Pass) planningBudgets(ctx context.Context, f Facts) (Budgets, error) {
	ps.mu.Lock()
	pools, ok := ps.pools[f.Budget()]
	ps.mu.Unlock()
	if !ok {
		var err error
		if pools, err = ps.reader.PoolBudgets(ctx, f.Budget()); err != nil {
			return nil, fmt.Errorf("building disruption budgets, %w", err)
		}
		for name, b := range pools {
			labels := map[string]string{metrics.NodePoolLabel: name, metrics.ReasonLabel: strings.ToLower(string(f.Budget()))}
			disruptionmetrics.NodePoolAllowedDisruptions.Set(float64(b.Allowed), labels)
			disruptionmetrics.NodePoolNodesConsumingBudgets.Set(float64(b.Busy), labels)
			if b.Nodes != 0 && b.Allowed == 0 {
				ps.recorder.Publish(disruptionevents.NodePoolBlockedForDisruptionReason(b.NodePool, f.Budget()))
			}
		}
		ps.mu.Lock()
		ps.pools[f.Budget()] = pools
		ps.mu.Unlock()
	}
	return lo.MapValues(pools, func(b PoolBudget, _ string) int { return b.Left() }), nil
}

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
	// second round's budget and candidates) and footprints. So are the second round's budgets.
	before := lo.Map(first, func(m *Move, _ int) *Move { return &Move{Facts: m.Facts, Actions: slices.Clone(m.Actions)} })
	footprints := lo.Map(first, func(m *Move, _ int) Footprint { return m.Footprint() })
	for _, m := range rounds.Second {
		if _, err := ps.planningBudgets(ctx, m.Facts()); err != nil {
			return Result{}, err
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

// startTimeBudgetFor starts the Search methods' time budget as the first of them starts.
func (ps *Pass) startTimeBudgetFor(m Method, opts Options) {
	if !m.Facts().Search || opts.ConsolidationTimeBudget <= 0 {
		return
	}
	ps.mu.Lock()
	started := !ps.deadline.IsZero()
	ps.mu.Unlock()
	if !started {
		ps.StartTimeBudget(opts.ConsolidationTimeBudget)
	}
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

// log logs what the pass generated and what became of its moves.
func (ps *Pass) log(ctx context.Context, counts []string, moves int, res Result, start time.Time) {
	stoppedBy := map[string]int{}
	for _, err := range res.Stopped {
		stoppedBy[StoppedBy(err)]++
	}
	stoppedIn, notReached := ps.StoppedIn(), ps.NotReached()
	log.FromContext(ctx).Info("planner consolidation pass",
		"methods", counts,
		"generation-budget-hit", len(stoppedIn) > 0 || len(notReached) > 0,
		"generation-stopped-in", stoppedIn,
		"generation-not-reached", notReached,
		"moves", moves,
		"deferred", len(res.Deferred),
		"started", len(res.Started),
		"started-kinds", lo.CountValuesBy(res.Started, func(m *Move) string { return m.Facts.Metric + string(m.Facts.Reason) }),
		"stopped", len(res.Stopped),
		"stopped-by", stoppedBy,
		"failed", len(res.Failed),
		"duration-ms", ps.reader.Clock.Since(start).Milliseconds())
}
