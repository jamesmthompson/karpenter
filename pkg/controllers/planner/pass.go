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
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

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
	// counts are each counted rule's counts for each budget reason, read once in the pass (planningCount): before the
	// first round executes (moveRule.read), so cluster state doesn't count the first round's sources as disrupting when
	// the second round charges them again.
	counts map[string]tally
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
		counts: map[string]tally{}}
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
	// The rules start the plan against the moves before it; a rule may keep the method from generating (moveRule.start:
	// a Search method when no NodePool has budget left for it).
	for _, r := range moveRules {
		if r.start == nil {
			continue
		}
		generate, err := r.start(ctx, p, before)
		if err != nil {
			return p, err
		}
		if !generate {
			countf("generation-skipped/%s", facts.Metric)
			return p, nil
		}
	}
	planned := sets.New[string]()
	for _, b := range before {
		planned.Insert(lo.Map(b.Sources(), func(c *Candidate, _ int) string { return c.Key() })...)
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
		if !ok {
			p.Blocked(c, why)
		}
		return ok
	})
	disruptionmetrics.EligibleNodes.Set(float64(len(candidates)), map[string]string{metrics.ReasonLabel: strings.ToLower(string(facts.Reason))})
	p.state.behind = 0
	err = m.Generate(ctx, p, candidates)
	p.keepResume()
	if err != nil {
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
