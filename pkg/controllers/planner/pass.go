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
	"sync"
	"time"

	"strings"

	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"

	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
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
	return &Pass{reader: reader, planning: reader.Planning(recorder), recorder: recorder, memory: memory, listings: map[Class]*classListing{}}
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
func (ps *Pass) stopped(f Facts) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.stoppedIn = append(ps.stoppedIn, f.Metric)
	countf("generation-stopped-in/%s", f.Metric)
	ConsolidationTimeoutsTotal.Inc(map[string]string{ConsolidationTypeLabel: f.Metric})
}

// Generate runs one method: it lists the candidates of the method's class, leaves out the sources of the moves
// before (planned earlier in the pass) and the nodes the method doesn't take, and has the method generate against the
// budget the moves before leave. A Search method that found nothing and whose cluster hasn't changed since, or that
// the time budget ran out before, doesn't generate.
func (ps *Pass) Generate(ctx context.Context, m Method, before []*Move) (*Plan, error) {
	facts := m.Facts()
	defer metrics.Measure(EvaluationDurationSeconds, map[string]string{metrics.ReasonLabel: strings.ToLower(string(facts.Reason)),
		ConsolidationTypeLabel: facts.Metric})()
	p := &Plan{pass: ps, method: m, facts: facts, state: ps.memory.state(m), swept: true}
	if facts.Search {
		at := ps.reader.Cluster.ConsolidationState()
		if p.state.idle && p.state.idleAt.Equal(at) {
			return p, nil
		}
		p.state.idle = false
		if ps.outOfTime() {
			ps.mu.Lock()
			ps.notReached = append(ps.notReached, facts.Metric)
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
	if err := m.Generate(ctx, p, candidates); err != nil {
		return p, fmt.Errorf("generating %s moves, %w", facts.Reason, err)
	}
	p.finish()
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

// planningBudgets are the budgets for the method's budget reason, publishing a NodePoolBlockedForDisruptionReason
// event for each NodePool with nodes whose budget allows no disruption.
func (ps *Pass) planningBudgets(ctx context.Context, f Facts) (Budgets, error) {
	pools, err := ps.reader.PoolBudgets(ctx, f.Budget())
	if err != nil {
		return nil, fmt.Errorf("building disruption budgets, %w", err)
	}
	for name, b := range pools {
		labels := map[string]string{metrics.NodePoolLabel: name, metrics.ReasonLabel: strings.ToLower(string(f.Budget()))}
		NodePoolAllowedDisruptions.Set(float64(b.Allowed), labels)
		NodePoolNodesConsumingBudgets.Set(float64(b.Busy), labels)
		if b.Nodes != 0 && b.Allowed == 0 {
			ps.recorder.Publish(disruptionevents.NodePoolBlockedForDisruptionReason(b.NodePool, f.Budget()))
		}
	}
	return lo.MapValues(pools, func(b PoolBudget, _ string) int { return b.Left() }), nil
}
