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
	"iter"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/metrics"
)

// Plan is what one method generates in a pass: the moves it adds, against the budget the pass leaves it. Its methods
// are all a method calls to plan; each runs the rules that apply to every move, so a method writes none of them.
type Plan struct {
	pass   *Pass
	method Method
	facts  Facts
	state  *methodState
	// counts are what each counted rule (countedRules, in order) has left for the plan (countedMoveRule).
	counts []tally
	// totals are the Balanced NodePools' totals, read once for the plan (balancedRule).
	totals map[string]nodePoolTotals
	moves  []*Move
	// refused: a rule refused a source for what the moves in flight take together (Allows, Covered or Add: the
	// budget), so finding nothing doesn't mean there is nothing.
	refused bool
	// interrupted: the time budget ran out during a simulation, so Each stops before the item it was on.
	interrupted bool
	// swept: the method's search reached the end, so finding nothing means there is nothing. A method that doesn't use
	// Each and isn't stopped searched everything.
	swept bool
	// stopped: the method saw the time budget run out (OutOfTime, Each), so it stopped partway.
	stopped bool
	// resumeAt is the state of the method's search (Resume), kept as where the next pass resumes if it stops.
	resumeAt func() any
	// holding: the plan holds back what Add publishes and counts (held), until the pass knows which moves it keeps
	// (Pass.dedupe). The second round's plans hold, since their methods plan independently.
	holding bool
	held    []heldPublication
	// rejected is what the Balanced rule would publish for the last move Takes judged that it rejected
	// (PublishRejected).
	rejected *heldPublication
}

// heldPublication is what Add publishes and counts for a move, held back while the plan is holding.
type heldPublication struct {
	move    *Move
	publish func()
}

// publish publishes and counts what f does for m now, or holds it back while the plan is holding.
func (p *Plan) publish(m *Move, f func()) {
	if p.holding {
		p.held = append(p.held, heldPublication{move: m, publish: f})
		return
	}
	f()
}

// Moves are the moves the plan took, in order.
func (p *Plan) Moves() []*Move { return p.moves }

// Reader reads the cluster as checks read it: NodePools, budgets, totals.
func (p *Plan) Reader() *Reader { return p.pass.reader }

// OutOfTime reports whether the pass's time budget is spent; only a Search method has one. Once it reports true, the
// method has stopped partway: the pass records it, the method can't count as having found nothing, it generates first
// next pass, and the state of its search (Resume) is where the next pass resumes. A method that sees true returns.
func (p *Plan) OutOfTime() bool {
	if !p.facts.Search || !p.pass.outOfTime() {
		return false
	}
	p.stop()
	return true
}

// stop records that the time budget stopped the method partway, once.
func (p *Plan) stop() {
	if p.stopped {
		return
	}
	p.stopped, p.swept = true, false
	p.pass.stopped(p)
}

// Allows reports whether the plan could take a move that removes sources: every rule that judges deleting them before
// a simulation passes (moveRule.allows: the budget left in the pass, Balanced), and the method's own checks pass on
// deleting them. A method calls it before simulating, to skip a simulation.
func (p *Plan) Allows(ctx context.Context, sources ...*Candidate) bool {
	m := p.own(Delete(sources...))
	for _, r := range moveRules {
		if r.allows != nil && r.applies(m) && !r.allows(ctx, p, m) {
			return false
		}
	}
	return p.ownChecksPass(ctx, m, true)
}

// Add takes a move into the plan if it passes what planning applies of the rules it is held to (moveRule.judge: the
// budget left in the pass covers its sources, its launches are within their cap and their NodePools' limits, the
// Balanced rule approves it) and its method's checks. It sets the move's facts, has the rules record it
// (moveRule.took: the budget is charged, Balanced publishes), and reports whether the plan took the move. The
// sources, destinations and empty checks run only before the steps: the move was just planned from the sources and
// the simulation.
func (p *Plan) Add(ctx context.Context, m *Move) bool {
	if !p.judge(ctx, m, true) {
		return false
	}
	for _, r := range moveRules {
		if r.took != nil && r.applies(m) {
			r.took(p, m)
		}
	}
	p.moves = append(p.moves, m)
	return true
}

// Takes reports whether Add would take the move now, by the same checks, publishing and charging nothing. A search
// that compares moves before it chooses one (multi-node consolidation's) calls it, then adds the one it chooses.
func (p *Plan) Takes(ctx context.Context, m *Move) bool { return p.judge(ctx, m, false) }

// PublishRejected publishes, once, what Add would have published for the last move Takes judged that the Balanced
// rule rejected: its counts and scores (ConsolidationMovesTotal with decision "rejected", the score histogram), and no
// rejection event. A search that compared moves with Takes and chose none calls it, as upstream's multi-node
// consolidation published its last rejected command (EmitMultiNodeEvents), not one per command it tried.
func (p *Plan) PublishRejected() {
	if r := p.rejected; r != nil {
		p.rejected = nil
		p.publish(r.move, r.publish)
	}
}

// judge runs what Add runs on m, publishing what the rules find if publish.
func (p *Plan) judge(ctx context.Context, m *Move, publish bool) bool {
	p.own(m)
	m.CreatedAt = p.pass.reader.Clock.Now()
	for _, r := range moveRules {
		if r.judge != nil && r.applies(m) && !r.judge(ctx, p, m, publish) {
			return false
		}
	}
	return p.ownChecksPass(ctx, m, publish)
}

// Errored logs an error the method goes on past, such as a failed simulation of one of the options it tries, and
// counts it in GenerationErrorsTotal. An error the method returns instead ends the pass's round.
func (p *Plan) Errored(ctx context.Context, err error, msg string, keysAndValues ...any) {
	log.FromContext(ctx).Error(err, msg, keysAndValues...)
	disruptionmetrics.GenerationErrorsTotal.Inc(map[string]string{metrics.ReasonLabel: strings.ToLower(string(p.facts.Reason)), disruptionmetrics.ConsolidationTypeLabel: p.facts.Metric})
}

// Resume returns the state of a search over items that isn't a loop over them (a loop uses Each): where the time
// budget stopped the method's last search, if it was over the same items, or start. The method keeps its progress in
// the state it points to; if this pass stops (OutOfTime), the framework keeps the state then as where the next pass
// resumes, and otherwise forgets it.
func Resume[T any, K Keyed](p *Plan, over []K, start T) *T {
	key := strings.Join(lo.Map(over, func(k K, _ int) string { return k.Key() }), ",")
	state := &start
	if r, ok := p.state.resume.(searchResume); ok && r.key == key {
		if v, ok := r.state.(T); ok {
			state = &v
		}
	}
	p.state.resume = nil
	p.resumeAt = func() any { return searchResume{key: key, state: *state} }
	return state
}

// searchResume is where a search that isn't a loop resumes (Resume).
type searchResume struct {
	key   string
	state any
}

// keepResume keeps the state of the method's search as where the next pass resumes, if the time budget stopped it.
func (p *Plan) keepResume() {
	if p.stopped && p.resumeAt != nil {
		p.state.resume = p.resumeAt()
	}
}

// EachOption changes how Each iterates.
type EachOption func(*eachOptions)

type eachOptions struct{ atMost int }

// AtMost stops Each after n items; the next pass resumes after the last.
func AtMost(n int) EachOption { return func(o *eachOptions) { o.atMost = n } }

// Keyed is what Each and Resume search over: something with a name that stays the same from pass to pass, such as a
// Candidate.
type Keyed interface{ Key() string }

// Each iterates items from where the method's last pass stopped, through the end and round to the start. It stops when
// the pass's time budget runs out, before the item it stops at, or after AtMost(n) items, recording where the next pass
// starts. A loop that breaks starts over next pass. A search covers the items once all of them were reached since the
// cluster last changed, over as many passes as it takes; only then can the method have found nothing.
func Each[T Keyed](p *Plan, items []T, opts ...EachOption) iter.Seq[T] {
	key := T.Key
	o := eachOptions{}
	for _, opt := range opts {
		opt(&o)
	}
	return func(yield func(T) bool) {
		st := p.state
		start := 0
		if k, ok := st.resume.(eachResume); ok {
			start = max(lo.IndexOf(lo.Map(items, func(it T, _ int) string { return key(it) }), string(k)), 0)
		}
		st.resume = nil
		// A Search method's sweep spans passes (Pass.Generate starts it); any other method's is this pass.
		seen := st.seen
		if !p.facts.Search || seen == nil {
			seen = sets.New[string]()
		}
		defer func() {
			p.swept = lo.EveryBy(items, func(it T) bool { return seen.Has(key(it)) })
		}()
		for n := range len(items) {
			it := items[(start+n)%len(items)]
			if p.OutOfTime() {
				st.resume = eachResume(key(it))
				return
			}
			if o.atMost > 0 && n == o.atMost {
				st.resume = eachResume(key(it))
				return
			}
			if !yield(it) {
				return
			}
			if p.interrupted {
				st.resume = eachResume(key(it))
				p.stop()
				return
			}
			seen.Insert(key(it))
		}
	}
}

// eachResume is the key of the item Each starts at next.
type eachResume string

// own makes a move the plan's method's.
func (p *Plan) own(m *Move) *Move {
	if m.ID == uuid.Nil {
		m.ID = uuid.New()
	}
	m.Facts, m.method = p.facts, p.method
	return m
}

// finish records in the method's state what the plan found: a Search method that reached the end of its search, was
// never refused for budget and added no move found nothing, and skips generating until the cluster changes.
func (p *Plan) finish() {
	if !p.facts.Search {
		return
	}
	st := p.state
	if p.refused || len(p.moves) > 0 {
		st.clean = false
		return
	}
	if p.swept && st.clean {
		st.idle, st.idleAt = true, st.sweepAt
	}
}

// methodState is what the planner keeps about a method between passes.
// How far the time budget left a method behind (methodState.behind).
const (
	behindStopped    = 1
	behindNotReached = 2
)

type methodState struct {
	// resume is where the last pass stopped: an eachResume, a searchResume, or nil.
	resume any
	// A sweep is a search over the method's items since the cluster's consolidation state was sweepAt; seen are the
	// items it reached, and clean says no pass in it was refused for budget or added a move.
	sweepAt time.Time
	seen    sets.Set[string]
	clean   bool
	// idle: the method found nothing at consolidation state idleAt, and skips generating until it changes.
	idle   bool
	idleAt time.Time
	// behind is how far the time budget left the method behind the last time it was to generate: behindNotReached,
	// behindStopped, or 0 if it ran to its end. Generating one after another, the methods furthest behind go first.
	behind int
}

// startSweep starts a new sweep unless one is going on with the cluster unchanged and nothing found.
func (st *methodState) startSweep(at time.Time) {
	if st.seen != nil && st.clean && st.sweepAt.Equal(at) {
		return
	}
	st.sweepAt, st.seen, st.clean = at, sets.New[string](), true
}
