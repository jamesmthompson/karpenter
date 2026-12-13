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

	"github.com/google/uuid"
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/log"

	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
)

// Executor carries out plans: it ranks a plan's moves (Rank), tries them in that order, runs each move's checks before
// step 1, and has Steps carry out the move. It is the executor's guarantees between moves:
//
//   - Moves run in parallel unless their footprints overlap: they share a node or pod, or both recheck the same
//     NodePool's limits.
//   - Budgets, and every counted rule, are counted, not held: a move starts only if the budget left after executing
//     moves and higher-ranked waiting moves covers it (countedAdmission).
//   - A move that shares a node or pod with one that started or failed earlier in the pass waits for the next pass.
//   - A destinations check claims its existing nodes under the executor's lock (destinationClaims), so two moves never
//     count the same free capacity.
//   - Each move waits its method's delay from generation, holding its budget.
//   - A rule that moves running together could break holds them before the step it guards (ruleStates): the
//     PodDisruptionBudgets' drains before step 2 (blocked.go).
//
// One Executor is shared by the disruption controller and the provisioner: a move waits until it can be admitted
// alongside every move executing now, whichever copy planned it.
type Executor struct {
	steps *Steps
	base  *Reader

	mu       sync.Mutex
	cond     *sync.Cond
	inflight map[uuid.UUID]*Move
	// ranking is the order of the moves ranked and not yet admitted, across plans (order.go).
	ranking ranking
	// rules are what the rules that hold executing moves to them keep (ruleStates), in order.
	rules []any
}

// NewExecutor returns an executor whose checks read with c, and whose moves steps carries out.
func NewExecutor(c Clients, steps *Steps) *Executor {
	e := &Executor{steps: steps, inflight: map[uuid.UUID]*Move{}, ranking: newRanking()}
	e.cond = sync.NewCond(&e.mu)
	e.rules = lo.Map(ruleStates, func(state func(*Executor) any, _ int) any { return state(e) })
	steps.exec = e
	e.base = NewReader(c, steps, e)
	return e
}

// Reader reads as the executor's checks do: through its claims, counting what its moves launched.
func (e *Executor) Reader() *Reader { return e.base }

// Steps carries out the executor's moves.
func (e *Executor) Steps() *Steps { return e.steps }

// Result is what became of each move of a plan.
type Result struct {
	// Started moves passed their checks and completed step 1. Steps 2 and 3 run asynchronously.
	Started []*Move
	// Stopped moves failed a check before step 1. They wrote nothing.
	Stopped map[*Move]error
	// Deferred moves shared a node or pod with a move that started or failed earlier in the pass. They were planned
	// against a cluster that move changes, so they are left for the next pass.
	Deferred []*Move
	// Failed moves hit an error other than a check's. They may have written something.
	Failed map[*Move]error
}

// merge returns the results of both plans.
func (r Result) merge(o Result) Result {
	return Result{Started: append(append([]*Move(nil), r.Started...), o.Started...),
		Deferred: append(append([]*Move(nil), r.Deferred...), o.Deferred...),
		Stopped:  lo.Assign(r.Stopped, o.Stopped), Failed: lo.Assign(r.Failed, o.Failed)}
}

func (r Result) String() string {
	return fmt.Sprintf("started=%d stopped=%d deferred=%d failed=%d", len(r.Started), len(r.Stopped), len(r.Deferred), len(r.Failed))
}

// Execute ranks a plan and executes it (Ranked.Execute).
func (e *Executor) Execute(ctx context.Context, moves []*Move, earlier ...Footprint) Result {
	return e.ranked(moves).execute(ctx, earlier...)
}

// execute walks the plan in rank order:
//
//   - A move with no delay runs as soon as the higher-ranked moves it can't run alongside have finished.
//   - A move with a delay waits until its delay has passed since it was generated, then runs its first check. A
//     higher-ranked move that is still waiting holds back every lower-ranked move that conflicts with it.
//   - A move that shares a node or pod with a higher-ranked move that started or failed is deferred. One that shares
//     a node or pod only with moves a check stopped is still tried: it is the stopped move's fallback.
//
// earlier are the footprints of moves of plans executed before this one, which may still be executing: a move that
// shares a node or pod with any of them is deferred.
func (r rankedPlan) execute(ctx context.Context, earlier ...Footprint) Result {
	deps := dependencies(r.ordered, earlier)
	errs, deferred := r.e.runAll(ctx, r.ordered, deps)
	return r.e.result(ctx, r.ordered, errs, deferred)
}

// runAll runs every move in its own goroutine, and returns each move's error and whether it was deferred.
func (e *Executor) runAll(ctx context.Context, ordered []*Move, deps moveDependencies) ([]error, []bool) {
	errs, deferred := make([]error, len(ordered)), make([]bool, len(ordered))
	done := lo.Times(len(ordered), func(int) chan struct{} { return make(chan struct{}) })
	var wg sync.WaitGroup
	for i, m := range ordered {
		wg.Go(func() {
			defer close(done[i])
			defer e.stopAwaiting(m)
			for _, j := range deps.waitFor[i] {
				<-done[j]
			}
			if deps.deferred(i, errs, deferred) {
				deferred[i] = true
				return
			}
			if m.Facts.Delay > 0 {
				if err := e.waitDelay(ctx, m); err != nil {
					errs[i] = err
					return
				}
			}
			errs[i] = e.run(ctx, m)
		})
	}
	wg.Wait()
	return errs, deferred
}

// result sorts the moves by what became of them, and logs and reports the stopped ones.
func (e *Executor) result(ctx context.Context, ordered []*Move, errs []error, deferred []bool) Result {
	out := Result{Stopped: map[*Move]error{}, Failed: map[*Move]error{}}
	for i, m := range ordered {
		switch {
		case deferred[i]:
			out.Deferred = append(out.Deferred, m)
			log.FromContext(ctx).V(1).Info("deferring move to the next pass, it conflicts with a move that started", "move", m.String())
		case errs[i] == nil:
			out.Started = append(out.Started, m)
		case IsStop(errs[i]):
			out.Stopped[m] = errs[i]
			log.FromContext(ctx).Info("planner move stopped, a check failed", "move", m.String(), "check", StoppedBy(errs[i]), "reason", errs[i].Error())
			// The move wrote nothing, but it is reported, and its sources yield the next pass to the other candidates.
			e.steps.checkStopped(ctx, m, errs[i], m.Sources())
		default:
			out.Failed[m] = errs[i]
		}
	}
	return out
}

// run executes a move's step 1, after its checks, and hands steps 2 and 3 to Steps. A move with no check before step 1
// (provisioning) acts at once, as provisioning does: it waits for nothing.
func (e *Executor) run(ctx context.Context, m *Move) error {
	if !rechecked(m) {
		return e.steps.Start(ctx, m, e)
	}
	if err := e.admit(ctx, m); err != nil {
		return err
	}
	defer e.release(m)
	if err := RunChecks(ctx, e.base, m, Step1); err != nil {
		return err
	}
	return e.steps.Start(ctx, m, e)
}

// withLock runs f under the executor's lock, which other moves' goroutines hold while they read an executing move's
// footprint. With no executor it runs f.
func (e *Executor) withLock(f func()) {
	if e == nil {
		f()
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	f()
}

// admit blocks until m can run alongside the moves executing now, then records it as executing: no executing move's
// footprint overlaps it, and every rule admits it to step 1 (admitter: the counted rules). The wait ends when ctx does;
// a move admit returns an error for holds nothing.
func (e *Executor) admit(ctx context.Context, m *Move) (err error) {
	stop := context.AfterFunc(ctx, func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.cond.Broadcast()
	})
	defer stop()
	defer func() {
		if err != nil {
			e.stopAwaiting(m)
		}
	}()
	for {
		decisions, err := e.admissions(ctx, m, Step1)
		if err != nil {
			return err
		}
		e.mu.Lock()
		if !e.overlapsInflight(m) && decide(decisions) {
			e.inflight[m.ID] = m
			e.admittedLocked(m)
			e.mu.Unlock()
			return nil
		}
		if err := ctx.Err(); err != nil {
			e.mu.Unlock()
			return fmt.Errorf("interrupted while awaiting admission, %w", err)
		}
		e.cond.Wait()
		e.mu.Unlock()
	}
}

func (e *Executor) release(m *Move) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.inflight, m.ID)
	e.endedLocked(m, Step1)
	e.cond.Broadcast()
}

// ruleStates make what each rule that holds the moves executing together to it keeps in an executor, in order: the
// counted rules' admission to step 1 (counts.go), the NodeClaims the moves launched until cluster state counts them
// (limits.go), the destinations checks' claims (destinations.go) and the drains under PodDisruptionBudgets (blocked.go). A state may admit moves to a step (admitter) and be told when a move
// is done with one (ender); the rule's own file says what it keeps and why.
var ruleStates = []func(*Executor) any{newCountedAdmission, newLaunchedClaims, newDestinationClaims, newPDBDrains}

// admitter holds moves to a rule before a step.
type admitter interface {
	// admit reads what deciding whether m may take step s now needs, outside the executor's lock (it may call the API
	// server), and returns the decision; nil admits m.
	admit(ctx context.Context, m *Move, s Step) (admission, error)
}

// admission is one rule's decision on admitting a move to a step, made under the executor's lock: whether it admits
// the move now, and what the move then holds (nil: nothing). A move holds only once every rule admits it.
type admission func() (ok bool, hold func())

// refused is an admission that doesn't admit the move now.
func refused() (bool, func()) { return false, nil }

// creator is told the NodeClaims a move just created, by name ("" for one that failed).
type creator interface {
	created(names []string, ncs []*pscheduling.NodeClaim)
}

// created tells the rules the NodeClaims a move just created. With no executor, it does nothing.
func (e *Executor) created(names []string, ncs []*pscheduling.NodeClaim) {
	if e == nil {
		return
	}
	for _, r := range e.rules {
		if c, ok := r.(creator); ok {
			c.created(names, ncs)
		}
	}
}

// ender is told, under the executor's lock, that a move is done with a step: step 1 started or failed, or the move's
// drain ended or the move stopped (step 2).
type ender interface {
	ended(m *Move, s Step)
}

// admissions are every rule's decisions on admitting m to step s.
func (e *Executor) admissions(ctx context.Context, m *Move, s Step) ([]admission, error) {
	var out []admission
	for _, r := range e.rules {
		a, ok := r.(admitter)
		if !ok {
			continue
		}
		d, err := a.admit(ctx, m, s)
		if err != nil {
			return nil, err
		}
		if d != nil {
			out = append(out, d)
		}
	}
	return out, nil
}

// decide runs the decisions under the executor's lock, and if every one admits the move, what it then holds.
func decide(decisions []admission) bool {
	holds := make([]func(), 0, len(decisions))
	for _, d := range decisions {
		ok, hold := d()
		if !ok {
			return false
		}
		if hold != nil {
			holds = append(holds, hold)
		}
	}
	for _, hold := range holds {
		hold()
	}
	return true
}

// admitted reports whether every rule admits m to step s now, and if so records what it holds. It doesn't wait: the
// steps poll it before step 2. With no executor, every move is admitted.
func (e *Executor) admitted(ctx context.Context, m *Move, s Step) (bool, error) {
	if e == nil {
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		return false, fmt.Errorf("interrupted while awaiting admission to %s, %w", s, err)
	}
	decisions, err := e.admissions(ctx, m, s)
	if err != nil {
		return false, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return decide(decisions), nil
}

// ended tells the rules that m is done with step s. With no executor, it does nothing.
func (e *Executor) ended(m *Move, s Step) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.endedLocked(m, s)
}

// stateOf is the state of type T an executor's rules keep (ruleStates), or T's zero value with no executor.
func stateOf[T any](e *Executor) T {
	var zero T
	if e == nil {
		return zero
	}
	for _, r := range e.rules {
		if t, ok := r.(T); ok {
			return t
		}
	}
	return zero
}

func (e *Executor) endedLocked(m *Move, s Step) {
	for _, r := range e.rules {
		if en, ok := r.(ender); ok {
			en.ended(m, s)
		}
	}
}

func (e *Executor) overlapsInflight(m *Move) bool {
	for id, other := range e.inflight {
		if id != m.ID && other.Footprint().overlaps(m.Footprint()) {
			return true
		}
	}
	return false
}
