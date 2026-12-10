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

package disruption

import (
	"context"
	"fmt"
	"maps"
	"sync"

	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Executor carries out moves (stages 3 and 4): it scores and orders a plan's moves, tries them in that order, and
// defers a move that shares a node or pod with a move that started. Before each of a move's steps it evaluates the
// move's predicate, and stops the move if the predicate is false.
//
// Moves run in parallel unless they share a node or pod, both recheck the same NodePool's limits, or a NodePool's
// disruption budget is used up. A NodePool's budget is a count, not a lock: the executor admits as many moves that
// remove nodes from a NodePool at once as its remaining budget allows, so every empty node's move can run together.
//
// One Executor is shared by the disruption controller and the provisioner. It tracks the moves that are executing, and
// a move waits until it can be admitted alongside them. That is how plans from different copies are merged: by taking
// their union at stage 4. Once a move's first two steps are done, its effect is visible in cluster state (sources
// marked deleting, nodes nominated), so later moves' predicates see it and the executor stops counting it.
//
// A move's footprint lists only the destinations known when it was planned, but its destinations check may place its
// pods on any node. So before step 1 the nodes a passing check placed pods on are claimed into the move's footprint,
// optimistically, under the executor's lock (claim).
type Executor struct {
	checks Checks

	mu       sync.Mutex
	cond     *sync.Cond
	inflight map[uuid.UUID]*Move
	// claims counts the claims made (claim), and claimedAt is the count at which each node was last claimed into an
	// executing move's footprint. claimedAt is cleared when no move is executing, since only executing moves check.
	claims    uint64
	claimedAt map[string]uint64
	// rank is each move's position in the order the executor ranked them: a round's moves in ExecutionOrder, each
	// round's below every earlier round's. awaiting are the moves that will ask for budget and haven't been admitted
	// yet. Budget goes to awaiting moves by priority vector, then rank (ahead).
	rank     map[*Move]int
	nextRank int
	awaiting map[*Move]bool
	// launched are the NodeClaims the executing moves created, by name, until cluster state counts their capacity
	// against their NodePools' limits (launchedUsage).
	launched map[string]launchedClaim
}

// launchedClaim is a NodeClaim a move created: its NodePool, the most it can add to the NodePool's usage (one node, and
// the largest capacity among its instance types, as the scheduler subtracts for a new NodeClaim).
type launchedClaim struct {
	pool  string
	usage corev1.ResourceList
}

// recordLaunched keeps the NodeClaims a move just created (step 2) until cluster state counts them, so that another
// move's limits check counts them too.
func (e *Executor) recordLaunched(names []string, ncs []*pscheduling.NodeClaim) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for i, name := range names {
		if name == "" {
			continue
		}
		usage := resources.MaxResources(lo.Map(ncs[i].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) corev1.ResourceList { return it.Capacity })...)
		usage[resources.Node] = resource.MustParse("1")
		e.launched[name] = launchedClaim{pool: ncs[i].NodePoolName, usage: usage}
	}
}

// launchedUsage is pool's resources in cluster state with what the NodeClaims executing moves created add that cluster
// state doesn't count yet, the executor's share of the NodePool limits two moves share. Cluster state counts a
// NodeClaim's capacity only once it has launched: it knows the NodeClaim from its creation (Provisioner.Create), with
// no capacity. So the executor counts a NodeClaim it created while cluster state knows it and it hasn't launched, and
// forgets it once it has launched (cluster state counts it) or cluster state no longer knows it (it was deleted, or
// failed to launch and was deleted). It reads both under one lock of cluster state, so a NodeClaim launching or going
// away during the read is counted once or not at all. Outside the executor (nil) it is cluster state's resources.
func (e *Executor) launchedUsage(cluster *state.Cluster, pool string) corev1.ResourceList {
	if e == nil {
		return cluster.NodePoolResourcesFor(pool)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	usage, unlaunched := cluster.NodePoolResourcesAndUnlaunched(pool, lo.Keys(e.launched))
	var out corev1.ResourceList
	for name, l := range e.launched {
		if !unlaunched.Has(name) {
			delete(e.launched, name)
			continue
		}
		if l.pool == pool {
			out = resources.MergeInto(out, l.usage)
		}
	}
	return resources.Merge(usage, out)
}

// NewExecutor returns an executor whose checks read the cluster with checks' clients.
func NewExecutor(checks Checks) *Executor {
	e := &Executor{checks: checks, inflight: map[uuid.UUID]*Move{}, claimedAt: map[string]uint64{}, rank: map[*Move]int{}, awaiting: map[*Move]bool{},
		launched: map[string]launchedClaim{}}
	e.cond = sync.NewCond(&e.mu)
	return e
}

// Outcome reports what happened to each move of a plan.
type Outcome struct {
	// Started moves passed their predicates and completed step 1. Steps 2 and 3 run asynchronously in the queue.
	Started []*Move
	// Stopped moves failed a predicate. Their earlier writes, if any, were cleaned up.
	Stopped map[*Move]error
	// Deferred moves shared a node or pod with a move that started or failed earlier in the pass. They were planned
	// against a cluster that move changes, so they are left for the next pass.
	Deferred []*Move
	// Failed moves hit an error other than a predicate. They may have written something.
	Failed map[*Move]error
}

// merge returns the outcomes of both plans.
func (o Outcome) merge(other Outcome) Outcome {
	out := Outcome{Started: append(append([]*Move(nil), o.Started...), other.Started...),
		Deferred: append(append([]*Move(nil), o.Deferred...), other.Deferred...),
		Stopped:  lo.Assign(o.Stopped, other.Stopped), Failed: lo.Assign(o.Failed, other.Failed)}
	return out
}

func (o Outcome) String() string {
	return fmt.Sprintf("started=%d stopped=%d deferred=%d failed=%d", len(o.Started), len(o.Stopped), len(o.Deferred), len(o.Failed))
}

// Execute is one execution round: stage 3 and 4 for one plan. It puts the plan in ExecutionOrder, which breaks ties
// with the scores the moves' generators computed (Move.Score), not with scores against the NodePools' totals now, and
// walks that order:
//
//   - A move with no delay runs as soon as the moves ranked above it that it can't run alongside have finished.
//   - A move with a delay waits until its delay has passed since it was generated (Move.CreatedAt), then runs its
//     first check. A higher-ranked move that is still waiting holds back every lower-ranked move that conflicts with
//     it until its outcome is known.
//   - A move that shares a node or pod with a higher-ranked move that started, or that failed (it may have written
//     something), is deferred. A move that shares a node or pod only with moves their predicates stopped is still
//     tried: it is the stopped move's fallback.
//
// earlier are the footprints of moves of plans the executor was given before this one, which may still be executing:
// a move that shares a node or pod with any of them is deferred. Those moves get budget first (admit). Moves that share no node, pod
// or rechecked limits run in parallel, as far as their NodePools' disruption budgets allow.
func (e *Executor) Execute(ctx context.Context, moves []*Move, earlier ...Footprint) Outcome {
	return e.ranked(ctx, moves).execute(ctx, earlier...)
}

// rankedPlan is a plan the executor has ranked (order) and not yet run. refused are the plan's moves that lack a check
// their actions require (missingChecks); they fail without running.
type rankedPlan struct {
	e       *Executor
	ordered []*Move
	refused map[*Move]error
}

// ranked ranks a plan's moves, so that they get budget ahead of the plans ranked after it, and returns it to execute.
func (e *Executor) ranked(ctx context.Context, moves []*Move) rankedPlan {
	refused := map[*Move]error{}
	moves = lo.Filter(moves, func(m *Move, _ int) bool {
		if missing := missingChecks(m); len(missing) > 0 {
			refused[m] = fmt.Errorf("move %s lacks the checks %v that its actions require", m.ID, missing)
			log.FromContext(ctx).Error(refused[m], "not executing a move")
			return false
		}
		return true
	})
	return rankedPlan{e: e, ordered: e.order(ctx, moves), refused: refused}
}

func (p rankedPlan) execute(ctx context.Context, earlier ...Footprint) Outcome {
	deps := dependencies(p.ordered, earlier)
	errs, deferred := p.e.runAll(ctx, p.ordered, deps)
	out := p.e.outcome(ctx, p.ordered, errs, deferred)
	maps.Copy(out.Failed, p.refused)
	return out
}

// reader returns a reader whose destinations checks claim through the executor. A nil executor's is nil: checks then
// read through their own Checks (Check.from).
func (e *Executor) reader() *Reader {
	if e == nil {
		return nil
	}
	s := e.checks.Reader()
	s.exec = e
	return s
}

// withLock runs f under the executor's lock, which other moves' goroutines hold while they read an executing move's
// footprint (claim, budgetHolders, overlapsInflight). With no executor it runs f.
func (e *Executor) withLock(f func()) {
	if e == nil {
		f()
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	f()
}

// order puts the moves in ExecutionOrder, by the scores their generators computed, and records each move's rank. Budget goes to moves in rank order: a move that will ask for budget awaits admission until
// it is admitted or gives up, and lower-ranked moves leave room for it (admit).
func (e *Executor) order(ctx context.Context, moves []*Move) []*Move {
	ordered := ExecutionOrder(moves)
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, m := range ordered {
		e.rank[m] = e.nextRank
		e.nextRank++
		if rechecked(m) && len(budgetNeed(m.Sources())) > 0 {
			e.awaiting[m] = true
		}
	}
	return ordered
}

// moveDependencies are, for each move of a round in rank order, the higher-ranked moves it waits for (waitFor) and
// those of them it conflicts with (conflictsWith), and whether it shares a node or pod with a move of an earlier plan
// (blocked).
type moveDependencies struct {
	waitFor, conflictsWith [][]int
	blocked                []bool
}

// dependencies computes the moves' dependencies from their footprints as planned. They are computed before anything
// runs, because running a move adds the destinations it claims to its footprint.
func dependencies(ordered []*Move, beforeFootprints []Footprint) moveDependencies {
	d := moveDependencies{waitFor: make([][]int, len(ordered)), conflictsWith: make([][]int, len(ordered)), blocked: make([]bool, len(ordered))}
	footprints := lo.Map(ordered, func(m *Move, _ int) Footprint { return m.Footprint() })
	for i, f := range footprints {
		d.blocked[i] = lo.SomeBy(beforeFootprints, func(b Footprint) bool { return b.SharesNodesOrPods(f) })
		for j, prev := range footprints[:i] {
			if prev.Overlaps(f) {
				d.waitFor[i] = append(d.waitFor[i], j)
			}
			if prev.SharesNodesOrPods(f) {
				d.conflictsWith[i] = append(d.conflictsWith[i], j)
			}
		}
	}
	return d
}

// runAll runs every move of the round in its own goroutine. A move first waits for the higher-ranked moves it
// overlaps; it is deferred if one it conflicts with started or failed, or if it conflicts with a move of an earlier
// plan. A move with a delay then waits out its delay (waitDelay). It returns each move's error and whether it was
// deferred.
func (e *Executor) runAll(ctx context.Context, ordered []*Move, deps moveDependencies) ([]error, []bool) {
	errs, deferred := make([]error, len(ordered)), make([]bool, len(ordered))
	done := lo.Times(len(ordered), func(int) chan struct{} { return make(chan struct{}) })
	var wg sync.WaitGroup
	for i, m := range ordered {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(done[i])
			defer e.stopAwaiting(m)
			for _, j := range deps.waitFor[i] {
				<-done[j]
			}
			// A higher-ranked conflicting move that wasn't deferred and wasn't stopped by its predicate started or
			// failed.
			if deps.blocked[i] || lo.SomeBy(deps.conflictsWith[i], func(j int) bool { return !deferred[j] && !IsPredicateError(errs[j]) }) {
				deferred[i] = true
				return
			}
			if m.Delay() > 0 {
				if err := e.waitDelay(ctx, m); err != nil {
					errs[i] = err
					return
				}
			}
			errs[i] = e.run(ctx, m)
		}()
	}
	wg.Wait()
	return errs, deferred
}

// outcome sorts the round's moves by what became of them, and logs and reports the stopped ones.
func (e *Executor) outcome(ctx context.Context, ordered []*Move, errs []error, deferred []bool) Outcome {
	out := Outcome{Stopped: map[*Move]error{}, Failed: map[*Move]error{}}
	for i, m := range ordered {
		switch {
		case deferred[i]:
			out.Deferred = append(out.Deferred, m)
			log.FromContext(ctx).V(1).Info("deferring move to the next pass, it conflicts with a move that started", "move", m.String())
		case errs[i] == nil:
			out.Started = append(out.Started, m)
		case IsPredicateError(errs[i]):
			out.Stopped[m] = errs[i]
			log.FromContext(ctx).Info("planner move stopped, its predicate is false", "move", m.String(), "kind", m.Kind(),
				"check", PredicateCheck(errs[i]), "reason", errs[i].Error())
			e.reportStopped(m, errs[i])
			// The move wrote nothing, but its sources yield the next pass to the other candidates.
			e.queue().yieldNextPass(m.Sources())
		default:
			out.Failed[m] = errs[i]
		}
	}
	return out
}

// waitDelay waits until the move's delay has passed since it was generated (Move.CreatedAt; a move with no creation
// time waits its whole delay from now), or the context ends. The delay is a check that the cluster has settled: the
// move's first check runs after it, against the cluster as it is then. A waiting move's creation time is then when
// its wait ended.
func (e *Executor) waitDelay(ctx context.Context, m *Move) error {
	clk := e.checks.clock
	start := lo.Ternary(m.CreatedAt.IsZero(), clk.Now(), m.CreatedAt)
	if d := start.Add(m.Delay()).Sub(clk.Now()); d > 0 {
		select {
		case <-ctx.Done():
		case <-clk.After(d):
		}
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("interrupted while waiting, %w", err)
	}
	m.CreatedAt = clk.Now()
	return nil
}

// run executes one move's step 1 (and hands steps 2 and 3 to the queue).
func (e *Executor) run(ctx context.Context, m *Move) error {
	// A move that is not rechecked acts on its simulation at once, as today's provisioning does: it waits for nothing.
	if !rechecked(m) {
		return e.queue().Start(ctx, m, e)
	}
	if err := e.admit(ctx, m); err != nil {
		return err
	}
	defer e.release(m)
	// Step 1 of a move: nothing has been written yet, so a failing predicate needs no cleanup.
	if err := e.check(ctx, m); err != nil {
		return err
	}
	// The queue executes the move's actions, and evaluates the predicate before its two later steps.
	return e.queue().Start(ctx, m, e)
}

func (e *Executor) queue() *Queue { return e.checks.queue }

// reportStopped reports a consolidation move that its predicate stopped, before step 1 here or before step 2 in the
// queue, as today's validation failures are: it is counted in FailedValidationsTotal, and its sources get
// ConsolidationRejected events naming the failing check.
func (e *Executor) reportStopped(m *Move, err error) { reportStopped(e.queue().recorder, m, err) }

func reportStopped(recorder events.Recorder, m *Move, err error) {
	if m.Kind() != ConsolidationMove {
		return
	}
	FailedValidationsTotal.Inc(map[string]string{ConsolidationTypeLabel: m.ConsolidationType()})
	m.EmitRejectedEvents(recorder, PredicateCheck(err))
}

// check evaluates the move's predicate before step 1 (the queue does before step 2). Moves are checked in parallel; a destinations check claims the
// nodes it placed the move's pods on through claim, so two moves can't both count the same free capacity on a node
// neither footprint lists.
func (e *Executor) check(ctx context.Context, m *Move) error {
	if !runsBefore(m.Predicate, StepLaunch) {
		return nil
	}
	return m.Check(ctx, e.reader(), StepLaunch)
}

// claim is the optimistic claim a destinations check makes before step 1: under the executor's lock, it refuses
// nodes another executing move uses (the move stops) and nodes claimed after the check's simulation began, when the
// claim count was at (the check runs again), and otherwise claims the nodes into the move's footprint. Destinations
// checks run in parallel; only this is serialized.
func (e *Executor) claim(m *Move, used sets.Set[string], at uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	taken := sets.New[string]()
	for id, other := range e.inflight {
		if id != m.ID {
			taken = taken.Union(other.Footprint().Nodes().Intersection(used))
		}
	}
	if taken.Len() > 0 {
		return failed(&claimRefusedError{fmt.Errorf("the move's pods were placed on nodes another executing move is using: %v", sets.List(taken))})
	}
	if since := lo.Filter(sets.List(used), func(n string, _ int) bool { return e.claimedAt[n] > at }); len(since) > 0 {
		return &claimedSinceError{nodes: since}
	}
	e.claims++
	for n := range used {
		e.claimedAt[n] = e.claims
	}
	m.Claim(used)
	return nil
}

// claimCount returns the number of claims made so far.
func (e *Executor) claimCount() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.claims
}

// rechecked reports whether a move has a check before step 1.
func rechecked(m *Move) bool {
	return runsBefore(m.Predicate, StepLaunch)
}

// stopAwaiting records that m no longer awaits admission: it was admitted, deferred or gave up.
func (e *Executor) stopAwaiting(m *Move) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.rank, m)
	if e.awaiting[m] {
		delete(e.awaiting, m)
		e.cond.Broadcast()
	}
}

// admit blocks until m can run alongside the moves executing now, then records it as executing. It can run when no
// executing move shares a node or pod with it or rechecks the same NodePool's limits, and every NodePool it removes
// nodes from has budget left for it after the shares of the executing moves and of the moves ahead of it (ahead) still
// awaiting admission. So budget goes to moves by priority, then rank, and moves that fit run together. Shares of every reason
// count against a NodePool's budget, as a node marked for deletion counts against every reason's budget.
//
// A NodePool's budget left counts the nodes already marked deleting. It is read under the executor's lock, in the
// same step as the executing moves are counted: a move marks its sources before it releases (under the lock), so
// every executing move is counted either as marked or as executing, never neither. Only the NodePools are listed
// before the lock, since listing them can call the API server.
//
// If a NodePool's budget is used up and no executing or higher-ranked awaiting move holds any of it, m runs anyway,
// and its budget check stops it.
//
// The wait ends when ctx does (shutdown, loss of leadership): admit returns ctx's error. Cancellation wakes the wait
// under the lock, so it can't be missed between the check of ctx and the wait. A move admit returns an error for is
// not admitted and no longer awaits admission, so it holds no budget ahead of other moves.
func (e *Executor) admit(ctx context.Context, m *Move) (err error) {
	needsBudget := len(budgetNeed(m.Sources())) > 0
	r := e.reader()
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
		var pools map[string]*v1.NodePool
		if needsBudget {
			p, err := r.managedNodePools(ctx)
			if err != nil {
				return err
			}
			pools = p
		}
		e.mu.Lock()
		budgets := leftOf(r.budgetsOf(pools, m.BudgetReason()))
		held := budgets.Charge(lo.Map(e.budgetHolders(m), func(o *Move, _ int) []*Candidate { return o.Sources() })...)
		blocked := e.overlapsInflight(m) || budgets.coversIn(m.Sources(), m.BudgetReason(), held) != nil
		if !blocked {
			e.inflight[m.ID] = m
			if e.awaiting[m] {
				delete(e.awaiting, m)
				e.cond.Broadcast()
			}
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

// budgetHolders are the moves that hold budget ahead of m: the executing moves, and the moves ahead of m that still
// await admission.
func (e *Executor) budgetHolders(m *Move) []*Move {
	holders := lo.Values(e.inflight)
	for other := range e.awaiting {
		if e.ahead(other, m) {
			holders = append(holders, other)
		}
	}
	return holders
}

// ahead reports whether a gets budget before b: it has the higher priority vector (order.go), or the same vector and
// the higher rank. So a move's priority bits decide first across plans as within one, whichever plan was ranked
// first: a repair or drift move awaiting admission is always ahead of a consolidation move.
func (e *Executor) ahead(a, b *Move) bool {
	if a.Priority() != b.Priority() {
		return a.Priority() > b.Priority()
	}
	return e.rank[a] < e.rank[b]
}

func (e *Executor) release(m *Move) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.inflight, m.ID)
	if len(e.inflight) == 0 {
		e.claimedAt = map[string]uint64{}
	}
	e.cond.Broadcast()
}

func (e *Executor) overlapsInflight(m *Move) bool {
	for id, other := range e.inflight {
		if id != m.ID && other.Footprint().Overlaps(m.Footprint()) {
			return true
		}
	}
	return false
}
