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

	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Executor carries out plans: it ranks a plan's moves (Rank), tries them in that order, runs each move's checks before
// step 1, and has Steps carry out the move. It is the executor's guarantees between moves:
//
//   - Moves run in parallel unless their footprints overlap: they share a node or pod, or both recheck the same
//     NodePool's limits.
//   - Budgets are counted, not held: a move starts only if the budget left after executing moves and higher-ranked
//     waiting moves covers it.
//   - A move that shares a node or pod with one that started or failed earlier in the pass waits for the next pass.
//   - A destinations check claims its existing nodes under the executor's lock (Claim), so two moves never count the
//     same free capacity.
//   - Each move waits its method's delay from generation, holding its budget.
//   - Moves that evict pods under the same PodDisruptionBudget drain at the same time only as far as it allows: before
//     step 2, a move waits while its pods under a PDB, with those the moves draining under it have still to evict, are
//     more than it allows now, and never where waiting can't help (admitDrain).
//
// One Executor is shared by the disruption controller and the provisioner: a move waits until it can be admitted
// alongside every move executing now, whichever copy planned it.
type Executor struct {
	steps *Steps
	base  *Reader

	mu       sync.Mutex
	cond     *sync.Cond
	inflight map[uuid.UUID]*Move
	// claims counts the claims made, and claimedAt is the count at which each node was last claimed into an executing
	// move's footprint. claimedAt is cleared when no move is executing, since only executing moves check.
	claims    uint64
	claimedAt map[string]uint64
	// rank is each move's position in the order the executor ranked them, each plan's below every earlier plan's.
	// awaiting are the moves that will ask for budget and haven't been admitted yet. Budget goes to awaiting moves by
	// priority bits, then rank (ahead).
	rank     map[*Move]int
	nextRank int
	awaiting map[*Move]bool
	// launched are the NodeClaims the executing moves created, by name, until cluster state counts their capacity
	// against their NodePools' limits (Usage).
	launched map[string]launchedClaim
	// draining are the moves admitted to step 2 that evict pods under a PodDisruptionBudget, by ID, until their drain
	// ends and the PDBs allow a disruption again (admitDrain). drainVersion counts their admissions.
	draining     map[uuid.UUID]*drainHolder
	drainVersion uint64
}

// DrainHold is the longest a move whose drain ended keeps the next move under a PodDisruptionBudget waiting for the PDB
// to allow a disruption again (admitDrain): time for its evicted pods' replacements to become Ready.
const DrainHold = 2 * time.Minute

// drainHolder is a move admitted to step 2 that evicts pods under PodDisruptionBudgets.
type drainHolder struct {
	// pods are the move's pods each PDB it waits on selects, by the PDB's namespace/name.
	pods map[string][]*corev1.Pod
	// ended is when the move's drain ended (releaseDrain); zero while it drains.
	ended time.Time
}

// launchedClaim is a NodeClaim a move created: its NodePool, and the most it can add to the NodePool's usage (one
// node, and the largest capacity among its instance types, as the scheduler subtracts for a new NodeClaim).
type launchedClaim struct {
	pool  string
	usage corev1.ResourceList
}

// NewExecutor returns an executor whose checks read with c, and whose moves steps carries out.
func NewExecutor(c Clients, steps *Steps) *Executor {
	e := &Executor{steps: steps, inflight: map[uuid.UUID]*Move{}, claimedAt: map[string]uint64{}, rank: map[*Move]int{},
		awaiting: map[*Move]bool{}, launched: map[string]launchedClaim{}, draining: map[uuid.UUID]*drainHolder{}}
	e.cond = sync.NewCond(&e.mu)
	steps.exec = e
	e.base = NewReader(c, steps, e).withClaims(e)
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

// rankedPlan is a plan the executor has ranked and not yet run.
type rankedPlan struct {
	e       *Executor
	ordered []*Move
}

// ranked ranks a plan's moves, so that they get budget ahead of the plans ranked after it.
func (e *Executor) ranked(moves []*Move) rankedPlan {
	ordered := Rank(moves)
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, m := range ordered {
		e.rank[m] = e.nextRank
		e.nextRank++
		if rechecked(m) && needsCount(m.Facts, m.Sources()) {
			e.awaiting[m] = true
		}
	}
	return rankedPlan{e: e, ordered: ordered}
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
			// A higher-ranked conflicting move that wasn't deferred and wasn't stopped by a check started or failed.
			if deps.blocked[i] || lo.SomeBy(deps.conflictsWith[i], func(j int) bool { return !deferred[j] && !IsStop(errs[j]) }) {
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
			reportStopped(e.steps.recorder, m, errs[i])
			e.steps.finished(ctx, m, Stopped)
			// The move wrote nothing, but its sources yield the next pass to the other candidates.
			e.steps.yieldNextPass(m.Sources())
		default:
			out.Failed[m] = errs[i]
		}
	}
	return out
}

// waitDelay waits until the move's delay has passed since it was generated, or the context ends. The delay is a check
// that the cluster has settled: the move's first check runs after it. The move's creation time is then when its wait
// ended.
func (e *Executor) waitDelay(ctx context.Context, m *Move) error {
	clk := e.base.Clock
	start := lo.Ternary(m.CreatedAt.IsZero(), clk.Now(), m.CreatedAt)
	if d := start.Add(m.Facts.Delay).Sub(clk.Now()); d > 0 {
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

// claimCount returns the number of claims made so far.
func (e *Executor) claimCount() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.claims
}

// claim is the optimistic claim a destinations check makes: under the executor's lock, it refuses nodes another
// executing move uses (the move stops) and nodes claimed after the check's simulation began, when the claim count was
// at (the check runs again), and otherwise claims the nodes into the move's footprint.
func (e *Executor) claim(m *Move, used sets.Set[string], at uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	taken := sets.New[string]()
	for id, other := range e.inflight {
		if id != m.ID {
			taken = taken.Union(other.Footprint().nodes().Intersection(used))
		}
	}
	if taken.Len() > 0 {
		return &Failure{msg: fmt.Sprintf("the move's pods were placed on nodes another executing move is using: %v", sets.List(taken)), claim: true}
	}
	if since := lo.Filter(sets.List(used), func(n string, _ int) bool { return e.claimedAt[n] > at }); len(since) > 0 {
		return &claimedSinceError{nodes: since}
	}
	e.claims++
	for n := range used {
		e.claimedAt[n] = e.claims
	}
	m.claim(used)
	return nil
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
// executing move's footprint overlaps it, and every counted rule (countedRules: the budget, ...) has left what m needs
// after what the executing moves and the moves ahead of it still awaiting admission need. Sources of every reason count
// against a NodePool's budget, as a node marked for deletion counts against every reason's budget.
//
// A rule's counts are read under the executor's lock (countedRule.read), in the same step as the executing moves are
// counted: a move marks its sources before it releases (under the lock), so every executing move is counted either as
// marked or as executing, never neither. What may call the API server (listing NodePools) is read before the lock.
//
// If a key of a rule is used up and no executing or higher-ranked awaiting move holds any of it, m runs anyway, and the
// rule's check stops it. The wait ends when ctx does; a move admit returns an error for holds nothing.
func (e *Executor) admit(ctx context.Context, m *Move) (err error) {
	needs := lo.Map(countedRules, func(r countedRule, _ int) map[string]int { return r.need(m.Facts, m.Sources()) })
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
		reads := make([]func() tally, len(countedRules))
		for i, r := range countedRules {
			if len(needs[i]) == 0 {
				continue
			}
			if reads[i], err = r.read(ctx, e.base, m.Facts); err != nil {
				return err
			}
		}
		e.mu.Lock()
		holders := e.budgetHolders(m)
		blocked := e.overlapsInflight(m)
		for i, r := range countedRules {
			if blocked || reads[i] == nil {
				continue
			}
			left, held := reads[i](), sets.New[string]()
			for _, o := range holders {
				need := r.need(o.Facts, o.Sources())
				left.charge(need)
				held.Insert(lo.Keys(need)...)
			}
			// Only the keys another move holds can block m here; elsewhere the rule's check decides.
			_, _, ok := left.covers(needs[i], held)
			blocked = !ok
		}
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

// ahead reports whether a gets budget before b: it has the higher priority bits, or the same bits and the higher rank.
// So a move's priority decides first across plans as within one.
func (e *Executor) ahead(a, b *Move) bool {
	if a.Facts.Priority != b.Facts.Priority {
		return a.Facts.Priority > b.Facts.Priority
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

// admitDrain reports whether m can start its drain. Moves under one PodDisruptionBudget drain together up to what it
// allows now, and a move waits only where waiting can help. For each PDB over the pods m evicts:
//   - While other admitted moves still have pods under it to evict, those pods and m's must be no more than the PDB
//     allows: a PDB that allows 1 lets one move drain at a time.
//   - Once they have none left, but one of them drained under it, m waits until the PDB allows a disruption again,
//     for at most DrainHold: the evicted pods' replacements aren't Ready yet, and m's checks before step 2 would find
//     the PDB allowing none. The evicted pods count only through what the PDB's status allows, not again here.
//   - A move alone under it is admitted whatever it allows; its checks before step 2 judge it.
//   - A PDB that never allows an eviction (maxUnavailable 0, minAvailable 100%) is left out, and so is a PDB that
//     allows none now over the pods of a source whose drain has a deadline (DrainBound): the drain deletes what it
//     couldn't evict at the deadline, so waiting only delays that. These pods don't count against other moves either.
//
// This is admit's rule for limits, applied to the step that uses a PDB: a move holds the NodePools whose limits it
// rechecks from its checks before step 1 through step 1, and the PDBs it evicts under from its checks before step 2
// through the drain. A move that waits here is not stopped, and the wait doesn't count against the wait for its
// launches; the caller polls again. It returns an error, and admits nothing, once ctx ends. With no executor, or no
// PDB to wait on over the pods m evicts, m is admitted at once.
func (e *Executor) admitDrain(ctx context.Context, m *Move) (bool, error) {
	if e == nil {
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		return false, fmt.Errorf("interrupted while waiting to drain, %w", err)
	}
	e.mu.Lock()
	_, admitted := e.draining[m.ID]
	e.mu.Unlock()
	if admitted || len(m.Of(UnbindPod)) == 0 {
		return true, nil
	}
	// The PDBs and pods are read outside the lock, since reading them can call the API server.
	limits, err := e.base.PDBs(ctx)
	if err != nil {
		return false, err
	}
	allowed := lo.MapKeys(limits.DisruptionsAllowed(), func(_ int32, k client.ObjectKey) string { return k.String() })
	blocking := limits.FullyBlocking()
	deadline := sets.New(lo.FilterMap(m.ActiveSources(), func(c *Candidate, _ int) (string, bool) { return c.Key(), m.DrainBound(c) != nil })...)
	own := map[string][]*corev1.Pod{}
	for _, a := range m.Of(UnbindPod) {
		for _, k := range limits.Matching([]*corev1.Pod{a.Pod}) {
			if blocking.Has(k) || (allowed[k.String()] == 0 && deadline.Has(a.Node)) {
				continue
			}
			own[k.String()] = append(own[k.String()], a.Pod)
		}
	}
	if len(own) == 0 {
		return true, nil
	}
	now := e.steps.Clock.Now()
	e.mu.Lock()
	others := map[string][]*drainHolder{}
	for id, h := range e.draining {
		if !h.ended.IsZero() {
			// A move whose drain ended matters under a PDB until the PDB allows a disruption again, or the hold is over.
			for k := range h.pods {
				if a, ok := allowed[k]; !ok || a > 0 || now.Sub(h.ended) >= DrainHold {
					delete(h.pods, k)
				}
			}
			if len(h.pods) == 0 {
				delete(e.draining, id)
				continue
			}
		}
		for k := range own {
			if _, ok := h.pods[k]; ok {
				others[k] = append(others[k], h)
			}
		}
	}
	version := e.drainVersion
	e.mu.Unlock()
	for k, pods := range own {
		hs := others[k]
		if len(hs) == 0 {
			continue
		}
		left := 0
		for _, h := range hs {
			if h.ended.IsZero() {
				n, err := e.notEvicted(ctx, h.pods[k])
				if err != nil {
					return false, err
				}
				left += n
			}
		}
		need := 1
		if left > 0 {
			need = left + len(pods)
		}
		if int(allowed[k]) < need {
			return false, nil
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	// Another move admitted meanwhile isn't in the counts: poll again.
	if e.drainVersion != version {
		return false, nil
	}
	m.mu.Lock()
	m.pdbs = sets.KeySet(own)
	m.mu.Unlock()
	e.draining[m.ID] = &drainHolder{pods: own}
	e.drainVersion++
	return true, nil
}

// notEvicted is how many of pods are still there and not terminating: a drain still has to evict them.
func (e *Executor) notEvicted(ctx context.Context, pods []*corev1.Pod) (int, error) {
	n := 0
	for _, p := range pods {
		got := &corev1.Pod{}
		if err := e.base.KubeClient.Get(ctx, client.ObjectKeyFromObject(p), got); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return 0, err
		}
		if got.UID == p.UID && got.DeletionTimestamp.IsZero() {
			n++
		}
	}
	return n, nil
}

// releaseDrain records that m's drain ended, or that m stopped: drained says whether its drain started. A move that
// evicted nothing stops mattering under its PDBs at once; one whose drain started matters while a PDB allows no
// disruption (admitDrain).
func (e *Executor) releaseDrain(m *Move, drained bool) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	h := e.draining[m.ID]
	switch {
	case h == nil || !h.ended.IsZero():
	case !drained:
		delete(e.draining, m.ID)
	default:
		h.ended = e.steps.Clock.Now()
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

// recordLaunched keeps the NodeClaims a move just created until cluster state counts them, so that another move's
// limits check counts them too.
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

// Usage is a NodePool's resources in cluster state with what the NodeClaims executing moves created add that cluster
// state doesn't count yet. Cluster state counts a NodeClaim's capacity only once it has launched, so the executor
// counts a NodeClaim it created while cluster state knows it and it hasn't launched, and forgets it once it has
// launched or cluster state no longer knows it. It reads both under one lock of cluster state, so a NodeClaim launching
// or going away during the read is counted once or not at all.
func (e *Executor) Usage(cluster *state.Cluster, pool string) corev1.ResourceList {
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
