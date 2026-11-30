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
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// entry is one value the view computed, with what it read: the cluster state version read before its first read, the
// keys (and whole kinds of keys) it read, and, for a value that depends on the clock, the instant it was computed at.
// It is valid while the epoch is the same, none of its keys changed after at, and, if it depends on the clock, the
// reader reads at the same instant. Entries are never modified once stored.
type entry struct {
	epoch uint64
	at    uint64
	keys  []state.Key
	kinds []state.KeyKind
	// until is the last instant a clock-dependent value is valid at. Every check of an execution round reads with
	// the clock fixed at the round's start, so a clock-dependent value is valid for the rest of the round: until is
	// the instant it was computed at. Zero means the value doesn't depend on the clock.
	until time.Time
	value any
	err   error
}

// read is what computing a value or running a check read: keys, whole kinds of keys, and whether it depends on the
// clock. noStore marks a check pass that depends on something no key covers, so it must not be reused.
type read struct {
	keys    []state.Key
	kinds   []state.KeyKind
	clock   bool
	noStore bool
}

type viewKey struct {
	kind string
	a, b string
}

// view is the values checks read, each stored with what it read and recomputed only when that changed. One view per
// cluster is shared by every check (sharedView); planning and shadow recomputation use private, frozen views, which
// compute each value once and never revalidate it, as a snapshot does.
type view struct {
	cluster *state.Cluster
	frozen  bool
	// nodes are a frozen view's nodes, copied from cluster state when it was made, or nil.
	nodes map[string]*state.StateNode

	mu      sync.RWMutex
	entries map[viewKey]*entry
	// computing are the values being computed now: a reader of one waits for it instead of computing it again.
	computing map[viewKey]chan struct{}

	competition competition

	// syncMu guards what sync last saw of inputs whose informers aren't running.
	syncMu    sync.Mutex
	seenPools map[string]string
	seenPDBs  map[types.NamespacedName]seenPDB
}

type seenPDB struct {
	resourceVersion string
	generation      int64
}

var sharedViews sync.Map // *state.Cluster -> *view

// sharedView is the view every check of the cluster reads.
func sharedView(cluster *state.Cluster) *view {
	if v, ok := sharedViews.Load(cluster); ok {
		return v.(*view)
	}
	v, _ := sharedViews.LoadOrStore(cluster, newView(cluster, false))
	return v.(*view)
}

func newView(cluster *state.Cluster, frozen bool) *view {
	v := &view{cluster: cluster, frozen: frozen, entries: map[viewKey]*entry{}}
	v.competition.cursor = cluster.Version()
	return v
}

// frozenView is a private view of the cluster's nodes as they are now, copied at once, like a snapshot.
func frozenView(cluster *state.Cluster) *view {
	v := newView(cluster, true)
	v.nodes = lo.KeyBy(cluster.DeepCopyNodes(), func(n *state.StateNode) string { return n.ProviderID() })
	return v
}

func (v *view) valid(e *entry, now time.Time) (state.Key, bool) {
	if v.frozen {
		return state.Key{}, true
	}
	if e.epoch != v.cluster.Epoch() {
		return state.Key{Kind: state.KindNodeSet, Name: "epoch"}, false
	}
	if !e.until.IsZero() && !e.until.Equal(now) {
		return state.Key{Name: "clock"}, false
	}
	if k, changed := v.cluster.ChangedSince(e.at, e.keys...); changed {
		return k, false
	}
	for _, kind := range e.kinds {
		if v.cluster.KindLastChanged(kind) > e.at {
			return state.Key{Kind: kind}, false
		}
	}
	return state.Key{}, true
}

// get returns the value stored under k if it is still valid for a reader at now, or computes and stores it. equal
// compares a reused value with a fresh one in shadow mode.
func (v *view) get(k viewKey, now time.Time, compute func() (any, read, error), equal func(a, b any) bool) (any, error) {
	for {
		v.mu.RLock()
		e, ok := v.entries[k]
		v.mu.RUnlock()
		if ok {
			stale, valid := v.valid(e, now)
			if valid {
				if shadowEnabled() && !v.frozen {
					v.shadow(k, e, now, compute, equal)
				}
				return e.value, e.err
			}
			if stale.Name == "clock" {
				count("invalidations/clock")
			} else {
				countf("invalidations/%s", stale.Kind)
			}
		}
		// One reader computes; the others wait for it and look again.
		v.mu.Lock()
		if wait, busy := v.computing[k]; busy {
			v.mu.Unlock()
			<-wait
			continue
		}
		if v.computing == nil {
			v.computing = map[viewKey]chan struct{}{}
		}
		done := make(chan struct{})
		v.computing[k] = done
		v.mu.Unlock()

		countf("view-recomputes/%s", k.kind)
		ne := &entry{epoch: v.cluster.Epoch(), at: v.cluster.Version()}
		val, r, err := compute()
		ne.value, ne.err, ne.keys, ne.kinds = val, err, r.keys, r.kinds
		if r.clock {
			ne.until = now
		}
		v.mu.Lock()
		v.entries[k] = ne
		delete(v.computing, k)
		v.mu.Unlock()
		close(done)
		return val, err
	}
}

// shadow recomputes a reused value and records a mismatch. A value whose inputs changed while it was recomputed is
// not compared.
func (v *view) shadow(k viewKey, e *entry, now time.Time, compute func() (any, read, error), equal func(a, b any) bool) {
	val, _, err := compute()
	if _, valid := v.valid(e, now); !valid {
		return
	}
	shadowCompared.Add(1)
	if (err == nil) != (e.err == nil) || (err == nil && equal != nil && !equal(e.value, val)) {
		shadowMismatch("view %s %s/%s: reused value differs from a fresh one (reused err %v, fresh err %v)", k.kind, k.a, k.b, e.err, err)
	}
}

// Snapshot is how a check reads the cluster: the view's nodes, each node's candidate for a disruption class, the
// disruption budgets for a reason, the NodePool totals the Balanced score is computed against, the in-flight
// NodeClaims a joint move may cancel, the pending pods, the PDBs, each node's pods, and NodeClaims from the API server.
// Every value comes from the cluster's shared view, which keeps it with the keys it read and recomputes it only when
// one of them changed (or, for a clock-dependent value, when the reader's clock differs). A snapshot reads with its
// clock fixed: an execution round's snapshots at the round's start (Round.Snapshot).
//
// A snapshot built for checks publishes no events.
type Snapshot struct {
	ch       Checks
	v        *view
	recorder events.Recorder
	// clock is fixed, so every candidate gets the same disruption cost.
	clock clock.Clock
	// executing returns the existing nodes the moves executing now, other than the given one, use. Only an
	// execution round's snapshot has it.
	executing func(self uuid.UUID) sets.Set[string]
	// dry marks a snapshot that shadow mode reruns a check against: the check must not change the move.
	dry bool
	// claimer claims destinations for an execution round's snapshot (Executor.claim).
	claimer func(m *Move, used sets.Set[string], at uint64) error
}

type poolUsage struct {
	resources corev1.ResourceList
	nodes     int64
}

type nodePools struct {
	byName        map[string]*v1.NodePool
	instanceTypes map[string]map[string]*cloudprovider.InstanceType
}

// Snapshot returns a snapshot for checks, reading the shared view with the clock fixed now. It publishes no events:
// rechecking a move is not planning it.
func (ch Checks) Snapshot() *Snapshot { return ch.snapshotAt(ch.clock.Now()) }

func (ch Checks) snapshotAt(now time.Time) *Snapshot {
	v := sharedView(ch.cluster)
	return &Snapshot{ch: ch, v: v, recorder: discardEvents{},
		clock: fixedNowClock{Clock: ch.clock, now: now}, executing: func(uuid.UUID) sets.Set[string] { return sets.New[string]() }}
}

// discardEvents is the recorder of snapshots for checks.
type discardEvents struct{}

func (discardEvents) Publish(...events.Event) {}

// planningSnapshot takes a private snapshot for planning, which publishes events (Blocked, Unconsolidatable) as today.
// Planning reuses nothing from earlier passes.
func (ch Checks) planningSnapshot() *Snapshot { return ch.frozenSnapshot(ch.recorder) }

// freshSnapshot takes a private snapshot that publishes no events.
func (ch Checks) freshSnapshot() *Snapshot { return ch.frozenSnapshot(discardEvents{}) }

func (ch Checks) frozenSnapshot(recorder events.Recorder) *Snapshot {
	return &Snapshot{ch: ch, v: frozenView(ch.cluster), recorder: recorder,
		clock: fixedNowClock{Clock: ch.clock, now: ch.clock.Now()}, executing: func(uuid.UUID) sets.Set[string] { return sets.New[string]() }}
}

func (s *Snapshot) now() time.Time { return s.clock.Now() }

// members returns the provider IDs of the view's nodes, by NodePool, sorted.
func (s *Snapshot) members() (*members, error) {
	val, err := s.v.get(viewKey{kind: "members"}, s.now(), func() (any, read, error) {
		var byID map[string]string
		if s.v.frozen {
			byID = lo.MapValues(s.v.nodes, func(n *state.StateNode, _ string) string { return n.Labels()[v1.NodePoolLabelKey] })
		} else {
			byID = s.v.cluster.NodeMembers()
		}
		m := &members{byPool: map[string][]string{}}
		for id, pool := range byID {
			m.all = append(m.all, id)
			m.byPool[pool] = append(m.byPool[pool], id)
		}
		sort.Strings(m.all)
		for _, ids := range m.byPool {
			sort.Strings(ids)
		}
		return m, read{keys: []state.Key{state.NodeSetKey}}, nil
	}, func(a, b any) bool {
		return equality.Semantic.DeepEqual(a.(*members).all, b.(*members).all)
	})
	if err != nil {
		return nil, err
	}
	return val.(*members), nil
}

type members struct {
	all    []string
	byPool map[string][]string
}

// node returns the view's copy of the node with a provider ID, or false if there is none.
func (s *Snapshot) node(key string) (*state.StateNode, bool) {
	if s.v.frozen {
		n, ok := s.v.nodes[key]
		return n, ok
	}
	val, _ := s.v.get(viewKey{kind: "node", a: key}, s.now(), func() (any, read, error) {
		return s.v.cluster.DeepCopyNode(key), read{keys: []state.Key{state.NodeKey(key)}}, nil
	}, func(a, b any) bool { return nodesEqual(a.(*state.StateNode), b.(*state.StateNode)) })
	n := val.(*state.StateNode)
	return n, n != nil
}

func nodesEqual(a, b *state.StateNode) bool {
	if a == nil || b == nil {
		return a == b
	}
	return equality.Semantic.DeepEqual(a.Node, b.Node) && equality.Semantic.DeepEqual(a.NodeClaim, b.NodeClaim) &&
		a.MarkedForDeletion() == b.MarkedForDeletion() && a.Nominated(clock.RealClock{}) == b.Nominated(clock.RealClock{}) &&
		equality.Semantic.DeepEqual(a.PodRequests(), b.PodRequests())
}

// allNodes returns the view's copy of every node.
func (s *Snapshot) allNodes() (state.StateNodes, error) {
	m, err := s.members()
	if err != nil {
		return nil, err
	}
	return s.nodesOf(m.all), nil
}

func (s *Snapshot) nodesOf(ids []string) state.StateNodes {
	out := make(state.StateNodes, 0, len(ids))
	for _, id := range ids {
		if n, ok := s.node(id); ok {
			out = append(out, n)
		}
	}
	return out
}

// poolUsage returns a NodePool's resources and the nodes counting against its node limit, read from cluster state.
func (s *Snapshot) poolUsage(pool string) (corev1.ResourceList, int64) {
	return s.ch.cluster.NodePoolResourcesFor(pool), s.ch.cluster.NodePoolState.UsedNodeCount(pool)
}

// nodePools returns the managed NodePools and their instance types. The value depends on the clock, because instance
// types and offerings change without notice: it is read again in every execution round.
func (s *Snapshot) nodePools(ctx context.Context) (*nodePools, error) {
	val, err := s.v.get(viewKey{kind: "nodepools"}, s.now(), func() (any, read, error) {
		byName, its, err := BuildNodePoolMap(ctx, s.ch.kubeClient, s.ch.cloudProvider)
		return &nodePools{byName: byName, instanceTypes: its}, read{kinds: []state.KeyKind{state.KindNodePoolSpec}, clock: true}, err
	}, func(a, b any) bool {
		return equality.Semantic.DeepEqual(a.(*nodePools).byName, b.(*nodePools).byName)
	})
	if err != nil {
		return nil, err
	}
	return val.(*nodePools), nil
}

// NodePool returns the snapshot's managed NodePool named name, or nil if there is none.
func (s *Snapshot) NodePool(ctx context.Context, name string) (*v1.NodePool, error) {
	pools, err := s.nodePools(ctx)
	if err != nil {
		return nil, err
	}
	return pools.byName[name], nil
}

// PDBs returns the PodDisruptionBudgets' limits.
func (s *Snapshot) PDBs(ctx context.Context) (*pdb.Limits, error) {
	val, err := s.v.get(viewKey{kind: "pdbs"}, s.now(), func() (any, read, error) {
		limits, err := pdb.NewLimits(ctx, s.ch.kubeClient)
		if err != nil {
			return nil, read{}, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
		}
		return &limits, read{kinds: []state.KeyKind{state.KindPDB}}, nil
	}, func(a, b any) bool { return len(*a.(*pdb.Limits)) == len(*b.(*pdb.Limits)) })
	if err != nil {
		return nil, err
	}
	return val.(*pdb.Limits), nil
}

// candidate returns the node's candidate of class, or the error saying why it isn't one. It depends on the node (its
// pods included), its queue membership, its NodePool, the PDBs in its pods' namespaces and those selecting them, and
// the clock.
func (s *Snapshot) candidate(ctx context.Context, id, class string) (*Candidate, error) {
	val, err := s.v.get(viewKey{kind: "candidate", a: id, b: class}, s.now(), func() (any, read, error) {
		sn, ok := s.node(id)
		if !ok {
			return nil, read{keys: []state.Key{state.NodeKey(id)}}, fmt.Errorf("node %s no longer exists", id)
		}
		r := read{keys: []state.Key{state.NodeKey(id), state.QueueKey(id), state.NodePoolSpecKey(sn.Labels()[v1.NodePoolLabelKey])}, clock: true}
		pools, err := s.nodePools(ctx)
		if err != nil {
			return nil, r, err
		}
		pdbs, err := s.PDBs(ctx)
		if err != nil {
			return nil, r, err
		}
		if sn.Node != nil {
			pods, err := s.NodePods(ctx, sn)
			if err != nil {
				return nil, r, err
			}
			r.keys = append(r.keys, pdbKeys(*pdbs, pods)...)
		}
		cand, err := NewCandidate(ctx, s.ch.kubeClient, s.recorder, s.clock, sn, *pdbs, pools.byName, pools.instanceTypes, s.ch.queue, class)
		return cand, r, err
	}, func(a, b any) bool { return candidatesEqual(a.(*Candidate), b.(*Candidate)) })
	if val == nil {
		return nil, err
	}
	return val.(*Candidate), err
}

// pdbKeys are the PDB keys a result that read pods depends on: each PDB selecting one of them, and the PDBs of their
// namespaces as a whole, for PDBs that start selecting them.
func pdbKeys(pdbs pdb.Limits, pods []*corev1.Pod) []state.Key {
	keys := lo.Map(lo.Uniq(lo.Map(pods, func(p *corev1.Pod, _ int) string { return p.Namespace })), func(ns string, _ int) state.Key {
		return state.PDBInNamespaceKey(ns)
	})
	for _, k := range pdbs.Matching(pods) {
		keys = append(keys, state.PDBKey(k))
	}
	return keys
}

func candidatesEqual(a, b *Candidate) bool {
	if a == nil || b == nil {
		return a == b
	}
	uids := func(c *Candidate) []types.UID {
		return lo.Map(c.reschedulablePods, func(p *corev1.Pod, _ int) types.UID { return p.UID })
	}
	return a.Name() == b.Name() && a.NodePool.Name == b.NodePool.Name && a.Price == b.Price &&
		a.DisruptionCost == b.DisruptionCost && a.RescheduleDisruptionCost == b.RescheduleDisruptionCost &&
		a.hasPodBlockers == b.hasPodBlockers && lo.FromPtr(a.instanceType).Name == lo.FromPtr(b.instanceType).Name &&
		sets.New(uids(a)...).Equal(sets.New(uids(b)...))
}

// Candidates returns every node that is a candidate of class and that filter accepts.
func (s *Snapshot) Candidates(ctx context.Context, class string, filter CandidateFilter) ([]*Candidate, error) {
	all, err := s.allCandidates(ctx, class)
	if err != nil {
		return nil, err
	}
	return lo.Filter(all, func(c *Candidate, _ int) bool { return filter(ctx, c) }), nil
}

func (s *Snapshot) allCandidates(ctx context.Context, class string) ([]*Candidate, error) {
	// Reading the NodePools or PDBs can fail the whole listing; a node that isn't a candidate is skipped.
	if _, err := s.nodePools(ctx); err != nil {
		return nil, err
	}
	if _, err := s.PDBs(ctx); err != nil {
		return nil, err
	}
	m, err := s.members()
	if err != nil {
		return nil, err
	}
	var out []*Candidate
	for _, id := range m.all {
		if c, err := s.candidate(ctx, id, class); err == nil {
			out = append(out, c)
		}
	}
	return out, nil
}

// Source returns the current version of one of a move's sources, or a failure saying why it is no longer one. An
// existing node must still be a candidate of class; an in-flight NodeClaim must still be in flight (InFlight).
func (s *Snapshot) Source(ctx context.Context, src *Candidate, class string) (*Candidate, error) {
	if src.InFlight() {
		cand, err := s.inFlight(ctx, NodeKey(src.StateNode))
		if err != nil {
			return nil, err
		}
		if cand == nil || cand.NodeClaim.Name != src.NodeClaim.Name {
			return nil, fail("NodeClaim %s is no longer in flight with no pods bound to it", src.NodeClaim.Name)
		}
		return cand, nil
	}
	if _, ok := s.node(NodeKey(src.StateNode)); !ok {
		return nil, fail("node %s no longer exists", NodeKey(src.StateNode))
	}
	cand, err := s.candidate(ctx, NodeKey(src.StateNode), class)
	if err != nil {
		return nil, failed(err)
	}
	return cand, nil
}

// Budgets returns the disruption budgets left for reason in each NodePool (disruptionBudgets). Each NodePool's budget
// is computed from its own nodes, and recomputed only when one of them, or the NodePool, changed.
func (s *Snapshot) Budgets(ctx context.Context, reason v1.DisruptionReason) (map[string]int, error) {
	pools, err := s.nodePools(ctx)
	if err != nil {
		return nil, err
	}
	m, err := s.members()
	if err != nil {
		return nil, err
	}
	out := make(map[string]int, len(pools.byName))
	for name, np := range pools.byName {
		val, err := s.v.get(viewKey{kind: "budget", a: string(reason), b: name}, s.now(), func() (any, read, error) {
			numNodes, disrupting := s.poolBudgetStats(name, m.byPool[name], reason)
			b := max(np.MustGetAllowedDisruptions(s.clock, numNodes, reason)-disrupting, 0)
			return b, read{keys: []state.Key{state.PoolKey(name), state.NodePoolSpecKey(name), state.NodeSetKey}, clock: true}, nil
		}, func(a, b any) bool { return a.(int) == b.(int) })
		if err != nil {
			return nil, err
		}
		out[name] = val.(int)
	}
	return out, nil
}

// poolBudgetStats counts a NodePool's nodes towards its disruption budgets and those already being disrupted
// (NodePoolStatsFromNodes). The shared view reads them from cluster state, under its read lock and without copying
// nodes; a frozen view reads its own copies.
func (s *Snapshot) poolBudgetStats(pool string, ids []string, reason v1.DisruptionReason) (numNodes, disrupting int) {
	add := func(n *state.StateNode) {
		if n.Labels()[v1.NodePoolLabelKey] != pool {
			return
		}
		if counts, disrupts := budgetFacts(n, reason); counts {
			numNodes++
			if disrupts {
				disrupting++
			}
		}
	}
	if s.v.frozen {
		for _, id := range ids {
			if n, ok := s.v.nodes[id]; ok {
				add(n)
			}
		}
		return numNodes, disrupting
	}
	s.ch.cluster.ReadNodes(ids, add)
	return numNodes, disrupting
}

// Totals returns each NodePool's total cost and disruption cost, the Balanced score's denominators, computed over every
// node, with each node's graceful candidate where it has one. In-flight NodeClaims run nothing yet, so they are left
// out (poolTotals).
func (s *Snapshot) Totals(ctx context.Context) (map[string]NodePoolTotals, error) {
	candidates, err := s.allCandidates(ctx, GracefulDisruptionClass)
	if err != nil {
		return nil, err
	}
	inFlight, err := s.InFlight(ctx)
	if err != nil {
		return nil, err
	}
	nodes, err := s.allNodes()
	if err != nil {
		return nil, err
	}
	return poolTotals(ctx, candidates, nodes, inFlight, s.ch.clusterCost), nil
}

// NodePods returns the pods bound to one of the view's nodes.
func (s *Snapshot) NodePods(ctx context.Context, sn *state.StateNode) ([]*corev1.Pod, error) {
	id := NodeKey(sn)
	val, err := s.v.get(viewKey{kind: "nodepods", a: id}, s.now(), func() (any, read, error) {
		pods, err := sn.Pods(ctx, s.ch.kubeClient)
		if err != nil {
			return nil, read{}, fmt.Errorf("listing pods on %s, %w", sn.Name(), err)
		}
		return pods, read{keys: []state.Key{state.NodeKey(id)}}, nil
	}, func(a, b any) bool {
		uids := func(pods []*corev1.Pod) sets.Set[types.UID] {
			return sets.New(lo.Map(pods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
		}
		return uids(a.([]*corev1.Pod)).Equal(uids(b.([]*corev1.Pod)))
	})
	if err != nil {
		return nil, err
	}
	return val.([]*corev1.Pod), nil
}

// inFlight returns the node's in-flight candidate, or nil if it isn't one (InFlight).
func (s *Snapshot) inFlight(ctx context.Context, id string) (*Candidate, error) {
	val, err := s.v.get(viewKey{kind: "inflight", a: id}, s.now(), func() (any, read, error) {
		sn, ok := s.node(id)
		r := read{keys: []state.Key{state.NodeKey(id)}, clock: true}
		if !ok || !sn.Managed() || sn.Initialized() || sn.Deleted() || sn.MarkedForDeletion() {
			return (*Candidate)(nil), r, nil
		}
		pool := sn.Labels()[v1.NodePoolLabelKey]
		r.keys = append(r.keys, state.LaunchingKey(sn.NodeClaim.Name), state.NodePoolSpecKey(pool))
		if s.ch.queue.IsLaunching(sn.NodeClaim.Name) {
			return (*Candidate)(nil), r, nil
		}
		pools, err := s.nodePools(ctx)
		if err != nil {
			return nil, r, err
		}
		np := pools.byName[pool]
		if np == nil || np.Spec.Replicas != nil || np.Spec.Disruption.ConsolidateAfter.Duration == nil {
			return (*Candidate)(nil), r, nil
		}
		pods, err := s.NodePods(ctx, sn)
		if err != nil {
			return nil, r, err
		}
		if lo.SomeBy(pods, podutils.IsReschedulable) {
			return (*Candidate)(nil), r, nil
		}
		return NewInFlightCandidate(ctx, sn, np, pools.instanceTypes[np.Name]), r, nil
	}, func(a, b any) bool {
		ca, cb := a.(*Candidate), b.(*Candidate)
		return (ca == nil) == (cb == nil) && (ca == nil || ca.Price == cb.Price)
	})
	if err != nil {
		return nil, err
	}
	return val.(*Candidate), nil
}

// InFlight returns the in-flight NodeClaims a joint move may cancel: NodeClaims in a dynamic NodePool with
// consolidation enabled that haven't initialized, aren't deleting, aren't the replacement of a move in the queue, and
// have no reschedulable pod bound to them. Cancelling one evicts nothing.
func (s *Snapshot) InFlight(ctx context.Context) ([]*Candidate, error) {
	m, err := s.members()
	if err != nil {
		return nil, err
	}
	var out []*Candidate
	for _, id := range m.all {
		c, err := s.inFlight(ctx, id)
		if err != nil {
			return nil, err
		}
		if c != nil {
			out = append(out, c)
		}
	}
	return out, nil
}

// PendingPods returns the pods waiting for a node, as the provisioner lists them for its simulations. The list also
// holds capacity buffers' virtual pods and depends on volumes, which record no keys, so it is read again in every
// execution round as well as when a pending pod changes.
func (s *Snapshot) PendingPods(ctx context.Context) ([]*corev1.Pod, error) {
	val, err := s.v.get(viewKey{kind: "pending"}, s.now(), func() (any, read, error) {
		pods, err := s.ch.provisioner.GetPendingPods(ctx)
		if err != nil {
			return nil, read{}, fmt.Errorf("determining pending pods, %w", err)
		}
		return lo.Ternary(pods == nil, []*corev1.Pod{}, pods), read{keys: []state.Key{state.PendingKey}, clock: true}, nil
	}, func(a, b any) bool {
		uids := func(pods []*corev1.Pod) sets.Set[types.UID] {
			return sets.New(lo.Map(pods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
		}
		return uids(a.([]*corev1.Pod)).Equal(uids(b.([]*corev1.Pod)))
	})
	if err != nil {
		return nil, err
	}
	return val.([]*corev1.Pod), nil
}

// NodeClaim returns a NodeClaim as the API server has it, or nil if it no longer exists. It is never reused.
func (s *Snapshot) NodeClaim(ctx context.Context, name string) (*v1.NodeClaim, error) {
	nc := &v1.NodeClaim{}
	if err := s.ch.kubeClient.Get(ctx, types.NamespacedName{Name: name}, nc); err != nil {
		if client.IgnoreNotFound(err) != nil {
			return nil, err
		}
		return nil, nil
	}
	return nc, nil
}

// sync records changes to NodePools and PDBs whose informers aren't running (state.Cluster.Tracks), by listing them
// and comparing what it saw last time, so that results that read them see their changes. In the operator both
// informers run and sync lists nothing.
func (v *view) sync(ctx context.Context, kubeClient client.Client) {
	if v.frozen {
		return
	}
	v.syncMu.Lock()
	defer v.syncMu.Unlock()
	if !v.cluster.Tracks(state.KindNodePoolSpec) {
		list := &v1.NodePoolList{}
		if err := kubeClient.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
			log.FromContext(ctx).V(1).Error(err, "listing nodepools")
			v.cluster.Changed(state.NodePoolSpecKey("*"))
		} else {
			seen := make(map[string]string, len(list.Items))
			var keys []state.Key
			for i := range list.Items {
				np := &list.Items[i]
				seen[np.Name] = np.ResourceVersion
				if v.seenPools[np.Name] != np.ResourceVersion {
					keys = append(keys, state.NodePoolSpecKey(np.Name))
				}
			}
			for name := range v.seenPools {
				if _, ok := seen[name]; !ok {
					keys = append(keys, state.NodePoolSpecKey(name))
				}
			}
			if v.seenPools == nil || len(keys) > 0 {
				v.cluster.Changed(append(keys, state.NodePoolSpecKey("*"))...)
			}
			v.seenPools = seen
		}
	}
	if !v.cluster.Tracks(state.KindPDB) {
		list := &policyv1.PodDisruptionBudgetList{}
		if err := kubeClient.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
			log.FromContext(ctx).V(1).Error(err, "listing poddisruptionbudgets")
			v.cluster.Changed(state.PDBKey(types.NamespacedName{Name: "*"}))
			return
		}
		seen := make(map[types.NamespacedName]seenPDB, len(list.Items))
		var keys []state.Key
		for i := range list.Items {
			p := &list.Items[i]
			nn := client.ObjectKeyFromObject(p)
			seen[nn] = seenPDB{resourceVersion: p.ResourceVersion, generation: p.Generation}
			old, ok := v.seenPDBs[nn]
			if !ok || old.generation != p.Generation {
				keys = append(keys, state.PDBKey(nn), state.PDBInNamespaceKey(nn.Namespace))
			} else if old.resourceVersion != p.ResourceVersion {
				keys = append(keys, state.PDBKey(nn))
			}
		}
		for nn := range v.seenPDBs {
			if _, ok := seen[nn]; !ok {
				keys = append(keys, state.PDBKey(nn), state.PDBInNamespaceKey(nn.Namespace))
			}
		}
		if v.seenPDBs == nil || len(keys) > 0 {
			v.cluster.Changed(append(keys, state.PDBKey(types.NamespacedName{Name: "*"}))...)
		}
		v.seenPDBs = seen
	}
}

// Round is one execution round: one call to Executor.Execute. Every check in the round reads the shared view with the
// clock fixed at the round's start; the plan's wait starts the round again.
type Round struct {
	checks Checks
	// executing returns the existing nodes the moves executing now, other than the given one, use.
	executing func(self uuid.UUID) sets.Set[string]
	// claim claims destinations into a move's footprint (Executor.claim).
	claim func(m *Move, used sets.Set[string], at uint64) error
	// rank is each move's position in the round's ExecutionOrder, and awaiting the moves that will ask for budget and
	// haven't been admitted yet. The executor's lock guards both.
	rank     map[*Move]int
	awaiting map[*Move]bool
	mu       sync.Mutex
	now      time.Time
}

func newRound(checks Checks, executing func(self uuid.UUID) sets.Set[string]) *Round {
	return &Round{checks: checks, executing: executing, rank: map[*Move]int{}, awaiting: map[*Move]bool{}, now: checks.clock.Now()}
}

// Snapshot returns a snapshot of the shared view with the clock fixed at the round's start. A nil round has none.
func (r *Round) Snapshot(ctx context.Context) *Snapshot {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	now := r.now
	r.mu.Unlock()
	s := r.checks.snapshotAt(now)
	s.v.sync(ctx, r.checks.kubeClient)
	if r.executing != nil {
		s.executing = r.executing
	}
	s.claimer = r.claim
	return s
}

// restart starts the round again after the plan's wait, so the waiting moves' first checks read the cluster, and the
// clock, as they are after it.
func (r *Round) restart() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.now = r.checks.clock.Now()
}

// readOf is what the stored value under k read, if there is one.
func (s *Snapshot) readOf(k viewKey) read {
	s.v.mu.RLock()
	defer s.v.mu.RUnlock()
	e, ok := s.v.entries[k]
	if !ok {
		return read{}
	}
	return read{keys: e.keys, kinds: e.kinds, clock: !e.until.IsZero()}
}

// competition is the push side of invalidation: the existing nodes stored destinations passes placed their moves' pods
// on (the footprints' Destinations), each with the moves and the version their pass was read at. A pending pod that
// appears or changes and could compete for one of those nodes invalidates those moves' passes. cursor is the last
// version of the pending-pod change log already pushed.
type competition struct {
	mu     sync.Mutex
	cursor uint64
	byNode map[string]map[*Move]uint64
}

// watchDestinations indexes a move's stored destinations pass, read at version at, by the nodes it placed pods on.
// Changes between at and the cursor were pushed before the move was indexed, so they are tested against it now.
func (v *view) watchDestinations(ctx context.Context, s *Snapshot, m *Move, nodes sets.Set[string], at uint64) {
	c := &v.competition
	c.mu.Lock()
	defer c.mu.Unlock()
	v.unwatchLocked(m)
	if nodes.Len() == 0 {
		return
	}
	changes, complete := v.cluster.PendingChangesSince(at)
	if !complete {
		m.invalidate(CheckDestinations)
		return
	}
	for _, p := range s.pendingPods(ctx, lo.Filter(changes, func(ch state.PendingChange, _ int) bool { return ch.Version <= c.cursor })) {
		if lo.SomeBy(nodes.UnsortedList(), func(n string) bool { sn, _ := s.node(n); return competes(p, sn) }) {
			m.invalidate(CheckDestinations)
			return
		}
	}
	if c.byNode == nil {
		c.byNode = map[string]map[*Move]uint64{}
	}
	for n := range nodes {
		if c.byNode[n] == nil {
			c.byNode[n] = map[*Move]uint64{}
		}
		c.byNode[n][m] = at
	}
}

// unwatch drops a move from the index, once its checks before steps 1 and 2 are done.
func (v *view) unwatch(m *Move) {
	v.competition.mu.Lock()
	defer v.competition.mu.Unlock()
	v.unwatchLocked(m)
}

func (v *view) unwatchLocked(m *Move) {
	for n, moves := range v.competition.byNode {
		delete(moves, m)
		if len(moves) == 0 {
			delete(v.competition.byNode, n)
		}
	}
}

// pushPendingChanges pushes the pending-pod changes since the cursor through the index: a pod that is still pending
// and could compete for an indexed node (competes) invalidates the passes of that node's moves read before the change.
// If the change log no longer reaches back to the cursor, every indexed pass is invalidated.
func (v *view) pushPendingChanges(ctx context.Context, s *Snapshot) {
	c := &v.competition
	c.mu.Lock()
	defer c.mu.Unlock()
	changes, complete := v.cluster.PendingChangesSince(c.cursor)
	if len(changes) > 0 {
		c.cursor = changes[len(changes)-1].Version
	}
	if !complete {
		for _, moves := range c.byNode {
			for m := range moves {
				m.invalidate(CheckDestinations)
			}
		}
		c.byNode = nil
		return
	}
	if len(c.byNode) == 0 {
		return
	}
	latest := map[types.NamespacedName]uint64{}
	for _, ch := range changes {
		latest[ch.Pod] = ch.Version
	}
	for _, p := range s.pendingPods(ctx, changes) {
		version := latest[client.ObjectKeyFromObject(p)]
		for n, moves := range c.byNode {
			sn, _ := s.node(n)
			if !competes(p, sn) {
				continue
			}
			for m, at := range moves {
				if version > at {
					count("invalidations/competing-pending-pod-pushed")
					m.invalidate(CheckDestinations)
					delete(moves, m)
				}
			}
		}
	}
}

// pendingPods returns the pods named by changes that exist and are still unbound. A pod that was deleted or bound
// can only free room on the indexed nodes, or changed a node's key if it bound to one.
func (s *Snapshot) pendingPods(ctx context.Context, changes []state.PendingChange) []*corev1.Pod {
	var out []*corev1.Pod
	for _, nn := range lo.Uniq(lo.Map(changes, func(ch state.PendingChange, _ int) types.NamespacedName { return ch.Pod })) {
		p := &corev1.Pod{}
		if err := s.ch.kubeClient.Get(ctx, nn, p); err != nil || p.Spec.NodeName != "" {
			continue
		}
		out = append(out, p)
	}
	return out
}

// claim claims the existing nodes a destinations check placed a move's pods on into its footprint. An execution
// round's snapshots claim through the executor (Executor.claim); outside a round nothing else executes.
func (s *Snapshot) claim(m *Move, used sets.Set[string], at uint64) error {
	if s.claimer != nil {
		return s.claimer(m, used, at)
	}
	if taken := used.Intersection(s.executing(m.ID)); taken.Len() > 0 {
		return fail("the move's pods were placed on nodes another executing move is using: %v", sets.List(taken))
	}
	m.Claim(used)
	return nil
}
