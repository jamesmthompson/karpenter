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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// entry is one value a view computed. A frozen view keeps every value it computes; the shared view keeps only the values
// it reads once per round, valid for readers at the instant they were computed (until).
type entry struct {
	until time.Time
	value any
	err   error
}

type viewKey struct {
	kind string
	a, b string
}

// view is how checks and planning read the cluster. One view per cluster is shared by every check (sharedView): it
// reads every value afresh, except the NodePools' instance types, which it reads once per execution round (perRound). Planning and shadow recomputation use private, frozen views, which compute each
// value once, as a snapshot does. No value is kept for longer because of what it read: a check reads the cluster as
// it is.
type view struct {
	cluster *state.Cluster
	frozen  bool
	// nodes are a frozen view's nodes, copied from cluster state when it was made, or nil.
	nodes map[string]*state.StateNode

	mu      sync.RWMutex
	entries map[viewKey]*entry
	// computing are the values being computed now: a reader of one waits for it instead of computing it again.
	computing map[viewKey]chan struct{}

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
	return &view{cluster: cluster, frozen: frozen, entries: map[viewKey]*entry{}}
}

// frozenView is a private view of the cluster's nodes as they are now, copied at once, like a snapshot.
func frozenView(cluster *state.Cluster) *view {
	v := newView(cluster, true)
	v.nodes = lo.KeyBy(cluster.DeepCopyNodes(), func(n *state.StateNode) string { return n.ProviderID() })
	return v
}

// perRound are the kinds of values the shared view reads once per execution round: the NodePools' instance types,
// which the cloud provider can be slow to list. Every other value it reads afresh at each read.
var perRound = sets.New("nodepools")

// get returns the value under k for a reader at now: a frozen view's value as it first computed it; the shared
// view's value of a per-round kind if it was computed at now; otherwise the value as compute reads it now.
func (v *view) get(k viewKey, now time.Time, compute func() (any, error)) (any, error) {
	if !v.frozen && !perRound.Has(k.kind) {
		return compute()
	}
	for {
		v.mu.RLock()
		e, ok := v.entries[k]
		v.mu.RUnlock()
		if ok && (v.frozen || e.until.Equal(now)) {
			return e.value, e.err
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

		countf("view-computes/%s", k.kind)
		val, err := compute()
		v.mu.Lock()
		v.entries[k] = &entry{until: now, value: val, err: err}
		delete(v.computing, k)
		v.mu.Unlock()
		close(done)
		return val, err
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
	val, err := s.v.get(viewKey{kind: "members"}, s.now(), func() (any, error) {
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
		return m, nil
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
	n := s.v.cluster.DeepCopyNode(key)
	return n, n != nil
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

// nodePools returns the managed NodePools and their instance types. The shared view reads the NodePools at each read,
// and their instance types, which the cloud provider can be slow to list, once per execution round (perRound).
func (s *Snapshot) nodePools(ctx context.Context) (*nodePools, error) {
	val, err := s.v.get(viewKey{kind: "nodepools"}, s.now(), func() (any, error) {
		byName, its, err := BuildNodePoolMap(ctx, s.ch.kubeClient, s.ch.cloudProvider)
		return &nodePools{byName: byName, instanceTypes: its}, err
	})
	if err != nil {
		return nil, err
	}
	pools := val.(*nodePools)
	if s.v.frozen {
		return pools, nil
	}
	list, err := nodepoolutils.ListManaged(ctx, s.ch.kubeClient, s.ch.cloudProvider)
	if err != nil {
		return nil, fmt.Errorf("listing node pools, %w", err)
	}
	return &nodePools{byName: lo.KeyBy(list, func(np *v1.NodePool) string { return np.Name }), instanceTypes: pools.instanceTypes}, nil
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
	val, err := s.v.get(viewKey{kind: "pdbs"}, s.now(), func() (any, error) {
		limits, err := pdb.NewLimits(ctx, s.ch.kubeClient)
		if err != nil {
			return nil, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
		}
		return &limits, nil
	})
	if err != nil {
		return nil, err
	}
	return val.(*pdb.Limits), nil
}

// candidate returns the node's candidate of class, or the error saying why it isn't one, reading the NodePools and the
// PDBs once for it.
func (s *Snapshot) candidate(ctx context.Context, id, class string) (*Candidate, error) {
	pools, err := s.nodePools(ctx)
	if err != nil {
		return nil, err
	}
	pdbs, err := s.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	return s.candidateWith(ctx, id, class, pools, pdbs)
}

// candidateWith is candidate with the NodePools and PDBs it reads given, so that listing many candidates reads them
// once.
func (s *Snapshot) candidateWith(ctx context.Context, id, class string, pools *nodePools, pdbs *pdb.Limits) (*Candidate, error) {
	val, err := s.v.get(viewKey{kind: "candidate", a: id, b: class}, s.now(), func() (any, error) {
		sn, ok := s.node(id)
		if !ok {
			return nil, fmt.Errorf("node %s no longer exists", id)
		}
		return NewCandidate(ctx, s.ch.kubeClient, s.recorder, s.clock, sn, *pdbs, pools.byName, pools.instanceTypes, s.ch.queue, class)
	})
	if val == nil {
		return nil, err
	}
	return val.(*Candidate), err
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
	m, err := s.members()
	if err != nil {
		return nil, err
	}
	return s.candidatesOf(ctx, m.all, class)
}

// candidatesOf returns the candidates of class among the nodes with provider IDs ids. Reading the NodePools or PDBs can
// fail the whole listing; a node that isn't a candidate is skipped.
func (s *Snapshot) candidatesOf(ctx context.Context, ids []string, class string) ([]*Candidate, error) {
	pools, err := s.nodePools(ctx)
	if err != nil {
		return nil, err
	}
	pdbs, err := s.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	var out []*Candidate
	for _, id := range ids {
		if c, err := s.candidateWith(ctx, id, class, pools, pdbs); err == nil {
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

// Budgets returns the disruption budgets left for reason in each NodePool (disruptionBudgets). The shared view reads
// each NodePool's budget count as cluster state keeps it (state.Cluster.BudgetCount), so a read costs O(NodePools)
// and waits for no other reader; a frozen view counts its own copies.
func (s *Snapshot) Budgets(ctx context.Context, reason v1.DisruptionReason) (map[string]int, error) {
	pools, err := s.nodePools(ctx)
	if err != nil {
		return nil, err
	}
	var m *members
	if s.v.frozen {
		if m, err = s.members(); err != nil {
			return nil, err
		}
	} else if shadowEnabled() {
		shadowCompared.Add(1)
		if err := s.ch.cluster.VerifyBudgetCounts(); err != nil {
			shadowMismatch("budget counts: %v", err)
		}
	}
	out := make(map[string]int, len(pools.byName))
	for name, np := range pools.byName {
		var numNodes, disrupting int
		if s.v.frozen {
			numNodes, disrupting = s.poolBudgetStats(name, m.byPool[name], reason)
		} else {
			count := s.ch.cluster.BudgetCount(name)
			numNodes, disrupting = count.Nodes, count.DisruptingFor(reason)
		}
		out[name] = max(np.MustGetAllowedDisruptions(s.clock, numNodes, reason)-disrupting, 0)
	}
	return out, nil
}

// poolBudgetStats counts a frozen view's copies of a NodePool's nodes towards its disruption budgets, and those already
// being disrupted (NodePoolStatsFromNodes).
func (s *Snapshot) poolBudgetStats(pool string, ids []string, reason v1.DisruptionReason) (numNodes, disrupting int) {
	for _, id := range ids {
		n, ok := s.v.nodes[id]
		if !ok || n.Labels()[v1.NodePoolLabelKey] != pool {
			continue
		}
		if counts, disrupts := budgetFacts(n, reason); counts {
			numNodes++
			if disrupts {
				disrupting++
			}
		}
	}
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

// TotalsFor is Totals for the NodePools named, from their own nodes only. A NodePool's totals are sums over its nodes,
// so they are the same as Totals gives for it.
func (s *Snapshot) TotalsFor(ctx context.Context, pools sets.Set[string]) (map[string]NodePoolTotals, error) {
	m, err := s.members()
	if err != nil {
		return nil, err
	}
	ids := lo.FlatMap(sets.List(pools), func(p string, _ int) []string { return m.byPool[p] })
	candidates, err := s.candidatesOf(ctx, ids, GracefulDisruptionClass)
	if err != nil {
		return nil, err
	}
	inFlight, err := s.inFlightOf(ctx, ids)
	if err != nil {
		return nil, err
	}
	return lo.PickBy(poolTotals(ctx, candidates, s.nodesOf(ids), inFlight, s.ch.clusterCost), func(p string, _ NodePoolTotals) bool {
		return pools.Has(p)
	}), nil
}

// NodePods returns the pods bound to one of the view's nodes.
func (s *Snapshot) NodePods(ctx context.Context, sn *state.StateNode) ([]*corev1.Pod, error) {
	val, err := s.v.get(viewKey{kind: "nodepods", a: NodeKey(sn)}, s.now(), func() (any, error) {
		pods, err := sn.Pods(ctx, s.ch.kubeClient)
		if err != nil {
			return nil, fmt.Errorf("listing pods on %s, %w", sn.Name(), err)
		}
		return pods, nil
	})
	if err != nil {
		return nil, err
	}
	return val.([]*corev1.Pod), nil
}

// inFlight returns the node's in-flight candidate, or nil if it isn't one (InFlight).
func (s *Snapshot) inFlight(ctx context.Context, id string) (*Candidate, error) {
	val, err := s.v.get(viewKey{kind: "inflight", a: id}, s.now(), func() (any, error) {
		sn, ok := s.node(id)
		if !ok || !sn.Managed() || sn.Initialized() || sn.Deleted() || sn.MarkedForDeletion() {
			return (*Candidate)(nil), nil
		}
		if s.ch.queue.IsLaunching(sn.NodeClaim.Name) {
			return (*Candidate)(nil), nil
		}
		pools, err := s.nodePools(ctx)
		if err != nil {
			return nil, err
		}
		np := pools.byName[sn.Labels()[v1.NodePoolLabelKey]]
		if np == nil || np.Spec.Replicas != nil || np.Spec.Disruption.ConsolidateAfter.Duration == nil {
			return (*Candidate)(nil), nil
		}
		pods, err := s.NodePods(ctx, sn)
		if err != nil {
			return nil, err
		}
		if lo.SomeBy(pods, podutils.IsReschedulable) {
			return (*Candidate)(nil), nil
		}
		return NewInFlightCandidate(ctx, sn, np, pools.instanceTypes[np.Name]), nil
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
	return s.inFlightOf(ctx, m.all)
}

// inFlightOf returns the in-flight NodeClaims among the nodes with provider IDs ids (InFlight).
func (s *Snapshot) inFlightOf(ctx context.Context, ids []string) ([]*Candidate, error) {
	var out []*Candidate
	for _, id := range ids {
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

// PendingPods returns the pods waiting for a node, as the provisioner lists them for its simulations.
func (s *Snapshot) PendingPods(ctx context.Context) ([]*corev1.Pod, error) {
	val, err := s.v.get(viewKey{kind: "pending"}, s.now(), func() (any, error) {
		pods, err := s.ch.provisioner.GetPendingPods(ctx)
		if err != nil {
			return nil, fmt.Errorf("determining pending pods, %w", err)
		}
		return lo.Ternary(pods == nil, []*corev1.Pod{}, pods), nil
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

// claim claims the existing nodes a destinations check placed a move's pods on into its footprint. An execution
// round's snapshots claim through the executor (Executor.claim); outside a round nothing else executes.
func (s *Snapshot) claim(m *Move, used sets.Set[string], at uint64) error {
	if s.claimer != nil {
		return s.claimer(m, used, at)
	}
	if taken := used.Intersection(s.executing(m.ID)); taken.Len() > 0 {
		return failed(&claimRefusedError{fmt.Errorf("the move's pods were placed on nodes another executing move is using: %v", sets.List(taken))})
	}
	m.Claim(used)
	return nil
}
