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
	"math"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Names of the checks a predicate is built from. They label FailedValidationsTotal and ConsolidationRejected events.
const (
	CheckSources      = "sources"
	CheckPods         = "pods"
	CheckBudget       = "budget"
	CheckLimits       = "limits"
	CheckPending      = "pending"
	CheckDestinations = "destinations"
	CheckBalanced     = "balanced"
	CheckBackoff      = "backoff"
	CheckRebootable   = "rebootable"
	CheckNone         = "not-rechecked"
)

// Check is one named part of a move's predicate. It rechecks one thing the move depends on, before the steps it lists,
// reading the snapshot it is given. Run returns a failure made with fail or failed when the move should stop; any
// other error is an error checking.
type Check struct {
	Name  string
	Steps []Step
	Run   func(ctx context.Context, s *Snapshot, m *Move, step Step) error
	// claims marks a check that, before step 1, adds the existing nodes it placed the move's pods on to the move's
	// footprint (Destinations). The executor runs such checks one at a time.
	claims bool
	// from takes a snapshot when the check runs outside an execution round (step 3).
	from *Checks
}

// checkFailure marks an error from a check's Run as "the move should stop", as opposed to an error checking.
type checkFailure struct{ err error }

func (f *checkFailure) Error() string { return f.err.Error() }
func (f *checkFailure) Unwrap() error { return f.err }

func fail(format string, args ...any) error { return &checkFailure{err: fmt.Errorf(format, args...)} }
func failed(err error) error                { return &checkFailure{err: err} }

var beforeSteps1And2 = []Step{StepTaint, StepLaunch}

// Checks builds the named checks generators put in their moves' predicates, and the snapshots they read. It holds
// the clients they read with.
type Checks struct {
	clock         clock.Clock
	cluster       *state.Cluster
	kubeClient    client.Client
	provisioner   *provisioning.Provisioner
	cloudProvider cloudprovider.CloudProvider
	recorder      events.Recorder
	queue         *Queue
	clusterCost   *cost.ClusterCost
}

func NewChecks(clk clock.Clock, cluster *state.Cluster, kubeClient client.Client, provisioner *provisioning.Provisioner,
	cloudProvider cloudprovider.CloudProvider, recorder events.Recorder, queue *Queue, clusterCost *cost.ClusterCost) Checks {
	return Checks{clock: clk, cluster: cluster, kubeClient: kubeClient, provisioner: provisioner, cloudProvider: cloudProvider,
		recorder: recorder, queue: queue, clusterCost: clusterCost}
}

// check builds a check that takes its snapshot from ch when it runs outside an execution round.
func (ch Checks) check(name string, steps []Step, run func(ctx context.Context, s *Snapshot, m *Move, step Step) error) Check {
	return Check{Name: name, Steps: steps, Run: run, from: &ch}
}

// NotRechecked is the check of a move that is deliberately not rechecked before any step. why says why. It runs
// before no step, so the executor runs the move at once, without waiting for other moves.
func NotRechecked(why string) Check {
	return Check{Name: CheckNone + ": " + why}
}

// runsBefore reports whether any of a predicate's checks runs before step.
func runsBefore(predicate []Check, step Step) bool {
	return lo.SomeBy(predicate, func(c Check) bool { return lo.Contains(c.Steps, step) })
}

// claims reports whether any of a predicate's checks claims destinations before step 1.
func claims(predicate []Check) bool {
	return lo.SomeBy(predicate, func(c Check) bool { return c.claims })
}

// Sources: each of the move's sources is still a candidate in the snapshot (Snapshot.Source): an existing node is
// still a candidate of the move's class (no do-not-disrupt pods, PDBs allow eviction, not nominated, not already being
// disrupted) and filter still accepts it; an in-flight NodeClaim is still in flight with no pods bound to it.
func (ch Checks) Sources(filter CandidateFilter) Check {
	return ch.check(CheckSources, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		for _, src := range m.Sources() {
			cand, err := s.Source(ctx, src, m.Class())
			if err != nil {
				return err
			}
			// The filter may annotate the candidate (repair records its policy result), so it gets a copy: the
			// snapshot's candidate is shared by every check that reads it.
			cp := *cand
			if !src.InFlight() && filter != nil && !filter(ctx, &cp) {
				return fail("node %s is no longer a candidate", cand.Name())
			}
		}
		return nil
	})
}

// Budget: the disruption budgets for the move's reason still cover its sources in each NodePool. As in
// BuildDisruptionBudgetMapping, only initialized sources count against a budget; for the Unhealthy reason (repair),
// NotReady nodes don't consume the budget either.
func (ch Checks) Budget() Check {
	return ch.check(CheckBudget, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		budgets, err := s.Budgets(ctx, m.Reason())
		if err != nil {
			return err
		}
		if err := BudgetAllows(budgets, m.Sources(), m.Reason()); err != nil {
			return failed(err)
		}
		return nil
	})
}

// BudgetAllows says whether NodePools' remaining disruption budgets cover deleting sources.
func BudgetAllows(budgets map[string]int, sources []*Candidate, reason v1.DisruptionReason) error {
	for pool, n := range budgetNeed(sources) {
		if budgets[pool] < n {
			return fmt.Errorf("NodePool %s allows %d more %s disruptions, the move needs %d", pool, budgets[pool], strings.ToLower(string(reason)), n)
		}
	}
	return nil
}

// budgetNeed is how many disruptions deleting sources takes from each NodePool's budget. Uninitialized sources run no
// workload, so they neither need nor consume budget.
func budgetNeed(sources []*Candidate) map[string]int {
	return lo.MapValues(poolShares(lo.Filter(sources, func(c *Candidate, _ int) bool { return c.Initialized() })),
		func(s poolShare, _ string) int { return s.nodes })
}

// Limits: the NodePools the move launches in are not over their limits, the check Provisioner.Create makes before it
// creates each NodeClaim; and a static NodePool has room under its node limit for every static NodeClaim the move
// launches. The queue reserves that room just before it creates them.
func (ch Checks) Limits() Check {
	return ch.check(CheckLimits, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		for pool, launches := range lo.GroupBy(m.Launches(), func(r *Replacement) string { return r.NodePoolName }) {
			np, err := s.NodePool(ctx, pool)
			if err != nil {
				return err
			}
			if np == nil {
				return fail("NodePool %s was deleted", pool)
			}
			resources, used := s.poolUsage(pool)
			if err := np.Spec.Limits.ExceededBy(resources); err != nil {
				return fail("NodePool %s, %w", pool, err)
			}
			static := int64(len(lo.Filter(launches, func(r *Replacement, _ int) bool { return r.IsStaticNodeClaim })))
			if static == 0 {
				continue
			}
			if room := max(nodeLimit(np)-used, 0); room < static {
				return fail("static NodePool %s has room for %d more nodes, the move launches %d", pool, room, static)
			}
		}
		return nil
	})
}

// nodeLimit is a NodePool's node limit, or no limit.
func nodeLimit(np *v1.NodePool) int64 {
	limit, ok := np.Spec.Limits[resources.Node]
	return lo.Ternary(ok, limit.Value(), int64(math.MaxInt64))
}

// Pending: every pending pod the move binds is still pending.
func (ch Checks) Pending() Check {
	return ch.check(CheckPending, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		pods, err := s.PendingPods(ctx)
		if err != nil {
			return err
		}
		pending := sets.New(lo.Map(pods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
		for _, a := range m.Of(BindPod) {
			if a.Pending && !pending.Has(a.Pod.UID) {
				return fail("pending pod %s was bound or deleted", klog.KObj(a.Pod))
			}
		}
		return nil
	})
}

// Destinations: the move's pods still have somewhere to go. It runs the scheduling simulation every method plans
// with, against the snapshot's nodes, pending pods and PDBs, for the move's current sources: their pods compete for
// capacity with pending pods and with pods on other deleting nodes, and topology spread, affinity, PDBs and DRA are
// handled as everywhere else. But it judges only the move's own pods (the sources' pods and the pending pods it
// binds). They must all be placed, on initialized nodes or on no more new nodes than the move launches. New nodes that
// hold only other pods are another move's business, so an unrelated pending pod that needs its own node doesn't stop
// the move. As today's validation, it also fails if the pods now fit with no new node, and a single replacement's
// instance types must still fit.
//
// Before step 1, the existing nodes it placed the move's pods on must not be in use by another executing move; they
// become part of the move's footprint.
func (ch Checks) Destinations() Check {
	c := ch.check(CheckDestinations, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, step Step) error {
		sources := make([]*Candidate, 0, len(m.Sources()))
		for _, src := range m.Sources() {
			cand, err := s.Source(ctx, src, m.Class())
			if err != nil {
				return err
			}
			sources = append(sources, cand)
		}
		sourcePods := sets.New[types.UID]()
		for _, c := range sources {
			for _, p := range c.ReschedulablePods() {
				sourcePods.Insert(p.UID)
			}
		}
		moving := sourcePods.Union(m.PendingPods())
		if moving.Len() == 0 {
			return nil
		}
		pending, err := s.PendingPods(ctx)
		if err != nil {
			return err
		}
		pdbs, err := s.PDBs(ctx)
		if err != nil {
			return err
		}
		results, err := simulateScheduling(ctx, ch.kubeClient, ch.provisioner, ch.clock, s.recorder, s.nodes, pending, pdbs,
			[]pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{}, sources...)
		if err != nil {
			return failed(err)
		}
		planned := lo.Map(m.Launches(), func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim })
		used, err := judgeDestinations(results, moving, planned)
		if err != nil {
			return failed(err)
		}
		placed := sets.New[types.UID]()
		for _, pods := range append(lo.Map(results.ExistingNodes, func(en *pscheduling.ExistingNode, _ int) []*corev1.Pod { return en.Pods }),
			lo.Map(results.NewNodeClaims, func(nc *pscheduling.NodeClaim, _ int) []*corev1.Pod { return nc.Pods })...) {
			for _, p := range pods {
				if sourcePods.Has(p.UID) {
					placed.Insert(p.UID)
				}
			}
		}
		m.markPlaced(placed)
		if step == StepTaint {
			if taken := used.Intersection(s.executing(m.ID)); taken.Len() > 0 {
				return fail("the move's pods were placed on nodes another executing move is using: %v", sets.List(taken))
			}
			m.Claim(used)
		}
		return nil
	})
	c.claims = true
	return c
}

// judgeDestinations applies the destinations rules to a simulation and returns the existing nodes it placed the
// move's pods on.
func judgeDestinations(results pscheduling.Results, moving sets.Set[types.UID], planned []*pscheduling.NodeClaim) (sets.Set[string], error) {
	for po, err := range results.PodErrors {
		if moving.Has(po.UID) {
			return nil, fmt.Errorf("pod %s no longer fits, %w", klog.KObj(po), err)
		}
	}
	holdsMovePod := func(pods []*corev1.Pod) bool {
		return lo.SomeBy(pods, func(po *corev1.Pod) bool { return moving.Has(po.UID) })
	}
	used := sets.New[string]()
	for _, en := range results.ExistingNodes {
		if holdsMovePod(en.Pods) {
			used.Insert(NodeKey(en.StateNode))
		}
	}
	got := lo.Filter(results.NewNodeClaims, func(nc *pscheduling.NodeClaim, _ int) bool { return holdsMovePod(nc.Pods) })
	switch {
	case len(got) > len(planned):
		return nil, fmt.Errorf("the pods need %d new nodes, the move launches %d", len(got), len(planned))
	case len(got) == 0 && len(planned) > 0:
		// As today's validation: the pods now fit without a new node, so there is a cheaper move.
		return nil, fmt.Errorf("the pods fit on existing nodes, the move launches %d", len(planned))
	case len(got) == 1 && len(planned) == 1:
		// As today's validation: the instance types the move launches must still be among those that fit.
		names := sets.New(lo.Map(got[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })...)
		if !lo.EveryBy(planned[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType) bool { return names.Has(it.Name) }) {
			return nil, fmt.Errorf("the move's instance types no longer fit its pods")
		}
	case len(got) > 0 && LaunchCost(got) > LaunchCost(planned)+1e-9:
		return nil, fmt.Errorf("the pods need new nodes costing %.4f/h, the move launches %.4f/h", LaunchCost(got), LaunchCost(planned))
	}
	return used, nil
}

// Pods, before step 3: the sources are tainted, so the only pods that can have arrived since step 2 tolerate the
// taint, and the queue evicts them with the rest. A pod the move didn't plan for that doesn't tolerate the taint bound
// before the taint landed; it stops the move unless a destinations check before step 1 or 2 placed it.
func (ch Checks) Pods() Check {
	return ch.check(CheckPods, []Step{StepDelete}, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		evicts := sets.New(lo.Map(m.Of(UnbindPod), func(a Action, _ int) types.UID { return a.Pod.UID })...)
		for _, src := range m.Sources() {
			sn, ok := s.node(NodeKey(src.StateNode))
			if !ok {
				continue
			}
			pods, err := s.NodePods(ctx, sn)
			if err != nil {
				return err
			}
			for _, po := range pods {
				if !podutils.IsReschedulable(po) || evicts.Has(po.UID) || m.wasPlaced(po.UID) {
					continue
				}
				if scheduling.Taints([]corev1.Taint{v1.DisruptedNoScheduleTaint}).ToleratesPod(po) != nil {
					return fail("pod %s bound to node %s before it was tainted and has no destination in the move", klog.KObj(po), po.Spec.NodeName)
				}
			}
		}
		return nil
	})
}

// Balanced: the move's savings still pass the Balanced check against the snapshot's NodePool totals, in every NodePool
// it deletes from if allPools, otherwise in those with the Balanced consolidation policy.
func (ch Checks) Balanced(allPools bool) Check {
	return ch.check(CheckBalanced, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		pools := poolShares(m.Sources())
		checked := lo.PickBy(pools, func(_ string, p poolShare) bool {
			return allPools || p.nodePool.Spec.Disruption.ConsolidationPolicy.IsBalanced()
		})
		if len(checked) == 0 {
			return nil
		}
		totals, err := s.Totals(ctx)
		if err != nil {
			return err
		}
		for pool, r := range ScorePools(m.Savings(), m.Sources(), totals) {
			if _, ok := checked[pool]; ok && !r.Approved() {
				return fail("NodePool %s scores %.3f, below the threshold %.3f", pool, r.Score(), r.Threshold())
			}
		}
		return nil
	})
}

// Backoff: none of the move's NodePools is backed off from drift after repeated failed replacements. The back-off
// state isn't cluster state, so its changes don't end a snapshot; the check reads it fresh instead.
func (ch Checks) Backoff() Check {
	return ch.check(CheckBackoff, beforeSteps1And2, func(ctx context.Context, _ *Snapshot, m *Move, _ Step) error {
		for _, p := range poolShares(m.Sources()) {
			if driftBackoffEnabled(ctx, ch.backoff()) && ch.backoff().IsBackedOff(p.nodePool) {
				return fail("NodePool %s is backed off from drift", p.nodePool.Name)
			}
		}
		return nil
	})
}

// Rebootable, before step 1: the source's NodeClaim, read from the API server because cluster state can lag, is not
// already rebooting or deleting, so it can be handed to the reboot controller.
func (ch Checks) Rebootable() Check {
	return ch.check(CheckRebootable, []Step{StepTaint}, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		for _, src := range m.Sources() {
			nc, err := s.NodeClaim(ctx, src.NodeClaim.Name)
			if err != nil {
				return err
			}
			if nc == nil || rebootingOrDeleting(nc) {
				return fail("node %s is already rebooting or deleting", src.Name())
			}
		}
		return nil
	})
}

// Snapshot is one reading of the cluster: its nodes and their NodePools' usage, read from cluster state when the
// snapshot is taken, and, read the first time a check asks for them, each node's candidate for a disruption class, the
// disruption budgets for a reason, the NodePool totals the Balanced score is computed against, the in-flight
// NodeClaims a joint move may cancel, the pending pods, the PDBs, each node's pods and NodeClaims from the API server.
// Every check that reads the same snapshot shares one reading. A snapshot keeps the NodePool objects, PDBs and queue
// membership it read for its whole life, since changes to them don't change cluster state's version; a round's wait
// ends its snapshot, and step 3 always reads a fresh one.
//
// Version is cluster state's change counter (state.Cluster.Version) when the snapshot was taken. An execution round
// shares one snapshot across its checks until cluster state changes; then the next check reads a new one (Round).
// A snapshot built for checks publishes no events.
type Snapshot struct {
	Version  uint64
	ch       Checks
	recorder events.Recorder
	// clock is fixed at the time the snapshot was taken, so every candidate gets the same disruption cost.
	clock clock.Clock
	nodes state.StateNodes
	byKey map[string]*state.StateNode
	// executing returns the existing nodes the moves executing now, other than the given one, use. Only an
	// execution round's snapshot has it.
	executing func(self uuid.UUID) sets.Set[string]

	mu         sync.Mutex
	usage      map[string]poolUsage
	pools      *nodePools
	pdbs       *pdb.Limits
	candidates map[string]map[string]candidateOrError
	budgets    map[v1.DisruptionReason]map[string]int
	totals     map[string]NodePoolTotals
	inFlight   map[string]*Candidate
	pending    []*corev1.Pod
	nodePods   map[string][]*corev1.Pod
	nodeClaims map[string]*v1.NodeClaim
}

type poolUsage struct {
	resources corev1.ResourceList
	nodes     int64
}

type nodePools struct {
	byName        map[string]*v1.NodePool
	instanceTypes map[string]map[string]*cloudprovider.InstanceType
}

type candidateOrError struct {
	candidate *Candidate
	err       error
}

// Snapshot takes a snapshot for checks. It publishes no events: rechecking a move is not planning it.
func (ch Checks) Snapshot() *Snapshot { return ch.snapshot(discardEvents{}) }

// discardEvents is the recorder of snapshots for checks.
type discardEvents struct{}

func (discardEvents) Publish(...events.Event) {}

// planningSnapshot takes a snapshot for planning, which publishes events (Blocked, Unconsolidatable) as today.
func (ch Checks) planningSnapshot() *Snapshot { return ch.snapshot(ch.recorder) }

func (ch Checks) snapshot(recorder events.Recorder) *Snapshot {
	// The version is read first: a change after it makes the snapshot newer than its version, never older.
	version := ch.cluster.Version()
	nodes := ch.cluster.DeepCopyNodes()
	s := &Snapshot{Version: version, ch: ch, recorder: recorder, clock: fixedNowClock{Clock: ch.clock, now: ch.clock.Now()},
		nodes: nodes, byKey: lo.KeyBy(nodes, NodeKey), executing: func(uuid.UUID) sets.Set[string] { return sets.New[string]() },
		usage: map[string]poolUsage{}}
	for _, pool := range lo.Uniq(lo.FilterMap(nodes, func(n *state.StateNode, _ int) (string, bool) {
		p, ok := n.Labels()[v1.NodePoolLabelKey]
		return p, ok
	})) {
		s.usage[pool] = s.readUsage(pool)
	}
	return s
}

func (s *Snapshot) readUsage(pool string) poolUsage {
	return poolUsage{resources: s.ch.cluster.NodePoolResourcesFor(pool), nodes: s.ch.cluster.NodePoolState.UsedNodeCount(pool)}
}

// poolUsage returns a NodePool's resources and the nodes counting against its node limit. A NodePool none of the
// snapshot's nodes belong to is read the first time it is asked for.
func (s *Snapshot) poolUsage(pool string) (corev1.ResourceList, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.usage[pool]
	if !ok {
		u = s.readUsage(pool)
		s.usage[pool] = u
	}
	return u.resources, u.nodes
}

// node returns the snapshot's node for a NodeKey.
func (s *Snapshot) node(key string) (*state.StateNode, bool) {
	sn, ok := s.byKey[key]
	return sn, ok
}

func (s *Snapshot) lockedNodePools(ctx context.Context) (*nodePools, error) {
	if s.pools == nil {
		byName, its, err := BuildNodePoolMap(ctx, s.ch.kubeClient, s.ch.cloudProvider)
		if err != nil {
			return nil, err
		}
		s.pools = &nodePools{byName: byName, instanceTypes: its}
	}
	return s.pools, nil
}

// NodePool returns the snapshot's managed NodePool named name, or nil if there is none.
func (s *Snapshot) NodePool(ctx context.Context, name string) (*v1.NodePool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pools, err := s.lockedNodePools(ctx)
	if err != nil {
		return nil, err
	}
	return pools.byName[name], nil
}

func (s *Snapshot) lockedPDBs(ctx context.Context) (*pdb.Limits, error) {
	if s.pdbs == nil {
		pdbs, err := pdb.NewLimits(ctx, s.ch.kubeClient)
		if err != nil {
			return nil, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
		}
		s.pdbs = &pdbs
	}
	return s.pdbs, nil
}

// PDBs returns the PodDisruptionBudgets' limits.
func (s *Snapshot) PDBs(ctx context.Context) (*pdb.Limits, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lockedPDBs(ctx)
}

func (s *Snapshot) lockedCandidate(ctx context.Context, sn *state.StateNode, class string) (*Candidate, error) {
	if s.candidates == nil {
		s.candidates = map[string]map[string]candidateOrError{}
	}
	if s.candidates[class] == nil {
		s.candidates[class] = map[string]candidateOrError{}
	}
	key := NodeKey(sn)
	if c, ok := s.candidates[class][key]; ok {
		return c.candidate, c.err
	}
	pools, err := s.lockedNodePools(ctx)
	if err != nil {
		return nil, err
	}
	pdbs, err := s.lockedPDBs(ctx)
	if err != nil {
		return nil, err
	}
	cand, err := NewCandidate(ctx, s.ch.kubeClient, s.recorder, s.clock, sn, *pdbs, pools.byName, pools.instanceTypes, s.ch.queue, class)
	s.candidates[class][key] = candidateOrError{candidate: cand, err: err}
	return cand, err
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
	s.mu.Lock()
	defer s.mu.Unlock()
	// Reading the NodePools or PDBs can fail the whole listing; a node that isn't a candidate is skipped.
	if _, err := s.lockedNodePools(ctx); err != nil {
		return nil, err
	}
	if _, err := s.lockedPDBs(ctx); err != nil {
		return nil, err
	}
	var out []*Candidate
	for _, sn := range s.nodes {
		if c, err := s.lockedCandidate(ctx, sn, class); err == nil {
			out = append(out, c)
		}
	}
	return out, nil
}

// Source returns the current version of one of a move's sources, or a failure saying why it is no longer one. An
// existing node must still be a candidate of class; an in-flight NodeClaim must still be in flight (InFlight).
func (s *Snapshot) Source(ctx context.Context, src *Candidate, class string) (*Candidate, error) {
	if src.InFlight() {
		inFlight, err := s.InFlight(ctx)
		if err != nil {
			return nil, err
		}
		cand, ok := lo.Find(inFlight, func(c *Candidate) bool { return c.NodeClaim.Name == src.NodeClaim.Name })
		if !ok {
			return nil, fail("NodeClaim %s is no longer in flight with no pods bound to it", src.NodeClaim.Name)
		}
		return cand, nil
	}
	sn, ok := s.node(NodeKey(src.StateNode))
	if !ok {
		return nil, fail("node %s no longer exists", NodeKey(src.StateNode))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cand, err := s.lockedCandidate(ctx, sn, class)
	if err != nil {
		return nil, failed(err)
	}
	return cand, nil
}

// Budgets returns the disruption budgets left for reason in each NodePool (disruptionBudgets).
func (s *Snapshot) Budgets(ctx context.Context, reason v1.DisruptionReason) (map[string]int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.budgets[reason]; ok {
		return b, nil
	}
	pools, err := s.lockedNodePools(ctx)
	if err != nil {
		return nil, err
	}
	b := disruptionBudgets(s.clock, lo.Values(pools.byName), s.nodes, reason)
	if s.budgets == nil {
		s.budgets = map[v1.DisruptionReason]map[string]int{}
	}
	s.budgets[reason] = b
	return b, nil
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.totals == nil {
		s.totals = poolTotals(ctx, candidates, s.nodes, inFlight, s.ch.clusterCost)
	}
	return s.totals, nil
}

func (s *Snapshot) lockedNodePods(ctx context.Context, sn *state.StateNode) ([]*corev1.Pod, error) {
	key := NodeKey(sn)
	if pods, ok := s.nodePods[key]; ok {
		return pods, nil
	}
	pods, err := sn.Pods(ctx, s.ch.kubeClient)
	if err != nil {
		return nil, fmt.Errorf("listing pods on %s, %w", sn.Name(), err)
	}
	if s.nodePods == nil {
		s.nodePods = map[string][]*corev1.Pod{}
	}
	s.nodePods[key] = pods
	return pods, nil
}

// NodePods returns the pods bound to one of the snapshot's nodes.
func (s *Snapshot) NodePods(ctx context.Context, sn *state.StateNode) ([]*corev1.Pod, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lockedNodePods(ctx, sn)
}

// InFlight returns the in-flight NodeClaims a joint move may cancel: NodeClaims in a dynamic NodePool with
// consolidation enabled that haven't initialized, aren't deleting, aren't the replacement of a move in the queue, and
// have no reschedulable pod bound to them. Cancelling one evicts nothing.
func (s *Snapshot) InFlight(ctx context.Context) ([]*Candidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inFlight == nil {
		pools, err := s.lockedNodePools(ctx)
		if err != nil {
			return nil, err
		}
		inFlight := map[string]*Candidate{}
		for _, sn := range s.nodes {
			if !sn.Managed() || sn.Initialized() || sn.Deleted() || sn.MarkedForDeletion() || s.ch.queue.IsLaunching(sn.NodeClaim.Name) {
				continue
			}
			np := pools.byName[sn.Labels()[v1.NodePoolLabelKey]]
			if np == nil || np.Spec.Replicas != nil || np.Spec.Disruption.ConsolidateAfter.Duration == nil {
				continue
			}
			pods, err := s.lockedNodePods(ctx, sn)
			if err != nil {
				return nil, err
			}
			if lo.SomeBy(pods, podutils.IsReschedulable) {
				continue
			}
			inFlight[sn.NodeClaim.Name] = NewInFlightCandidate(ctx, sn, np, pools.instanceTypes[np.Name])
		}
		s.inFlight = inFlight
	}
	return lo.Values(s.inFlight), nil
}

// PendingPods returns the pods waiting for a node, as the provisioner lists them for its simulations.
func (s *Snapshot) PendingPods(ctx context.Context) ([]*corev1.Pod, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		pods, err := s.ch.provisioner.GetPendingPods(ctx)
		if err != nil {
			return nil, fmt.Errorf("determining pending pods, %w", err)
		}
		s.pending = lo.Ternary(pods == nil, []*corev1.Pod{}, pods)
	}
	return s.pending, nil
}

// NodeClaim returns a NodeClaim as the API server has it, or nil if it no longer exists.
func (s *Snapshot) NodeClaim(ctx context.Context, name string) (*v1.NodeClaim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if nc, ok := s.nodeClaims[name]; ok {
		return nc, nil
	}
	nc := &v1.NodeClaim{}
	if err := s.ch.kubeClient.Get(ctx, types.NamespacedName{Name: name}, nc); err != nil {
		if client.IgnoreNotFound(err) != nil {
			return nil, err
		}
		nc = nil
	}
	if s.nodeClaims == nil {
		s.nodeClaims = map[string]*v1.NodeClaim{}
	}
	s.nodeClaims[name] = nc
	return nc, nil
}

// Round is one execution round: one call to Executor.Execute. Every check in the round reads the round's snapshot,
// until cluster state changes; then the next check reads a new one.
type Round struct {
	checks Checks
	// executing returns the existing nodes the moves executing now, other than the given one, use.
	executing func(self uuid.UUID) sets.Set[string]
	// rank is each move's position in the round's ExecutionOrder, and awaiting the moves that will ask for budget and
	// haven't been admitted yet. The executor's lock guards both.
	rank     map[*Move]int
	awaiting map[*Move]bool
	mu       sync.Mutex
	cur      *Snapshot
}

// Snapshot returns the round's snapshot, taking a new one if cluster state changed since it was taken. A nil round has
// none.
func (r *Round) Snapshot() *Snapshot {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cur == nil || r.cur.Version != r.checks.cluster.Version() {
		r.cur = r.checks.Snapshot()
		if r.executing != nil {
			r.cur.executing = r.executing
		}
	}
	return r.cur
}

// backoff is the drift back-off state the queue records outcomes in.
func (ch Checks) backoff() *nodepoolbackoff.State { return ch.queue.backoff }

// expire drops the round's snapshot, so the next check takes a new one.
func (r *Round) expire() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cur = nil
}
