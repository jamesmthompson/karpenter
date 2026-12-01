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
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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
	CheckReadyNoLater = "ready-no-later"
	CheckNone         = "not-rechecked"
)

// Check is one named part of a move's predicate. It rechecks one thing the move depends on, before the steps it lists,
// reading the snapshot it is given. Run returns a failure made with fail or failed when the move should stop; any
// other error is an error checking.
//
// Keys says what a passing Run read: the keys and whole kinds of keys of cluster state, and whether it depends on the
// clock. Move.Check re-validates them at the end of the step. A check that stores keeps its pass, and Move.Check
// reuses it at a later step while none of those keys changed (or a changed key's fingerprint is the same) and the
// clock is the same. A check without Keys reads nothing in cluster state (backoff) or must always read afresh
// (rebootable), and always runs.
type Check struct {
	Name  string
	Steps []Step
	Run   func(ctx context.Context, s *Snapshot, m *Move, step Step) error
	Keys  func(ctx context.Context, s *Snapshot, m *Move) read
	store bool
	// from is how a check reads the shared view when it runs outside an execution round (step 3, tests).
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

// Sources: each of the move's sources is still a candidate in the snapshot (Snapshot.Source): an existing node is
// still a candidate of the move's class (no do-not-disrupt pods, PDBs allow eviction, not nominated, not already being
// disrupted) and filter still accepts it; an in-flight NodeClaim is still in flight with no pods bound to it.
func (ch Checks) Sources(filter CandidateFilter) Check {
	c := ch.check(CheckSources, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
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
	c.Keys = func(_ context.Context, s *Snapshot, m *Move) read { return sourceKeys(s, m) }
	c.store = true
	return c
}

// Budget: the disruption budgets for the move's reason still cover its sources in each NodePool. As in
// BuildDisruptionBudgetMapping, only initialized sources count against a budget; for the Unhealthy reason (repair),
// NotReady nodes don't consume the budget either.
func (ch Checks) Budget() Check {
	c := ch.check(CheckBudget, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		budgets, err := s.Budgets(ctx, m.Reason())
		if err != nil {
			return err
		}
		if err := BudgetAllows(budgets, m.Sources(), m.Reason()); err != nil {
			return failed(err)
		}
		return nil
	})
	c.Keys = func(_ context.Context, _ *Snapshot, m *Move) read {
		r := read{clock: true, keys: []state.Key{state.NodeSetKey}}
		for pool := range budgetNeed(m.Sources()) {
			r.keys = append(r.keys, state.PoolKey(pool), state.NodePoolSpecKey(pool))
		}
		return r
	}
	c.store = true
	return c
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
	c := ch.check(CheckLimits, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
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
	c.Keys = func(_ context.Context, _ *Snapshot, m *Move) read {
		var r read
		for _, l := range m.Launches() {
			r.keys = append(r.keys, state.PoolKey(l.NodePoolName), state.NodePoolSpecKey(l.NodePoolName))
		}
		return r
	}
	return c
}

// nodeLimit is a NodePool's node limit, or no limit.
func nodeLimit(np *v1.NodePool) int64 {
	limit, ok := np.Spec.Limits[resources.Node]
	return lo.Ternary(ok, limit.Value(), int64(math.MaxInt64))
}

// Pending: every pending pod the move binds is still pending.
func (ch Checks) Pending() Check {
	c := ch.check(CheckPending, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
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
	c.Keys = func(_ context.Context, _ *Snapshot, m *Move) read {
		r := read{clock: true}
		for _, a := range m.Of(BindPod) {
			if a.Pending {
				r.keys = append(r.keys, state.PendingPodKey(client.ObjectKeyFromObject(a.Pod)))
			}
		}
		return r
	}
	return c
}

// Destinations: the move's pods still have somewhere to go. It runs the scheduling simulation every method plans
// with, against the view's nodes, pending pods and PDBs, for the move's current sources: their pods compete for
// capacity with pending pods and with pods on other deleting nodes, and topology spread, affinity, PDBs and DRA are
// handled as everywhere else. But it judges only the move's own pods (the sources' pods and the pending pods it
// binds). They must all be placed, on initialized nodes or on no more new nodes than the move launches. New nodes that
// hold only other pods are another move's business, so an unrelated pending pod that needs its own node doesn't stop
// the move. As today's validation, it also fails if the pods now fit with no new node, and a single replacement's
// instance types must still fit.
//
// The simulation reads the whole cluster, but its result for the move's pods depends on less (destinationReads): the
// existing nodes it placed them on, the sources, the pods' PDBs and, for pods with topology spread or pod (anti-)
// affinity, their namespaces, the pending pods the move binds, and the launches' NodePools and instance types. A pass
// is reused while none of those changed and no pending pod that could compete for the same nodes appeared or
// changed (view.pushPendingChanges). Whether the pods now fit with no new node is re-judged only when the simulation
// re-runs.
//
// Before step 1, the existing nodes it placed the move's pods on are claimed into the move's footprint. The claim
// refuses nodes another executing move uses, which stops the move, and nodes another move claimed since the
// simulation began, which re-runs the check once (Executor.claim). Destinations checks run in parallel; only the
// claim is serialized.
func (ch Checks) Destinations() Check {
	c := ch.check(CheckDestinations, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, step Step) error {
		for attempt := 0; ; attempt++ {
			at := ch.cluster.Version()
			used, err := ch.destinations(ctx, s, m)
			if err != nil || step != StepTaint || s.dry {
				return err
			}
			err = s.claim(m, used, at)
			var since *claimedSinceError
			if !errors.As(err, &since) {
				return err
			}
			if attempt > 0 {
				return fail("another move claimed nodes the move's pods were placed on while it was checked: %v", since.nodes)
			}
			count("claim-reruns")
		}
	})
	c.Keys = func(_ context.Context, _ *Snapshot, m *Move) read { return m.destinationKeys() }
	c.store = true
	return c
}

// destinations runs the simulation for the move's pods, judges it, records what its result depends on, and returns
// the existing nodes it placed them on.
func (ch Checks) destinations(ctx context.Context, s *Snapshot, m *Move) (sets.Set[string], error) {
	sources := make([]*Candidate, 0, len(m.Sources()))
	for _, src := range m.Sources() {
		cand, err := s.Source(ctx, src, m.Class())
		if err != nil {
			return nil, err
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
		if !s.dry {
			m.setDestinations(destinationReads(m, sources, nil, nil, nil), nil, nil)
		}
		return sets.New[string](), nil
	}
	pending, err := s.PendingPods(ctx)
	if err != nil {
		return nil, err
	}
	pdbs, err := s.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	nodes, err := s.allNodes()
	if err != nil {
		return nil, err
	}
	results, err := simulateScheduling(ctx, ch.kubeClient, ch.provisioner, ch.clock, s.recorder, nodes, pending, pdbs,
		[]pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{}, sources...)
	if err != nil {
		return nil, failed(err)
	}
	planned := lo.Map(m.Launches(), func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim })
	used, err := judgeDestinations(results, moving, planned)
	if err != nil {
		return nil, failed(err)
	}
	if s.dry {
		return used, nil
	}
	binds := lo.Filter(pending, func(p *corev1.Pod, _ int) bool { return m.PendingPods().Has(p.UID) })
	needs := map[string]corev1.ResourceList{}
	for _, en := range results.ExistingNodes {
		if id := NodeKey(en.StateNode); used.Has(id) {
			pods := lo.Filter(en.Pods, func(p *corev1.Pod, _ int) bool { return moving.Has(p.UID) })
			need := resources.RequestsForPods(pods...)
			need[corev1.ResourcePods] = *resource.NewQuantity(int64(len(pods)), resource.DecimalSI)
			needs[id] = need
		}
	}
	m.setDestinations(destinationReads(m, sources, binds, *pdbs, used), used, needs)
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
	return used, nil
}

// destinationReads is what a destinations result for the move's pods depends on: a node holding them (its sources and
// the existing nodes it placed them on), the pods themselves (the pending pods it binds), their PDBs, the namespaces of
// those with topology spread or pod (anti-)affinity, whose counts other pods there change, and the launches' NodePools
// and instance types and prices. A result for pods that use ResourceClaims is not reused: ResourceSlices record no
// keys.
func destinationReads(m *Move, sources []*Candidate, binds []*corev1.Pod, pdbs pdb.Limits, used sets.Set[string]) read {
	r := read{clock: true}
	pods := append(lo.FlatMap(sources, func(c *Candidate, _ int) []*corev1.Pod { return c.ReschedulablePods() }), binds...)
	for _, src := range m.Sources() {
		id := NodeKey(src.StateNode)
		r.keys = append(r.keys, state.NodeKey(id), state.QueueKey(id))
	}
	for _, d := range sets.List(used) {
		r.keys = append(r.keys, state.NodeKey(d))
	}
	for _, p := range binds {
		r.keys = append(r.keys, state.PendingPodKey(client.ObjectKeyFromObject(p)))
	}
	r.keys = append(r.keys, pdbKeys(pdbs, pods)...)
	for _, ns := range lo.Uniq(lo.FilterMap(pods, func(p *corev1.Pod, _ int) (string, bool) { return p.Namespace, hasTopology(p) })) {
		r.keys = append(r.keys, state.NamespaceKey(ns))
	}
	for _, pool := range lo.Uniq(lo.Map(m.Launches(), func(l *Replacement, _ int) string { return l.NodePoolName })) {
		r.keys = append(r.keys, state.NodePoolSpecKey(pool))
	}
	if len(m.Launches()) > 0 {
		r.keys = append(r.keys, state.InstanceTypesKey, state.PricingKey)
	}
	r.noStore = lo.SomeBy(pods, func(p *corev1.Pod) bool { return len(p.Spec.ResourceClaims) > 0 })
	return r
}

// hasTopology reports whether where a pod may go depends on other pods: topology spread or pod (anti-)affinity.
func hasTopology(p *corev1.Pod) bool {
	a := p.Spec.Affinity
	return len(p.Spec.TopologySpreadConstraints) > 0 || (a != nil && (a.PodAffinity != nil || a.PodAntiAffinity != nil))
}

// competes reports whether a pending pod could be placed on a node ahead of a move's pods. The test is conservative: it
// looks at taints and tolerations, the node selector and required node affinity, never capacity, so an unclear case
// competes.
func competes(p *corev1.Pod, n *state.StateNode) bool {
	if n == nil {
		return false
	}
	if scheduling.Taints(n.Taints()).ToleratesPod(p) != nil {
		return false
	}
	if a := p.Spec.Affinity; a != nil && a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil &&
		len(a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms) > 1 {
		return true
	}
	return scheduling.NewLabelRequirements(n.Labels()).Compatible(scheduling.NewStrictPodRequirements(p), scheduling.AllowUndefinedWellKnownLabels) == nil
}

// claimedSinceError says another move claimed some of the nodes after the check that would claim them began.
type claimedSinceError struct{ nodes []string }

func (e *claimedSinceError) Error() string {
	return fmt.Sprintf("nodes %v were claimed since the check began", e.nodes)
}

// sourceKeys are what the sources check read: for an existing source, what its candidate read (the node with its pods,
// its queue membership, its NodePool, its pods' PDBs) and the clock; for an in-flight NodeClaim, the node, whether a
// queued move launches it, and its NodePool.
func sourceKeys(s *Snapshot, m *Move) read {
	r := read{clock: true}
	for _, src := range m.Sources() {
		id := NodeKey(src.StateNode)
		kind := lo.Ternary(src.InFlight(), "inflight", "candidate")
		sub := s.readOf(viewKey{kind: kind, a: id, b: lo.Ternary(src.InFlight(), "", m.Class())})
		r.keys = append(r.keys, sub.keys...)
		r.kinds = append(r.kinds, sub.kinds...)
		r.keys = append(r.keys, state.NodeKey(id), state.QueueKey(id))
	}
	return r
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
		return nil, &optimalityError{err: fmt.Errorf("the pods fit on existing nodes, the move launches %d", len(planned))}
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
	c := ch.check(CheckPods, []Step{StepDelete}, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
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
	c.Keys = func(_ context.Context, _ *Snapshot, m *Move) read {
		return read{keys: lo.Map(m.Sources(), func(c *Candidate, _ int) state.Key { return state.NodeKey(NodeKey(c.StateNode)) })}
	}
	return c
}

// Balanced: the move's savings still pass the Balanced check against the snapshot's NodePool totals, in every NodePool
// it deletes from if allPools, otherwise in those with the Balanced consolidation policy.
func (ch Checks) Balanced(allPools bool) Check {
	c := ch.check(CheckBalanced, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		m.setBalancedAllPools(allPools)
		approved, score, err := balancedScore(ctx, s, m, allPools, !s.dry)
		if err != nil {
			return err
		}
		if !approved {
			return fail("the move scores %.3f, below the Balanced threshold", score)
		}
		return nil
	})
	c.Keys = func(_ context.Context, _ *Snapshot, m *Move) read {
		// The totals of a NodePool sum over its nodes' candidates, which also depend on PDBs and queue membership.
		r := read{clock: true, keys: []state.Key{state.NodeSetKey},
			kinds: []state.KeyKind{state.KindPDB, state.KindQueue, state.KindPricing, state.KindInstanceTypes}}
		for pool := range poolShares(m.Sources()) {
			r.keys = append(r.keys, state.PoolKey(pool), state.NodePoolSpecKey(pool))
		}
		return r
	}
	c.store = true
	return c
}

// balancedScore scores the move in the NodePools the balanced check checks (every NodePool it deletes from if
// allPools, otherwise the Balanced ones) against the view's current totals, with its savings and its sources' current
// disruption cost (a source that lost pods disrupts less), and reports whether every one approves and the lowest
// score. A move with no checked NodePool is approved. record keeps the score on the move.
func balancedScore(ctx context.Context, s *Snapshot, m *Move, allPools, record bool) (bool, float64, error) {
	checked := lo.PickBy(poolShares(m.Sources()), func(_ string, p poolShare) bool {
		return allPools || p.nodePool.Spec.Disruption.ConsolidationPolicy.IsBalanced()
	})
	if len(checked) == 0 {
		return true, 0, nil
	}
	totals, err := s.Totals(ctx)
	if err != nil {
		return false, 0, err
	}
	sources := lo.Map(m.Sources(), func(src *Candidate, _ int) *Candidate {
		if cur, err := s.Source(ctx, src, m.Class()); err == nil {
			return cur
		}
		return src
	})
	scores := lo.PickBy(ScorePools(m.Savings(), sources, totals), func(pool string, _ ScoreResult) bool { _, ok := checked[pool]; return ok })
	score := lowestScore(scores)
	if record {
		m.setCheckedScore(score)
	}
	return lo.EveryBy(lo.Values(scores), func(r ScoreResult) bool { return r.Approved() }), score, nil
}

// Backoff: none of the move's NodePools is backed off from drift after repeated failed replacements. The back-off
// state isn't cluster state, so it records no keys; the check reads it fresh every time.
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

// ExpectedLaunchTime is how long a new node is expected to take from creation to ready. The ready-no-later check uses
// the same figure for an in-flight NodeClaim and for the node a joint move would launch in its place, so it cancels
// out; it is named so that the comparison reads as the readiness estimate it is.
const ExpectedLaunchTime = 60 * time.Second

// readyNoLater reports whether a node launched at now would be ready no later than an in-flight NodeClaim created at
// created, within allowance: now + ExpectedLaunchTime <= created + ExpectedLaunchTime + allowance, that is, the
// NodeClaim is at most allowance old.
func readyNoLater(created, now time.Time, allowance time.Duration) bool {
	return !now.Add(ExpectedLaunchTime).After(created.Add(ExpectedLaunchTime).Add(allowance))
}

// ReadyNoLater, before steps 1 and 2: each in-flight NodeClaim the move cancels would not be ready before the node the
// move launches in its place, within allowance. The pending pods waiting on the NodeClaim then wait no longer for the
// joint move's node than they would have for the NodeClaim. Its readiness is estimated as its creation time plus
// ExpectedLaunchTime, the new node's as now plus the same, so in effect a NodeClaim created more than allowance ago is
// not cancelled. It reads the clock, so its pass is never stored.
func (ch Checks) ReadyNoLater(allowance time.Duration) Check {
	return ch.check(CheckReadyNoLater, beforeSteps1And2, func(_ context.Context, s *Snapshot, m *Move, _ Step) error {
		now := ch.clock.Now()
		if s != nil {
			now = s.now()
		}
		for _, src := range m.Sources() {
			if !src.InFlight() || src.NodeClaim == nil {
				continue
			}
			if created := src.NodeClaim.CreationTimestamp.Time; !readyNoLater(created, now, allowance) {
				return fail("NodeClaim %s was created %s ago: a node launched now would be ready after it, beyond the %s allowed",
					src.NodeClaim.Name, now.Sub(created).Round(time.Second), allowance)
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

// backoff is the drift back-off state the queue records outcomes in.
func (ch Checks) backoff() *nodepoolbackoff.State { return ch.queue.backoff }
