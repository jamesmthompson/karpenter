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
	"time"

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
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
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
// against the cluster as the snapshot it is given reads it now. Run returns a failure made with fail or failed when the
// move should stop; any other error is an error checking. Every check runs in full before each of its steps and keeps
// nothing between them.
type Check struct {
	Name  string
	Steps []Step
	Run   func(ctx context.Context, s *Snapshot, m *Move, step Step) error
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
	return c
}

// Budget: the disruption budgets for the move's reason still cover its sources in each NodePool. As in
// BuildDisruptionBudgetMapping, only initialized sources count against a budget; for the Unhealthy reason (repair),
// NotReady nodes don't consume the budget either.
//
// The counts it reads are the ones cluster state keeps for each NodePool (state.Cluster.BudgetCount), not a recount:
// recounting under cluster state's read lock at every read made a 5,000-node pass 70-97% slower. They are right only
// if every change to cluster state recounts the nodes it touched; the spec "matches a recount after every kind of
// cluster state change" in state/keys_test.go checks that, and shadow mode recounts at every read.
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
	return c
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
	return c
}

// Balanced: the move's savings, computed from current prices, still pass the Balanced check against the NodePools'
// current totals, in every NodePool it deletes from if allPools, otherwise in those with the Balanced consolidation
// policy.
func (ch Checks) Balanced(allPools bool) Check {
	c := ch.check(CheckBalanced, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, _ Step) error {
		approved, score, err := balancedScore(ctx, s, m, allPools)
		if err != nil {
			return err
		}
		if !approved {
			return fail("the move scores %.3f, below the Balanced threshold", score)
		}
		return nil
	})
	return c
}

// balancedScore scores the move in the NodePools the balanced check checks (every NodePool it deletes from if
// allPools, otherwise the Balanced ones) against their current totals, with its savings from current prices and its
// sources' current disruption cost (a source that lost pods disrupts less), and reports whether every one approves and
// the lowest score. A move with no checked NodePool is approved.
func balancedScore(ctx context.Context, s *Snapshot, m *Move, allPools bool) (bool, float64, error) {
	checked := lo.PickBy(poolShares(m.Sources()), func(_ string, p poolShare) bool {
		return allPools || p.nodePool.Spec.Disruption.ConsolidationPolicy.IsBalanced()
	})
	if len(checked) == 0 {
		return true, 0, nil
	}
	totals, err := s.TotalsFor(ctx, sets.KeySet(checked))
	if err != nil {
		return false, 0, err
	}
	sources := make([]*Candidate, 0, len(m.Sources()))
	for _, src := range m.Sources() {
		cur, err := s.Source(ctx, src, m.Class())
		if err != nil {
			return false, 0, err
		}
		sources = append(sources, cur)
	}
	pools, err := s.nodePools(ctx)
	if err != nil {
		return false, 0, err
	}
	savings := SumPrice(sources) - lo.SumBy(m.Launches(), func(r *Replacement) float64 { return currentLaunchPrice(pools, r) })
	scores := lo.PickBy(ScorePools(savings, sources, totals), func(pool string, _ ScoreResult) bool { _, ok := checked[pool]; return ok })
	score := lowestScore(scores)
	return lo.EveryBy(lo.Values(scores), func(r ScoreResult) bool { return r.Approved() }), score, nil
}

// currentLaunchPrice is LaunchPrice of a launch with its instance types as its NodePool offers them now: the cheapest
// launchable offering compatible with its requirements, among its instance types that the NodePool still has, or 0 if
// there is none.
func currentLaunchPrice(pools *nodePools, r *Replacement) float64 {
	offered := pools.instanceTypes[r.NodePoolName]
	var offerings cloudprovider.Offerings
	for _, it := range r.NodeClaim.InstanceTypeOptions {
		if cur, ok := offered[it.Name]; ok {
			offerings = append(offerings, cur.Offerings.Launchable().Compatible(r.NodeClaim.Requirements)...)
		}
	}
	if len(offerings) == 0 {
		return 0
	}
	return offerings.Cheapest().Price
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
