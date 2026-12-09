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
	CheckEmpty        = "empty"
	CheckBudget       = "budget"
	CheckLimits       = "limits"
	CheckDestinations = "destinations"
	CheckBalanced     = "balanced"
	CheckBackoff      = "backoff"
	CheckRebootable   = "rebootable"
	CheckStatic       = "static"
	CheckBreaker      = "unhealthy-breaker"
	CheckNone         = "not-rechecked"
)

// Check is one named part of a move's predicate. It rechecks one thing the move depends on, before the steps it lists,
// against the cluster as the reader it is given reads it now. Run returns a failure made with fail or failed when the
// move should stop; any other error is an error checking. Every check runs in full before each of its steps and keeps
// nothing between them.
type Check struct {
	Name  string
	Steps []Step
	Run   func(ctx context.Context, s *Reader, m *Move, step Step) error
	// from is the Checks whose reader a check reads with when it is given none: outside the executor (step 3, specs).
	from *Checks
}

// checkFailure marks an error from a check's Run as "the move should stop", as opposed to an error checking.
type checkFailure struct{ err error }

func (f *checkFailure) Error() string { return f.err.Error() }
func (f *checkFailure) Unwrap() error { return f.err }

func fail(format string, args ...any) error { return &checkFailure{err: fmt.Errorf(format, args...)} }
func failed(err error) error                { return &checkFailure{err: err} }

// isCheckFailure reports whether err says the move's check failed, rather than that the check couldn't read.
func isCheckFailure(err error) bool {
	var f *checkFailure
	return errors.As(err, &f)
}

// beforeStep1 is where the checks of a move's planning run again: once, before step 1 closes the sources, launches
// the replacements and marks the sources deleting.
var beforeStep1 = []Step{StepLaunch}

// Checks builds the named checks generators put in their moves' predicates, and the readers they read with. It holds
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

// check builds a check that reads through ch's reader when it is given none.
func (ch Checks) check(name string, steps []Step, run func(ctx context.Context, s *Reader, m *Move, step Step) error) Check {
	return Check{Name: name, Steps: steps, Run: run, from: &ch}
}

// NotRechecked is the check of a move that is deliberately not rechecked before any step. why says why. It runs
// before no step, so the executor runs the move at once, without waiting for other moves.
func NotRechecked(why string) Check {
	return Check{Name: CheckNone + ": " + why}
}

// requiredChecks are the names of the checks a move's actions require, the same for every method:
//   - it removes or reboots nodes: sources and budget;
//   - it removes nodes and adds nodes: limits;
//   - it relocates pods (unbinds its sources' pods): destinations, and pods before step 3; if it also launches
//     replacements, destinations runs before step 3 as well;
//   - it relocates pods to save cost (consolidation): balanced, which judges its sources in Balanced NodePools.
//
// A move that adds nodes and removes none (provisioning) requires no check: see NewProvisioningMove.
func requiredChecks(m *Move) []string {
	var names []string
	if len(m.Sources()) > 0 {
		names = append(names, CheckSources, CheckBudget)
		if len(m.Launches()) > 0 {
			names = append(names, CheckLimits)
		}
	}
	if drainsFirst(m) && !m.IsReboot() {
		names = append(names, CheckEmpty)
	}
	if len(m.Of(UnbindPod)) > 0 {
		names = append(names, CheckDestinations)
		if !drainsFirst(m) {
			names = append(names, CheckPods)
		}
		if m.Kind() == ConsolidationMove {
			names = append(names, CheckBalanced)
		}
	}
	return names
}

// missingChecks are the checks m's actions require that its predicate lacks. The executor doesn't run a move that
// lacks one.
func missingChecks(m *Move) []string {
	have := sets.New(lo.Map(m.Predicate, func(c Check, _ int) string { return c.Name })...)
	return lo.Reject(requiredChecks(m), func(name string, _ int) bool { return have.Has(name) })
}

// predicate is m's predicate: the checks its actions require and own, the checks its generator adds for its reason.
// The sources, budget and limits checks run first, then own, then the destinations, pods and balanced checks, so the
// cheaper checks can stop a move before its simulation runs.
func (ch Checks) predicate(m *Move, filter CandidateFilter, own []Check) []Check {
	required := requiredChecks(m)
	for _, c := range own {
		if lo.Contains(required, c.Name) {
			panic(fmt.Sprintf("a move's actions require the %s check, so it is added for them; a generator adds only the checks of its reason", c.Name))
		}
	}
	build := map[string]func() Check{
		CheckSources:      func() Check { return ch.Sources(filter) },
		CheckBudget:       ch.Budget,
		CheckLimits:       ch.Limits,
		CheckDestinations: func() Check { return ch.Destinations(destinationSteps(m)) },
		CheckPods:         ch.Pods,
		CheckEmpty:        ch.Empty,
		CheckBalanced:     ch.Balanced,
	}
	first, last := lo.FilterReject(required, func(name string, _ int) bool {
		return name == CheckSources || name == CheckBudget || name == CheckLimits
	})
	var out []Check
	for _, name := range first {
		out = append(out, build[name]())
	}
	out = append(out, own...)
	for _, name := range last {
		out = append(out, build[name]())
	}
	return requireChecks(out)
}

// runsBefore reports whether any of a predicate's checks runs before step.
func runsBefore(predicate []Check, step Step) bool {
	return lo.SomeBy(predicate, func(c Check) bool { return lo.Contains(c.Steps, step) })
}

// Sources: each of the move's sources is still a candidate (Reader.Sources): it is still a candidate of the move's
// class (no do-not-disrupt pods, PDBs allow eviction, not nominated, not already being disrupted) and filter still
// accepts it.
func (ch Checks) Sources(filter CandidateFilter) Check {
	c := ch.check(CheckSources, beforeStep1, func(ctx context.Context, s *Reader, m *Move, _ Step) error {
		current, err := s.Sources(ctx, m.Sources(), m.Class())
		if err != nil {
			return err
		}
		for _, cand := range current {
			if filter != nil && !filter(ctx, cand) {
				return fail("node %s is no longer a candidate", cand.Name())
			}
		}
		return nil
	})
	return c
}

// Limits: launchesWithinLimits, with the cluster as it is now. The queue reserves a static NodePool's room just before
// it creates the move's static NodeClaims.
func (ch Checks) Limits() Check {
	return ch.check(CheckLimits, beforeStep1, func(ctx context.Context, s *Reader, m *Move, _ Step) error {
		return launchesWithinLimits(ctx, s, m)
	})
}

// launchesWithinLimits is provisioning.LimitsAllow for each NodePool the move launches in: it is not over its limits,
// the check Provisioner.Create makes before it creates each NodeClaim, and a static NodePool has room under its node
// limit for every static NodeClaim the move launches. Under the executor, the usage includes the NodeClaims other moves
// created that cluster state doesn't count yet (Executor.launchedUsage), so moves that launch in parallel don't each
// see the room before the other's launch. It returns a check failure, or the read's error. The limits check and the
// generators that launch (single-node and multi-node) call it.
func launchesWithinLimits(ctx context.Context, s *Reader, m *Move) error {
	for pool, launches := range lo.GroupBy(m.Launches(), func(r *Replacement) string { return r.NodePoolName }) {
		np, err := s.NodePool(ctx, pool)
		if err != nil {
			return err
		}
		if np == nil {
			return fail("NodePool %s was deleted", pool)
		}
		usage, used := s.poolUsage(pool)
		usage = resources.Merge(usage, s.exec.launchedUsage(pool, func(nc string) bool {
			return s.ch.cluster.NodeClaimExists(nc) && !s.ch.cluster.UnlaunchedNodeClaimExists(nc)
		}))
		static := int64(len(lo.Filter(launches, func(r *Replacement, _ int) bool { return r.IsStaticNodeClaim })))
		if err := provisioning.LimitsAllow(np, usage, used, static); err != nil {
			return fail("NodePool %s, %w", pool, err)
		}
	}
	return nil
}

// Pods, before step 3: the sources are tainted, so the only pods that can have arrived since step 2 tolerate the
// taint, and the queue evicts them with the rest. A pod the move didn't plan for that doesn't tolerate the taint bound
// before the taint landed; it stops the move unless a destinations check placed it.
func (ch Checks) Pods() Check {
	c := ch.check(CheckPods, []Step{StepDelete}, func(ctx context.Context, s *Reader, m *Move, _ Step) error {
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

// currentCheapestLaunchPrice is CheapestLaunchPrice of a launch with its instance types as its NodePool offers them
// now, leaving out those it no longer offers. The balanced check judges savings with it.
func currentCheapestLaunchPrice(pools *nodePools, r *Replacement) float64 {
	offered := pools.instanceTypes[r.NodePoolName]
	return cheapestLaunch(lo.FilterMap(r.NodeClaim.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) (*cloudprovider.InstanceType, bool) {
		cur, ok := offered[it.Name]
		return cur, ok
	}), r.NodeClaim.Requirements)
}

// Rebootable, before step 1: each source can still be handed to the reboot controller (rebootableNow).
func (ch Checks) Rebootable() Check {
	return ch.check(CheckRebootable, []Step{StepLaunch}, func(ctx context.Context, s *Reader, m *Move, _ Step) error {
		for _, src := range m.Sources() {
			if err := rebootableNow(ctx, s, src); err != nil {
				return err
			}
		}
		return nil
	})
}

// backoff is the drift back-off state the queue records outcomes in.
func (ch Checks) backoff() *nodepoolbackoff.State { return ch.queue.backoff }
