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
	"sort"
	"time"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

const (
	// repairUnhealthyThreshold stops repair for a NodePool when a correlated failure makes more than this fraction of
	// its nodes unhealthy. Disruption budgets continue to pace concurrent repairs below this safety threshold.
	repairUnhealthyThreshold = "20%"
)

// Repair is a voluntary disruption method that remediates unhealthy nodes. It replaces the standalone node.health
// controller: repair rides the shared disruption budget (reason "Unhealthy"), verifies rescheduling capacity before
// terminating workload-bearing nodes, orders candidates by rank + age/τ, and is vetoed by do-not-repair.
type Repair struct {
	consolidation
	policyMatcher *health.RepairPolicyMatcher
	rebootHistory *RebootHistory
}

// NewRepair constructs the repair method around the matcher cluster state matches Nodes with. It panics when cluster
// state has none, since health.NewRepairPolicyMatcher only returns nil when node repair is disabled or replaced by --legacy-node-repair.
func NewRepair(c consolidation) *Repair {
	policyMatcher := c.cluster.RepairPolicyMatcher()
	if policyMatcher == nil {
		panic("node repair requires cluster state built with a repair policy matcher")
	}
	return &Repair{
		consolidation: c,
		policyMatcher: policyMatcher,
		rebootHistory: c.queue.rebootHistory,
	}
}

// newMove builds a repair move. It is rechecked for its source and its Unhealthy budget, which doesn't count
// uninitialized or NotReady nodes; a move that launches a static replacement is also rechecked for the NodePool's room
// under its node limit, which the queue reserves when it launches the replacement.
func (r *Repair) newMove(c *Candidate, launches []*Replacement, results pscheduling.Results, terminateFirst TerminateFirstReason) *Move {
	checks := []Check{r.Sources(r.recheckFilter), r.Budget()}
	if lo.SomeBy(launches, func(l *Replacement) bool { return l.IsStaticNodeClaim }) {
		checks = append(checks, r.Limits())
	}
	m := NewMove(r, checks, []*Candidate{c}, launches, results)
	m.TerminateFirstReason = terminateFirst
	return m
}

// newRebootMove builds a move that hands the node to the reboot controller when it executes. It is rechecked for its
// source, its Unhealthy budget, and that its NodeClaim isn't already rebooting or deleting.
func (r *Repair) newRebootMove(c *Candidate) *Move {
	return NewRebootMove(r, []Check{r.Sources(r.recheckFilter), r.Budget(), r.Rebootable()}, c)
}

// ShouldDisrupt is a predicate that filters candidates to nodes that have an unhealthy condition matching a
// RepairPolicy, have waited past that policy's toleration, and are not vetoed by the do-not-repair annotation. A vetoed
// node that repair would otherwise act on (a RepairPolicy is eligible) is reported with a Blocked event.
func (r *Repair) ShouldDisrupt(ctx context.Context, c *Candidate) bool {
	return r.shouldDisrupt(ctx, c, r.recorder)
}

// recheckFilter is ShouldDisrupt without events, for the moves' sources check.
func (r *Repair) recheckFilter(ctx context.Context, c *Candidate) bool {
	return r.shouldDisrupt(ctx, c, discardEvents{})
}

func (r *Repair) shouldDisrupt(ctx context.Context, c *Candidate, recorder events.Recorder) bool {
	// Repair is behind the NodeRepair feature gate, and --legacy-node-repair replaces it with the node.health controller.
	if !options.FromContext(ctx).FeatureGates.NodeRepair || options.FromContext(ctx).LegacyNodeRepair {
		return false
	}
	// A disruption candidate always has a registered Node; a nil here is an invariant violation, so fail loud.
	if c.Node == nil {
		panic(fmt.Sprintf("repair candidate has no Node: %#v", c))
	}
	// Cluster state matches the Node against the repair policies as it changes; only the toleration is resolved here.
	c.RepairPolicyResult = c.GetRepairResult(r.clock.Now())
	// Resolve rejects an empty Action, so this also skips healthy Nodes and those still within toleration.
	if !r.rebootHistory.Resolve(c) {
		return false
	}
	// do-not-repair is the operator's escape hatch: it blocks all repair on this node, whatever the drain bound. It's
	// checked once a policy is eligible (its toleration has elapsed), so the veto is reported only from then on, and
	// ahead of the drain-bound check, which it overrides.
	// TODO: revisit whether do-not-disrupt should also imply do-not-repair (kubernetes-sigs/karpenter#2424).
	if c.Annotations()[v1.DoNotRepairAnnotationKey] == "true" {
		recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim,
			fmt.Sprintf("repair is blocked through the %q annotation", v1.DoNotRepairAnnotationKey))...)
		return false
	}
	if c.hasPodBlockers && c.RepairPolicyResult.TerminationGracePeriod == nil && c.NodeClaim.Spec.TerminationGracePeriod == nil {
		recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim,
			"repair requires a termination grace period to bypass blocking pods")...)
		return false
	}
	return true
}

// Generate orders eligible candidates by the repair score and returns one move for the highest-scoring candidate
// whose NodePool has budget. Workload-bearing candidates verify rescheduling capacity and pre-spin any required
// replacement; empty candidates may produce a delete-only move. Only one move per pass, mirroring drift.
//
// It logs the resolved repair decision for each candidate it acts on, which records why that policy and drain bound won.
func (r *Repair) Generate(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]*Move, error) {
	cmds, err := r.generate(ctx, disruptionBudgetMapping, candidates...)
	for _, cmd := range cmds {
		for _, c := range cmd.Sources() {
			log.FromContext(ctx).WithValues(append([]any{"Node", klog.KObj(c.Node)}, c.RepairPolicyResult.LogValues()...)...).Info("selected repair policy")
		}
	}
	return cmds, err
}

func (r *Repair) generate(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]*Move, error) {
	// We use a fixed value for now so all candidates get the same value
	// This is important for repair since it scores candidates based on their current age (calculated as now - eligibleAt).
	// We don't want the order in which candidates are evaluated to affect their age.
	now := r.clock.Now()
	sort.SliceStable(candidates, func(i, j int) bool {
		si, sj := candidates[i].RepairPolicyResult.ScoreAt(now), candidates[j].RepairPolicyResult.ScoreAt(now)
		if si != sj {
			return si > sj // higher score repairs first
		}
		// Deterministic tie-break: lower disruption cost, then node name, so the same set always yields the same order.
		if candidates[i].DisruptionCost != candidates[j].DisruptionCost {
			return candidates[i].DisruptionCost < candidates[j].DisruptionCost
		}
		return candidates[i].Name() < candidates[j].Name()
	})
	trippedPools, err := r.breakerTrippedPools(ctx)
	if err != nil {
		return nil, err
	}
	for _, candidate := range candidates {
		if trippedPools[candidate.NodePool.Name] {
			r.recorder.Publish(disruptionevents.NodeRepairBlocked(candidate.Node, candidate.NodeClaim, candidate.NodePool,
				fmt.Sprintf("more than %s of nodes in nodepool %q are unhealthy", repairUnhealthyThreshold, candidate.NodePool.Name))...)
			continue
		}
		// Budgets only count initialized nodes, since an uninitialized node runs no workload to protect, so repairing one
		// neither needs nor consumes budget.
		if candidate.Initialized() && disruptionBudgetMapping[candidate.NodePool.Name] == 0 {
			continue
		}
		// Repair admits nodes with blocking (PDB / do-not-disrupt) pods only on the promise of this drain bound, so it
		// must be stamped before either replacement path returns a command.
		candidate.TerminationGracePeriod = effectiveDrainBound(candidate, candidate.RepairPolicyResult)
		// Reboot is in-place, so skip replacement and termination paths.
		if candidate.RepairPolicyResult.Action == cloudprovider.RebootNode {
			// The queue hands the node to the reboot controller when the move executes; planning only reads.
			rebootable, err := rebootable(ctx, r.kubeClient, candidate)
			if err != nil {
				return nil, err
			}
			if !rebootable {
				continue
			}
			return []*Move{r.newRebootMove(candidate)}, nil
		}
		terminateFirstEnabled := options.FromContext(ctx).FeatureGates.TerminateFirstRepair

		// Static NodePools aren't reactively scheduled, so repair can't simulate a replacement — it mirrors StaticDrift.
		if candidate.OwnedByStaticNodePool() {
			np := candidate.NodePool
			active, _, pendingDisruption := r.cluster.NodePoolState.GetNodeCount(np.Name)

			// Skip until scale-down completes: a replacement would just be surplus the deprovisioner deletes.
			if int64(active+pendingDisruption) > lo.FromPtr(np.Spec.Replicas) {
				continue
			}

			nct := pscheduling.NewNodeClaimTemplate(np)
			// Only a candidate holding a slot in a still-offered reservation frees a slot the refill can use, so only it can
			// terminate first on full reservations; any other candidate can't be replaced either way, so it's blocked.
			// Checked only with terminate-first enabled, since without it there's nothing to do but replace first.
			var reservationsFull bool
			if terminateFirstEnabled {
				full, offered, err := staticReservations(ctx, r.cloudProvider, np, nct)
				// Other candidates don't depend on this one, so one NodePool's failure doesn't stop repair for the rest.
				if err != nil {
					log.FromContext(ctx).Error(err, "skipping repair candidate, failed checking capacity reservations")
					continue
				}
				if full && !holdsOfferedReservation(candidate, offered) {
					r.recorder.Publish(disruptionevents.Blocked(candidate.Node, candidate.NodeClaim, "static NodePool's capacity reservations are full and cannot stage a replacement")...)
					continue
				}
				reservationsFull = full
			}
			limit, ok := np.Spec.Limits[resources.Node]
			nodeLimit := lo.Ternary(ok, limit.Value(), int64(math.MaxInt64))
			// Planning only reads the remaining node count (deleting and already-reserved nodes included). The queue
			// reserves the slot when it launches the replacement staged below. Full reservations are checked first.
			if reservationsFull || r.cluster.NodePoolState.RemainingNodeCount(np.Name, nodeLimit) == 0 {
				// Static provisioning refuses NotReady or deleting NodePools, so terminating first there would strand
				// the workload with no replacement.
				refillable := np.StatusConditions(status.WithObservedOnly()).Root().IsTrue() && np.DeletionTimestamp.IsZero()
				if !terminateFirstEnabled || !refillable {
					r.recorder.Publish(disruptionevents.Blocked(candidate.Node, candidate.NodeClaim, lo.Ternary(reservationsFull,
						"static NodePool's capacity reservations are full and cannot stage a replacement",
						"static NodePool is at its node limit and cannot stage a replacement"))...)
					continue
				}
				return []*Move{r.newMove(candidate, nil, pscheduling.Results{}, lo.Ternary(reservationsFull, TerminateFirstNoReservedCapacity, TerminateFirstStaticAtLimit))}, nil
			}
			result := pscheduling.Results{NewNodeClaims: []*pscheduling.NodeClaim{{NodeClaimTemplate: *nct}}}
			return []*Move{r.newMove(candidate, replacementsFromNodeClaims(result.NewNodeClaims...), result, "")}, nil
		}
		// Repair pre-spins for all reschedulable workload, including pods whose eviction is currently blocked.
		results, terminateFirst, err := SimulateSchedulingWithReservedFallback(ctx, r.planningReader(), candidate,
			terminateFirstEnabled, SimulationOptions{IncludeBlockedCandidatePods: true})
		if err != nil {
			if errors.Is(err, errCandidateDeleting) {
				continue
			}
			return nil, err
		}
		if terminateFirst {
			// Carry the Results (no Replacements) so nodes that can absorb the freed pods get nominated.
			return []*Move{r.newMove(candidate, nil, results, TerminateFirstNoReservedCapacity)}, nil
		}
		if !results.AllNonPendingPodsScheduled() {
			r.recorder.Publish(disruptionevents.Blocked(candidate.Node, candidate.NodeClaim, pretty.Sentence(results.NonPendingPodSchedulingErrors()))...)
			continue
		}
		return []*Move{r.newMove(candidate, replacementsFromNodeClaims(results.NewNodeClaims...), results, "")}, nil
	}
	return nil, nil
}

// rebootable reports whether a reboot can be handed off for the candidate: its NodeClaim isn't already rebooting or
// deleting. It only reads.
func rebootable(ctx context.Context, kubeClient client.Client, candidate *Candidate) (bool, error) {
	// Re-read in case cluster state lags the API server.
	nodeClaim := &v1.NodeClaim{}
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(candidate.NodeClaim), nodeClaim); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return !rebootingOrDeleting(nodeClaim), nil
}

// rebootingOrDeleting reports whether a NodeClaim can't be handed to the reboot controller: it is already rebooting
// or deleting.
func rebootingOrDeleting(nodeClaim *v1.NodeClaim) bool {
	return nodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeRebooting).IsTrue() || !nodeClaim.DeletionTimestamp.IsZero()
}

// commitReboot hands the candidate to the reboot controller. The queue calls it when it executes a reboot move, after
// the move's rebootable check passed. The NodeClaim is patched with an optimistic lock, so a NodeClaim that changed
// since it was read fails the write instead of being overwritten.
func (q *Queue) commitReboot(ctx context.Context, candidate *Candidate) error {
	nodeClaim := &v1.NodeClaim{}
	if err := q.kubeClient.Get(ctx, client.ObjectKeyFromObject(candidate.NodeClaim), nodeClaim); err != nil {
		return err
	}
	// Fall back to the NodeClaim TGP; no TGP means an unbounded drain.
	tgp := candidate.TerminationGracePeriod
	if tgp == nil && nodeClaim.Spec.TerminationGracePeriod != nil {
		tgp = &nodeClaim.Spec.TerminationGracePeriod.Duration
	}
	stored := nodeClaim.DeepCopy()
	if tgp != nil {
		nodeClaim.Annotations = lo.Assign(nodeClaim.Annotations, map[string]string{
			v1.RebootTerminationGracePeriodAnnotationKey: tgp.String(),
		})
	} else {
		// A previous reboot may have left a bound behind.
		delete(nodeClaim.Annotations, v1.RebootTerminationGracePeriodAnnotationKey)
	}
	if !equality.Semantic.DeepEqual(stored.Annotations, nodeClaim.Annotations) {
		if err := q.kubeClient.Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}
	stored = nodeClaim.DeepCopy()
	reason := string(v1.DisruptionReasonUnhealthy)
	// Attribute reboot drain evictions to repair.
	nodeClaim.StatusConditions(status.WithClock(q.clock)).SetTrueWithReason(v1.ConditionTypeDisruptionReason, reason, reason)
	nodeClaim.StatusConditions(status.WithClock(q.clock)).SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonRequested,
		fmt.Sprintf("rebooting for %s/%s", candidate.RepairPolicyResult.Condition, candidate.RepairPolicyResult.Reason))
	if err := q.kubeClient.Status().Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	// Make the reboot visible before the informer catches up.
	q.cluster.UpdateNodeClaim(nodeClaim)
	q.rebootHistory.RecordCommittedReboot(nodeClaim.UID)
	log.FromContext(ctx).WithValues("NodeClaim", klog.KObj(nodeClaim)).Info("committed node reboot")
	return nil
}

// breakerTrippedPools returns the NodePools whose unhealthy-node fraction exceeds repairUnhealthyThreshold. A node
// counts as unhealthy as soon as one of its current conditions matches the provider policy set, regardless of policy
// toleration. The threshold rounds up so one unhealthy node does not halt repair in small pools.
func (r *Repair) breakerTrippedPools(ctx context.Context) (map[string]bool, error) {
	// TODO: cache unhealthy node counts by NodePool from Node updates instead of recalculating them on every repair pass.
	nodeList := &corev1.NodeList{}
	if err := r.kubeClient.List(ctx, nodeList, client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	total := map[string]int{}
	unhealthy := map[string]int{}
	for i := range nodeList.Items {
		node := &nodeList.Items[i]
		nodePool := node.Labels[v1.NodePoolLabelKey]
		if nodePool == "" {
			continue
		}
		total[nodePool]++
		if lo.SomeBy(node.Status.Conditions, r.policyMatcher.Matches) {
			unhealthy[nodePool]++
		}
	}
	tripped := map[string]bool{}
	thresholdValue := intstr.FromString(repairUnhealthyThreshold)
	for nodePool, count := range total {
		threshold := lo.Must(intstr.GetScaledValueFromIntOrPercent(&thresholdValue, count, true))
		if unhealthy[nodePool] > threshold {
			tripped[nodePool] = true
		}
	}
	return tripped, nil
}

// effectiveDrainBound returns the drain bound for the candidate, carried on the move's source and applied by the queue
// immediately before requesting deletion: min(matched policy TGP, NodeClaim TGP), or 0 for a forceful policy. nil
// means the policy sets no bound, so the NodeClaim's own TerminationGracePeriod is inherited (the default disruption
// behavior).
// TODO: the termination-timestamp deadline is a stopgap — replace once the termination flow has a formal contract
// (kubernetes-sigs/karpenter#3029, Formalize Node Termination Contract).
func effectiveDrainBound(c *Candidate, result health.RepairResult) *time.Duration {
	if result.TerminationGracePeriod == nil {
		return nil // inherit the NodeClaim's own TerminationGracePeriod
	}
	effective := *result.TerminationGracePeriod
	if ncTGP := c.NodeClaim.Spec.TerminationGracePeriod; ncTGP != nil && ncTGP.Duration < effective {
		effective = ncTGP.Duration
	}
	return &effective
}

func (r *Repair) Reason() v1.DisruptionReason { return v1.DisruptionReasonUnhealthy }

func (r *Repair) Class() string { return RepairDisruptionClass }

func (r *Repair) ConsolidationType() string { return "" }

func (r *Repair) Priority() Priority { return PriorityRepair }

// Delay is 0: repair moves start as soon as they are generated, as today.
func (r *Repair) Delay() time.Duration { return 0 }
