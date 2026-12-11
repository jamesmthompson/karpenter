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

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

const (
	// repairUnhealthyThreshold stops repair for a NodePool when a correlated failure makes more than this fraction of
	// its nodes unhealthy. Disruption budgets continue to pace concurrent repairs below this safety threshold.
	repairUnhealthyThreshold = "20%"

	// CheckBreaker is the name of the unhealthy cutoff's check; CheckRebootable of the reboot handoff's.
	CheckBreaker    = "breaker"
	CheckRebootable = "rebootable"
)

// Repair remediates unhealthy nodes: a node with a condition that matches a RepairPolicy past its toleration is
// rebooted or replaced, against the Unhealthy budgets, in order of repair score, unless do-not-repair vetoes it. It
// replaces the standalone node.health controller.
type Repair struct {
	cluster       *state.Cluster
	kubeClient    client.Client
	clock         clock.Clock
	policyMatcher *health.RepairPolicyMatcher
	history       *RebootHistory

	mu sync.Mutex
	// decided is the repair decision ShouldDisrupt last made for each NodeClaim, by UID.
	decided map[types.UID]repairDecision
}

// repairDecision is what repair decided for a node: the policy result, after reboot history may have escalated a
// reboot to a replacement.
type repairDecision struct {
	health.RepairResult
	escalated bool
}

// NewRepair builds repair around the matcher cluster state matches Nodes with. It panics when cluster state has
// none, since health.NewRepairPolicyMatcher only returns nil when node repair is disabled or replaced by
// --legacy-node-repair.
func NewRepair(cluster *state.Cluster, kubeClient client.Client, clk clock.Clock) *Repair {
	policyMatcher := cluster.RepairPolicyMatcher()
	if policyMatcher == nil {
		panic("node repair requires cluster state built with a repair policy matcher")
	}
	return &Repair{cluster: cluster, kubeClient: kubeClient, clock: clk, policyMatcher: policyMatcher, history: newRebootHistory(clk),
		decided: map[types.UID]repairDecision{}}
}

func (r *Repair) Facts() planner.Facts {
	return planner.Facts{
		Reason:   v1.DisruptionReasonUnhealthy,
		Class:    planner.Repair,
		Priority: planner.PriorityRepair,
		Checks:   []planner.Check{breakerCheck(r.policyMatcher.Matches), staticCheck(), r.rebootableCheck()},
	}
}

// ShouldDisrupt: a node with a condition that matches a RepairPolicy past its toleration, not vetoed by do-not-repair,
// and, if its pods block eviction, with a drain bound from the policy or its NodeClaim.
func (r *Repair) ShouldDisrupt(ctx context.Context, c *planner.Candidate) (bool, string) {
	// Repair is behind the NodeRepair feature gate, and --legacy-node-repair replaces it with LegacyRepair.
	if !options.FromContext(ctx).FeatureGates.NodeRepair || options.FromContext(ctx).LegacyNodeRepair {
		return false, ""
	}
	// A disruption candidate always has a registered Node; a nil here is an invariant violation, so fail loud.
	if c.Node == nil {
		panic(fmt.Sprintf("repair candidate has no Node: %#v", c))
	}
	// Cluster state matches the Node against the repair policies as it changes; only the toleration is resolved here.
	d, ok := r.history.Resolve(c.NodeClaim.UID, c.GetRepairResult(r.clock.Now()))
	// Resolve rejects an empty Action, so this also skips healthy Nodes and those still within toleration.
	if !ok {
		return false, ""
	}
	// do-not-repair is the operator's escape hatch: it blocks all repair on this node, whatever the drain bound. It's
	// checked once a policy is eligible (its toleration has elapsed), so the veto is reported only from then on, and
	// ahead of the drain-bound check, which it overrides.
	// TODO: revisit whether do-not-disrupt should also imply do-not-repair (kubernetes-sigs/karpenter#2424).
	if c.Annotations()[v1.DoNotRepairAnnotationKey] == "true" {
		return false, fmt.Sprintf("repair is blocked through the %q annotation", v1.DoNotRepairAnnotationKey)
	}
	if c.HasPodBlockers() && d.TerminationGracePeriod == nil && c.NodeClaim.Spec.TerminationGracePeriod == nil {
		return false, "repair requires a termination grace period to bypass blocking pods"
	}
	r.mu.Lock()
	r.decided[c.NodeClaim.UID] = d
	r.mu.Unlock()
	return true, ""
}

// decision is the repair decision ShouldDisrupt last made for c.
func (r *Repair) decision(c *planner.Candidate) repairDecision {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.decided[c.NodeClaim.UID]
}

// Generate adds one move, for the candidate with the highest repair score that the plan allows: a reboot, the static
// replacement rule's move for a node of a static NodePool, or a delete or replacement with room planned for every pod.
func (r *Repair) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	// One time for every candidate, so the order they are scored in doesn't change their age.
	now := r.clock.Now()
	sort.SliceStable(candidates, func(i, j int) bool {
		si, sj := r.decision(candidates[i]).ScoreAt(now), r.decision(candidates[j]).ScoreAt(now)
		if si != sj {
			return si > sj
		}
		if candidates[i].DisruptionCost != candidates[j].DisruptionCost {
			return candidates[i].DisruptionCost < candidates[j].DisruptionCost
		}
		return candidates[i].Name() < candidates[j].Name()
	})
	terminateFirst := options.FromContext(ctx).FeatureGates.TerminateFirstRepair
	for _, c := range candidates {
		// The budget covers c and its NodePool is under the unhealthy cutoff (and, if static, isn't scaling down).
		if !p.Allows(ctx, c) {
			continue
		}
		d := r.decision(c)
		var m *planner.Move
		switch {
		case d.Action == cloudprovider.RebootNode:
			// Reboot is in place: no replacement. The reboot controller drains within the drain bound.
			m = planner.Reboot(c)
			m.DrainWithin = effectiveDrainBound(c, d.RepairResult)
		case c.OwnedByStaticNodePool():
			// Static NodePools aren't reactively scheduled: repair follows the static replacement rule.
			pool, err := readStaticPool(ctx, p.Reader().CloudProvider, p.Reader().Cluster, c.NodePool, terminateFirst)
			if err != nil {
				log.FromContext(ctx).Error(err, "skipping repair candidate, failed checking capacity reservations")
				continue
			}
			if m = pool.staticMove(p, c, 0); m == nil {
				continue
			}
			m.DrainWithin = effectiveDrainBound(c, d.RepairResult)
		default:
			// Repair plans room for every pod, those whose eviction is blocked included.
			sim, err := p.Simulate(ctx, []*planner.Candidate{c}, planner.TerminateFirstIf(terminateFirst))
			if err != nil {
				return err
			}
			if !sim.AllPlaced() {
				if why := sim.Errors(); why != "" {
					p.Blocked(c, pretty.Sentence(why))
				}
				continue
			}
			m = sim.Move()
			m.DrainWithin = effectiveDrainBound(c, d.RepairResult)
		}
		if p.Add(ctx, m) {
			log.FromContext(ctx).WithValues(append([]any{"Node", klog.KObj(c.Node), "reboot-escalated", d.escalated}, d.LogValues()...)...).
				Info("selected repair policy")
			return nil
		}
	}
	return nil
}

// Disrupted reports the per-condition, per-image unhealthy-disrupted metric for a source as its disruption is carried
// out, so that a move that stops doesn't count.
func (r *Repair) Disrupted(m *planner.Move, c *planner.Candidate) {
	d := r.decision(c)
	if d.Condition == "" {
		return
	}
	recordUnhealthyDisrupted(c, d.Condition, m.DrainBound(c))
}

// recordUnhealthyDisrupted counts an unhealthy NodeClaim disrupted on condition. Its termination mode is the drain
// bound repair applied, if any (0 is forceful), else the NodeClaim's own.
func recordUnhealthyDisrupted(c *planner.Candidate, condition corev1.NodeConditionType, bound *time.Duration) {
	mode := nodeclaimutils.DisruptionTerminationMode(c.NodeClaim)
	if bound != nil {
		mode = lo.Ternary(*bound <= 0, metrics.TerminationModeForceful, metrics.TerminationModeEventual)
	}
	NodeClaimsUnhealthyDisruptedTotal.Inc(map[string]string{
		conditionLabel:               pretty.ToSnakeCase(string(condition)),
		metrics.NodePoolLabel:        c.NodeClaim.Labels[v1.NodePoolLabelKey],
		metrics.CapacityTypeLabel:    c.NodeClaim.Labels[v1.CapacityTypeLabelKey],
		imageIDLabel:                 c.NodeClaim.Status.ImageID,
		metrics.TerminationModeLabel: mode,
	})
}

// rebootableCheck: a reboot move's node, its NodeClaim read from the API server because cluster state can lag, still
// exists and isn't already rebooting or deleting.
func (r *Repair) rebootableCheck() planner.Check {
	return planner.Check{Name: CheckRebootable, Run: func(ctx context.Context, rd *planner.Reader, m *planner.Move) error {
		if !m.IsReboot() {
			return nil
		}
		for _, src := range m.Sources() {
			nc, err := rd.NodeClaim(ctx, src.NodeClaim.Name)
			if err != nil {
				return err
			}
			if nc == nil || rebootingOrDeleting(nc) {
				return planner.Fail("node %s is already rebooting or deleting", src.Name())
			}
		}
		return nil
	}}
}

// rebootingOrDeleting reports whether a NodeClaim can't be handed to the reboot controller: it is already rebooting
// or deleting.
func rebootingOrDeleting(nodeClaim *v1.NodeClaim) bool {
	return nodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeRebooting).IsTrue() || !nodeClaim.DeletionTimestamp.IsZero()
}

// Reboot hands a reboot move's node to the reboot controller, after its checks passed (step 1). The NodeClaim is
// patched with an optimistic lock, so one that changed since it was read fails the write instead of being overwritten.
func (r *Repair) Reboot(ctx context.Context, m *planner.Move) error {
	for _, c := range m.Sources() {
		if err := r.commitReboot(ctx, c, r.decision(c)); err != nil {
			return err
		}
	}
	return nil
}

func (r *Repair) commitReboot(ctx context.Context, c *planner.Candidate, d repairDecision) error {
	nodeClaim := &v1.NodeClaim{}
	if err := r.kubeClient.Get(ctx, client.ObjectKeyFromObject(c.NodeClaim), nodeClaim); err != nil {
		return err
	}
	// The policy's drain bound, else the NodeClaim's; none is an unbounded drain.
	tgp := effectiveDrainBound(c, d.RepairResult)
	if tgp == nil && nodeClaim.Spec.TerminationGracePeriod != nil {
		tgp = &nodeClaim.Spec.TerminationGracePeriod.Duration
	}
	stored := nodeClaim.DeepCopy()
	if tgp != nil {
		nodeClaim.Annotations = lo.Assign(nodeClaim.Annotations, map[string]string{v1.RebootTerminationGracePeriodAnnotationKey: tgp.String()})
	} else {
		// A previous reboot may have left a bound behind.
		delete(nodeClaim.Annotations, v1.RebootTerminationGracePeriodAnnotationKey)
	}
	if !equality.Semantic.DeepEqual(stored.Annotations, nodeClaim.Annotations) {
		if err := r.kubeClient.Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}
	stored = nodeClaim.DeepCopy()
	reason := string(v1.DisruptionReasonUnhealthy)
	// Attribute reboot drain evictions to repair.
	nodeClaim.StatusConditions(status.WithClock(r.clock)).SetTrueWithReason(v1.ConditionTypeDisruptionReason, reason, reason)
	nodeClaim.StatusConditions(status.WithClock(r.clock)).SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonRequested,
		fmt.Sprintf("rebooting for %s/%s", d.Condition, d.Reason))
	if err := r.kubeClient.Status().Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	// Make the reboot visible before the informer catches up.
	r.cluster.UpdateNodeClaim(nodeClaim)
	r.history.RecordCommittedReboot(nodeClaim.UID)
	log.FromContext(ctx).WithValues("NodeClaim", klog.KObj(nodeClaim)).Info("committed node reboot")
	return nil
}

// breakerCheck: none of the move's NodePools has more than repairUnhealthyThreshold of its nodes unhealthy now, by
// matches (unhealthyPools). Repair and legacy repair both stop at this cutoff. Failing at planning, it publishes a
// NodeRepairBlocked event for each source.
func breakerCheck(matches func(corev1.NodeCondition) bool) planner.Check {
	return planner.Check{Name: CheckBreaker, Run: func(ctx context.Context, rd *planner.Reader, m *planner.Move) error {
		tripped, err := unhealthyPools(ctx, rd.KubeClient, matches)
		if err != nil {
			return err
		}
		for _, c := range m.Sources() {
			if tripped[c.NodePool.Name] {
				why := fmt.Sprintf("more than %s of nodes in nodepool %q are unhealthy", repairUnhealthyThreshold, c.NodePool.Name)
				return planner.Fail("%s", why).Publish(disruptionevents.NodeRepairBlocked(c.Node, c.NodeClaim, c.NodePool, why)...)
			}
		}
		return nil
	}}
}

// unhealthyPools returns the NodePools more than repairUnhealthyThreshold of whose nodes have a condition that matches
// says is unhealthy, whatever its toleration. The threshold rounds up so one unhealthy node does not halt repair in
// small NodePools.
func unhealthyPools(ctx context.Context, kubeClient client.Client, matches func(corev1.NodeCondition) bool) (map[string]bool, error) {
	// TODO: cache unhealthy node counts by NodePool from Node updates instead of recalculating them on every check.
	nodeList := &corev1.NodeList{}
	if err := kubeClient.List(ctx, nodeList, client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	total, unhealthy := map[string]int{}, map[string]int{}
	for i := range nodeList.Items {
		node := &nodeList.Items[i]
		nodePool := node.Labels[v1.NodePoolLabelKey]
		if nodePool == "" {
			continue
		}
		total[nodePool]++
		if lo.SomeBy(node.Status.Conditions, matches) {
			unhealthy[nodePool]++
		}
	}
	tripped := map[string]bool{}
	thresholdValue := intstr.FromString(repairUnhealthyThreshold)
	for nodePool, count := range total {
		if unhealthy[nodePool] > lo.Must(intstr.GetScaledValueFromIntOrPercent(&thresholdValue, count, true)) {
			tripped[nodePool] = true
		}
	}
	return tripped, nil
}

// effectiveDrainBound is the drain bound repair applies to c: min(matched policy TGP, NodeClaim TGP), or 0 for a
// forceful policy. nil means the policy sets no bound, so the NodeClaim's own TerminationGracePeriod applies.
// TODO: the termination-timestamp deadline is a stopgap — replace once the termination flow has a formal contract
// (kubernetes-sigs/karpenter#3029, Formalize Node Termination Contract).
func effectiveDrainBound(c *planner.Candidate, result health.RepairResult) *time.Duration {
	if result.TerminationGracePeriod == nil {
		return nil
	}
	effective := *result.TerminationGracePeriod
	if ncTGP := c.NodeClaim.Spec.TerminationGracePeriod; ncTGP != nil && ncTGP.Duration < effective {
		effective = ncTGP.Duration
	}
	return &effective
}
