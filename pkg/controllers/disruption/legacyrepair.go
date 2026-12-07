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
	"regexp"
	"sort"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// LegacyRepair is node repair as the legacy node.health controller did it, for --legacy-node-repair: a node with a
// condition that matches one of the cloud provider's ReplaceNode repair policies for longer than the policy's
// toleration is deleted, and provisioning replaces it. The controller deleted NodeClaims itself. This is a disruption
// method instead, so its deletes are moves that go through the executor: the Unhealthy budgets, the checks its
// actions require, and whatever is added to admission or to those checks later apply to it as to every other move.
//
// It stays forceful in one way, and only in its drain: it drains its node at once (a drain bound of 0, which the
// controller set as a termination timestamp of now), so PDBs, do-not-disrupt pods and the node's do-not-disrupt
// annotation don't hold it. That is the legacy contract: a node past its toleration is broken, so its pods aren't
// served where they are, and waiting for them helps no one. The move is still admitted against the Unhealthy budget
// and checked before each step like any other.
//
// It doesn't launch a replacement before deleting: its move is terminate-first, and the new NodeClaims its simulation
// planned are its refills, which provisioning launches. So the destinations check stops it when its pods would have
// nowhere to go. As the controller didn't, it doesn't reboot (it ignores policies with other actions), honor
// do-not-repair, or rank nodes by repair score. A NodeClaim without a NodePool has no budget or limits, so it can't be
// a move's source, and legacy repair leaves it alone, where the controller deleted it.
type LegacyRepair struct {
	consolidation
	policies []legacyPolicy
}

// legacyPolicy is a ReplaceNode repair policy.
type legacyPolicy struct {
	cloudprovider.RepairPolicy
	reasonRegex *regexp.Regexp
}

// matches reports whether the condition has the policy's type and status and, for a policy with a ReasonRegex, a
// matching reason.
func (p legacyPolicy) matches(condition corev1.NodeCondition) bool {
	return condition.Type == p.ConditionType && condition.Status == p.ConditionStatus &&
		(p.reasonRegex == nil || p.reasonRegex.MatchString(condition.Reason))
}

// NewLegacyRepair builds legacy repair from the cloud provider's ReplaceNode repair policies.
func NewLegacyRepair(c consolidation) *LegacyRepair {
	return &LegacyRepair{consolidation: c, policies: legacyPolicies(c.cloudProvider)}
}

func legacyPolicies(cp cloudprovider.CloudProvider) []legacyPolicy {
	return lo.FilterMap(cp.RepairPolicies(), func(p cloudprovider.RepairPolicy, _ int) (legacyPolicy, bool) {
		return legacyPolicy{RepairPolicy: p, reasonRegex: lo.Ternary(p.ReasonRegex == "", nil, regexp.MustCompile(p.ReasonRegex))},
			p.Action == cloudprovider.ReplaceNode
	})
}

// matches reports whether a node condition matches any of the policies, whatever its toleration.
func (l *LegacyRepair) matches(condition corev1.NodeCondition) bool {
	return lo.SomeBy(l.policies, func(p legacyPolicy) bool { return p.matches(condition) })
}

// unhealthy returns the node's condition that matches a policy whose toleration has passed, choosing the policy whose
// toleration ended first, and false if there is none.
func (l *LegacyRepair) unhealthy(node *corev1.Node) (corev1.NodeCondition, bool) {
	var found corev1.NodeCondition
	var at time.Time
	for _, p := range l.policies {
		cond := nodeutils.GetCondition(node, p.ConditionType)
		if !p.matches(cond) {
			continue
		}
		if end := cond.LastTransitionTime.Add(p.TolerationDuration); at.IsZero() || end.Before(at) {
			found, at = cond, end
		}
	}
	return found, !at.IsZero() && !l.clock.Now().Before(at)
}

// ShouldDisrupt accepts a node with a condition that matches a ReplaceNode policy past its toleration, while node
// repair is enabled and replaced by legacy repair. It records the condition in the candidate's RepairPolicyResult,
// which the queue reports the disruption under.
func (l *LegacyRepair) ShouldDisrupt(ctx context.Context, c *Candidate) bool {
	if !options.FromContext(ctx).FeatureGates.NodeRepair || !options.FromContext(ctx).LegacyNodeRepair || c.Node == nil {
		return false
	}
	cond, ok := l.unhealthy(c.Node)
	if !ok {
		return false
	}
	c.RepairPolicyResult = health.RepairResult{Action: cloudprovider.ReplaceNode, Condition: cond.Type, ConditionStatus: cond.Status, Reason: cond.Reason}
	return true
}

// Generate returns a move for each candidate, in name order, whose NodePool has budget left and isn't more than
// repairUnhealthyThreshold unhealthy, and whose pods fit on existing nodes or on the NodeClaims provisioning would
// launch for them.
func (l *LegacyRepair) Generate(ctx context.Context, budgets BudgetsLeft, candidates ...*Candidate) ([]*Move, error) {
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].Name() < candidates[j].Name() })
	tripped, err := unhealthyPools(ctx, l.kubeClient, l.matches)
	if err != nil {
		return nil, err
	}
	var moves []*Move
	for _, c := range candidates {
		if tripped[c.NodePool.Name] {
			l.recorder.Publish(disruptionevents.NodeRepairBlocked(c.Node, c.NodeClaim, c.NodePool,
				fmt.Sprintf("more than %s of nodes in nodepool %q are unhealthy", repairUnhealthyThreshold, c.NodePool.Name))...)
			continue
		}
		if budgets.Covers([]*Candidate{c}, l.BudgetReason()) != nil {
			continue
		}
		// The legacy contract: the node is drained at once. The queue stamps the deadline just before deleting.
		c.TerminationGracePeriod = lo.ToPtr(time.Duration(0))
		results, err := l.planningReader().Simulate(ctx, nil, nil, SimulationOptions{IncludeBlockedCandidatePods: true}, c)
		if err != nil {
			if errors.Is(err, errCandidateDeleting) {
				continue
			}
			return nil, err
		}
		if !results.AllNonPendingPodsScheduled() {
			l.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim, pretty.Sentence(results.NonPendingPodSchedulingErrors()))...)
			continue
		}
		if budgets.Take([]*Candidate{c}, l.BudgetReason()) != nil {
			continue
		}
		moves = append(moves, l.NewMove(l, l.ShouldDisrupt, []Check{l.breaker()}, []*Candidate{c}, nil, results, TerminateFirstLegacyRepair))
	}
	return moves, nil
}

// breaker: none of the move's NodePools has more than repairUnhealthyThreshold of its nodes unhealthy now, the cutoff
// legacy repair applied at generation.
func (l *LegacyRepair) breaker() Check {
	return l.check(CheckBreaker, beforeSteps1And2, func(ctx context.Context, _ *Reader, m *Move, _ Step) error {
		tripped, err := unhealthyPools(ctx, l.kubeClient, l.matches)
		if err != nil {
			return err
		}
		for pool := range poolShares(m.Sources()) {
			if tripped[pool] {
				return fail("more than %s of nodes in NodePool %s are unhealthy", repairUnhealthyThreshold, pool)
			}
		}
		return nil
	})
}

// Reason is Unhealthy, as for repair.
func (l *LegacyRepair) Reason() v1.DisruptionReason { return v1.DisruptionReasonUnhealthy }

// BudgetReason is Unhealthy: legacy repair's moves count against the Unhealthy budgets, as repair's do.
func (l *LegacyRepair) BudgetReason() v1.DisruptionReason { return v1.DisruptionReasonUnhealthy }

// Class is repair's: the node's do-not-disrupt annotation and an uninitialized node don't stop it, and its drain bound
// lets it past blocking pods.
func (l *LegacyRepair) Class() string { return RepairDisruptionClass }

func (l *LegacyRepair) ConsolidationType() string { return "" }

func (l *LegacyRepair) Priority() Priority { return PriorityRepair }

// Delay is 0: the controller deleted the node as soon as its toleration passed.
func (l *LegacyRepair) Delay() time.Duration { return 0 }
