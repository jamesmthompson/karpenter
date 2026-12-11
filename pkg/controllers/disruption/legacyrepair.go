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
	"regexp"
	"sort"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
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
// served where they are, and waiting for them helps no one.
//
// It doesn't launch a replacement before deleting: its move removes first, and the new NodeClaims its simulation
// planned are its refills, which provisioning launches. So the destinations check stops it when its pods would have
// nowhere to go. As the controller didn't, it doesn't reboot (it ignores policies with other actions), honor
// do-not-repair, or rank nodes by repair score. A NodeClaim without a NodePool has no budget or limits, so it can't be
// a move's source, and legacy repair leaves it alone, where the controller deleted it.
type LegacyRepair struct {
	clock    clock.Clock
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
func NewLegacyRepair(cp cloudprovider.CloudProvider, clk clock.Clock) *LegacyRepair {
	return &LegacyRepair{clock: clk, policies: lo.FilterMap(cp.RepairPolicies(), func(p cloudprovider.RepairPolicy, _ int) (legacyPolicy, bool) {
		return legacyPolicy{RepairPolicy: p, reasonRegex: lo.Ternary(p.ReasonRegex == "", nil, regexp.MustCompile(p.ReasonRegex))},
			p.Action == cloudprovider.ReplaceNode
	})}
}

// Facts are repair's, with legacy repair's unhealthy cutoff. Its class is repair's: the node's do-not-disrupt
// annotation and an uninitialized node don't stop it, and its drain bound lets it past blocking pods.
func (l *LegacyRepair) Facts() planner.Facts {
	return planner.Facts{
		Reason:   v1.DisruptionReasonUnhealthy,
		Class:    planner.Repair,
		Priority: planner.PriorityRepair,
		Checks:   []planner.Check{breakerCheck(l.matches)},
	}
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

// ShouldDisrupt: a node with a condition that matches a ReplaceNode policy past its toleration, while node repair is
// enabled and replaced by legacy repair.
func (l *LegacyRepair) ShouldDisrupt(ctx context.Context, c *planner.Candidate) (bool, string) {
	if !options.FromContext(ctx).FeatureGates.NodeRepair || !options.FromContext(ctx).LegacyNodeRepair || c.Node == nil {
		return false, ""
	}
	_, ok := l.unhealthy(c.Node)
	return ok, ""
}

// Generate adds a move for each candidate, in name order, that the plan allows (budget, unhealthy cutoff) and whose
// pods fit on existing nodes or on the NodeClaims provisioning would launch for them.
func (l *LegacyRepair) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].Name() < candidates[j].Name() })
	for _, c := range candidates {
		if !p.Allows(ctx, c) {
			continue
		}
		sim, err := p.Simulate(ctx, []*planner.Candidate{c})
		if err != nil {
			return err
		}
		if !sim.AllPlaced() {
			if why := sim.Errors(); why != "" {
				p.Blocked(c, pretty.Sentence(why))
			}
			continue
		}
		// The legacy contract: the node is drained at once, and replaced by provisioning once it is gone.
		p.Add(ctx, sim.Move(planner.DrainWithin(0), planner.RemoveFirst(planner.TerminateFirstLegacyRepair)))
	}
	return nil
}

// Disrupted reports the per-condition, per-image unhealthy-disrupted metric for a source as its drain starts.
func (l *LegacyRepair) Disrupted(m *planner.Move, c *planner.Candidate) {
	if cond, ok := l.unhealthy(c.Node); ok {
		recordUnhealthyDisrupted(c, cond.Type, m.DrainBound(c))
	}
}
