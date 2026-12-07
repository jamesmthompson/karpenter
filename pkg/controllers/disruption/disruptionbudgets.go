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
	"strings"

	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
)

// This file is the disruption budget rule, the one place it is written: how a NodePool's budget is read (Budgets),
// what deleting sources needs from it (budgetNeed), and whether a budget covers that need (BudgetsLeft.Covers). The
// budget check, every generator and the executor's admission call these; none compares a budget with a need itself.

// BudgetsLeft is how many more nodes each NodePool's disruption budget lets be disrupted for one reason. A NodePool
// that isn't in the map allows none.
type BudgetsLeft map[string]int

// Covers is the budget rule: every NodePool has at least the disruptions deleting sources needs (budgetNeed: initialized
// sources only). It is the only comparison of a budget with a need.
func (b BudgetsLeft) Covers(sources []*Candidate, reason v1.DisruptionReason) error {
	return b.coversIn(sources, reason, nil)
}

// coversIn is Covers in the NodePools in accepts only (every NodePool if in is nil). The executor's admission uses it to
// judge only the NodePools some other move holds budget in.
func (b BudgetsLeft) coversIn(sources []*Candidate, reason v1.DisruptionReason, in sets.Set[string]) error {
	for pool, n := range budgetNeed(sources) {
		if in != nil && !in.Has(pool) {
			continue
		}
		if b[pool] < n {
			return fmt.Errorf("NodePool %s allows %d more %s disruptions, the move needs %d", pool, b[pool], strings.ToLower(string(reason)), n)
		}
	}
	return nil
}

// Take is Covers, then subtracts the need, for a generator that builds several independent moves from one budget.
func (b BudgetsLeft) Take(sources []*Candidate, reason v1.DisruptionReason) error {
	if err := b.Covers(sources, reason); err != nil {
		return err
	}
	for pool, n := range budgetNeed(sources) {
		b[pool] -= n
	}
	return nil
}

// TakeEach keeps, in order, the candidates Take accepts one at a time: the batched form of Covers.
func (b BudgetsLeft) TakeEach(candidates []*Candidate, reason v1.DisruptionReason) []*Candidate {
	return lo.Filter(candidates, func(c *Candidate, _ int) bool { return b.Take([]*Candidate{c}, reason) == nil })
}

// Charge subtracts what other moves' sources already take, at least 0 per NodePool, from the NodePools in the map:
// earlier moves in the pass, or moves the executor counts as holding budget. It checks nothing. It returns the NodePools
// it charged.
func (b BudgetsLeft) Charge(sources ...[]*Candidate) sets.Set[string] {
	charged := sets.New[string]()
	for _, s := range sources {
		for pool, n := range budgetNeed(s) {
			charged.Insert(pool)
			if left, ok := b[pool]; ok {
				b[pool] = max(left-n, 0)
			}
		}
	}
	return charged
}

// budgetNeed is how many disruptions deleting sources takes from each NodePool's budget. Uninitialized sources run no
// workload, so they neither need nor consume budget.
func budgetNeed(sources []*Candidate) map[string]int {
	return lo.MapValues(poolShares(lo.Filter(sources, func(c *Candidate, _ int) bool { return c.Initialized() })),
		func(s poolShare, _ string) int { return s.nodes })
}

// Budget: the disruption budgets for the move's budget reason still cover its sources in each NodePool. As in
// Reader.Budgets, only initialized sources count against a budget; for the Unhealthy reason (repair),
// NotReady nodes don't consume the budget either.
//
// The counts it reads are the ones cluster state keeps for each NodePool (state.Cluster.BudgetCount), not a recount:
// recounting under cluster state's read lock at every read made a 5,000-node pass 70-97% slower. They are right only
// if every change to cluster state recounts the nodes it touched; the spec "matches a recount after every kind of
// cluster state change" in state/budgets_test.go checks that, and shadow mode recounts at every read.
func (ch Checks) Budget() Check {
	c := ch.check(CheckBudget, beforeSteps1And2, func(ctx context.Context, s *Reader, m *Move, _ Step) error {
		budgets, err := s.Budgets(ctx, m.BudgetReason())
		if err != nil {
			return err
		}
		if err := budgets.Covers(m.Sources(), m.BudgetReason()); err != nil {
			return failed(err)
		}
		return nil
	})
	return c
}

// Budgets returns the disruption budgets left for reason in each NodePool: the most its budgets allow now, less the
// nodes already being disrupted. This is the one way planning and checks read budgets.
//
// The node counts are the ones cluster state keeps for each NodePool (state.Cluster.BudgetCount), not a recount:
// recounting under cluster state's read lock at every read made a 5,000-node pass 70-97% slower. They are right only
// if every change to cluster state recounts the nodes it touched; the spec "matches a recount after every kind of
// cluster state change" in state/budgets_test.go checks that, and shadow mode recounts at every read.
func (s *Reader) Budgets(ctx context.Context, reason v1.DisruptionReason) (BudgetsLeft, error) {
	budgets, err := s.budgets(ctx, reason)
	if err != nil {
		return nil, err
	}
	return leftOf(budgets), nil
}

// PlanningBudgets is Budgets for planning: it also publishes each NodePool's budget as metrics, and a
// NodePoolBlockedForDisruptionReason event for a NodePool with nodes whose budget allows no disruption, as today's
// planning does.
func (s *Reader) PlanningBudgets(ctx context.Context, reason v1.DisruptionReason) (BudgetsLeft, error) {
	budgets, err := s.budgets(ctx, reason)
	if err != nil {
		return nil, err
	}
	for name, b := range budgets {
		labels := map[string]string{metrics.NodePoolLabel: name, metrics.ReasonLabel: strings.ToLower(string(reason))}
		NodePoolAllowedDisruptions.Set(float64(b.allowed), labels)
		NodePoolNodesConsumingBudgets.Set(float64(b.busy), labels)
		if b.nodes != 0 && b.allowed == 0 {
			s.recorder.Publish(disruptionevents.NodePoolBlockedForDisruptionReason(b.nodePool, reason))
		}
	}
	return leftOf(budgets), nil
}

// poolBudget is one NodePool's disruption budget for a reason: how many disruptions it allows, of how many nodes, and
// how many of its nodes are being disrupted.
type poolBudget struct {
	nodePool             *v1.NodePool
	allowed, nodes, busy int
}

func (b poolBudget) left() int { return max(b.allowed-b.busy, 0) }

func (s *Reader) budgets(ctx context.Context, reason v1.DisruptionReason) (map[string]poolBudget, error) {
	pools, err := s.managedNodePools(ctx)
	if err != nil {
		return nil, err
	}
	return s.budgetsOf(pools, reason), nil
}

// budgetsOf is budgets for NodePools already listed. It reads only cluster state's counts and the clock, so the
// executor can read it under its lock (Executor.admit).
func (s *Reader) budgetsOf(pools map[string]*v1.NodePool, reason v1.DisruptionReason) map[string]poolBudget {
	shadowBudgetRead(s)
	out := make(map[string]poolBudget, len(pools))
	for name, np := range pools {
		out[name] = newPoolBudget(np, s.ch.clock, s.ch.cluster.BudgetCount(name), reason)
	}
	return out
}

// newPoolBudget is a NodePool's budget for reason, with its nodes counted as count.
func newPoolBudget(np *v1.NodePool, clk clock.Clock, count state.BudgetCount, reason v1.DisruptionReason) poolBudget {
	return poolBudget{nodePool: np, allowed: np.MustGetAllowedDisruptions(clk, count.Nodes, reason), nodes: count.Nodes,
		busy: count.DisruptingFor(reason)}
}

// leftOf is what each NodePool's budget has left.
func leftOf(budgets map[string]poolBudget) BudgetsLeft {
	return lo.MapValues(budgets, func(b poolBudget, _ string) int { return b.left() })
}
