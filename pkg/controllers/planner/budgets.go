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

package planner

import (
	"context"
	"fmt"
	"strings"

	"github.com/samber/lo"
	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
)

// This file is the disruption budget rule, the one place it is written: how a NodePool's budget is read
// (PoolBudgets), what disrupting sources needs from it (need), and the counted rule that puts them together
// (budgetRule), which planning, the budget check and the executor's admission apply the way they apply every counted
// rule (counts.go).

// Budget is the reason whose NodePool budgets the moves count against.
func (f Facts) Budget() v1.DisruptionReason {
	if f.BudgetReason != "" {
		return f.BudgetReason
	}
	return f.Reason
}

// Budgets is how many more nodes each NodePool's budget lets be disrupted for one reason. A NodePool not in it allows
// none.
type Budgets map[string]int

// PoolBudget is one NodePool's budget for a reason: how many disruptions it allows, of how many nodes, and how many of
// its nodes are being disrupted.
type PoolBudget struct {
	NodePool             *v1.NodePool
	Allowed, Nodes, Busy int
}

// Left is what the budget has left.
func (b PoolBudget) Left() int { return max(b.Allowed-b.Busy, 0) }

// need is how many disruptions disrupting sources takes from each NodePool's budget. Uninitialized sources run no
// workload, so they neither need nor consume budget.
func need(sources []*Candidate) map[string]int {
	out := map[string]int{}
	for _, c := range sources {
		if c.Initialized() {
			out[c.NodePool.Name]++
		}
	}
	return out
}

// PoolBudgets returns each managed NodePool's budget for reason, from the counts cluster state keeps for each
// NodePool (state.Cluster.BudgetCount), not a recount: recounting at every read made a 5,000-node pass 70-97% slower.
// The counts are right only if every change to cluster state recounts the nodes it touched; state/budgets_test.go
// checks that, and shadow mode recounts at every read.
func (r *Reader) PoolBudgets(ctx context.Context, reason v1.DisruptionReason) (map[string]PoolBudget, error) {
	pools, err := r.NodePools(ctx)
	if err != nil {
		return nil, err
	}
	return r.poolBudgetsOf(pools, reason), nil
}

// poolBudgetsOf is PoolBudgets for NodePools already listed. It reads only cluster state's counts and the clock.
func (r *Reader) poolBudgetsOf(pools map[string]*v1.NodePool, reason v1.DisruptionReason) map[string]PoolBudget {
	shadowBudgetRead(r)
	out := make(map[string]PoolBudget, len(pools))
	for name, np := range pools {
		out[name] = poolBudget(np, r.Clock, r.Cluster.BudgetCount(name), reason)
	}
	return out
}

// poolBudget is a NodePool's budget for reason, given its counts.
func poolBudget(np *v1.NodePool, clk clock.Clock, count state.BudgetCount, reason v1.DisruptionReason) PoolBudget {
	return PoolBudget{NodePool: np, Allowed: np.MustGetAllowedDisruptions(clk, count.Nodes, reason), Nodes: count.Nodes, Busy: count.DisruptingFor(reason)}
}

// BudgetsLeft is what each NodePool's budget for reason has left, given counts of its nodes (state.CountBudgets), for
// a reader with its own list of nodes (pod deletion cost).
func BudgetsLeft(clk clock.Clock, pools map[string]*v1.NodePool, counts map[string]state.BudgetCount, reason v1.DisruptionReason) map[string]int {
	return lo.MapValues(pools, func(np *v1.NodePool, name string) int { return poolBudget(np, clk, counts[name], reason).Left() })
}

// Budgets returns what each NodePool's budget for reason has left.
func (r *Reader) Budgets(ctx context.Context, reason v1.DisruptionReason) (Budgets, error) {
	pools, err := r.PoolBudgets(ctx, reason)
	if err != nil {
		return nil, err
	}
	return lo.MapValues(pools, func(b PoolBudget, _ string) int { return b.Left() }), nil
}

// CheckBudget names the budget rule's check.
const CheckBudget = "budget"

// budgetRule is the disruption budget as a counted rule: a source takes one of its NodePool's disruptions for the
// move's budget reason (need), and a NodePool has what its budget allows less the nodes disrupting (PoolBudget.Left).
type budgetRule struct{}

func (budgetRule) name() string { return CheckBudget }

func (budgetRule) need(_ Facts, sources []*Candidate) map[string]int { return need(sources) }

func (budgetRule) read(ctx context.Context, r *Reader, f Facts) (func() tally, error) {
	pools, err := r.NodePools(ctx)
	if err != nil {
		return nil, err
	}
	return func() tally {
		return tally{left: lo.MapValues(r.poolBudgetsOf(pools, f.Budget()), func(b PoolBudget, _ string) int { return b.Left() })}
	}, nil
}

func (budgetRule) planning(ctx context.Context, ps *Pass, f Facts) (tally, error) {
	budgets, err := ps.planningBudgets(ctx, f)
	return tally{left: budgets}, err
}

func (budgetRule) refusal(f Facts, pool string, left, need int) string {
	return fmt.Sprintf("NodePool %s allows %d more %s disruptions, the move needs %d", pool, left, strings.ToLower(string(f.Budget())), need)
}

// planningBudgets are what the budgets for the method's budget reason have left, for planning (budgetRule.planning,
// read once in the pass for each reason): it publishes a NodePoolBlockedForDisruptionReason event for each NodePool
// with nodes whose budget allows no disruption, and the budget metrics.
func (ps *Pass) planningBudgets(ctx context.Context, f Facts) (Budgets, error) {
	pools, err := ps.reader.PoolBudgets(ctx, f.Budget())
	if err != nil {
		return nil, fmt.Errorf("building disruption budgets, %w", err)
	}
	for name, b := range pools {
		labels := map[string]string{metrics.NodePoolLabel: name, metrics.ReasonLabel: strings.ToLower(string(f.Budget()))}
		disruptionmetrics.NodePoolAllowedDisruptions.Set(float64(b.Allowed), labels)
		disruptionmetrics.NodePoolNodesConsumingBudgets.Set(float64(b.Busy), labels)
		if b.Nodes != 0 && b.Allowed == 0 {
			ps.recorder.Publish(disruptionevents.NodePoolBlockedForDisruptionReason(b.NodePool, f.Budget()))
		}
	}
	return lo.MapValues(pools, func(b PoolBudget, _ string) int { return b.Left() }), nil
}
