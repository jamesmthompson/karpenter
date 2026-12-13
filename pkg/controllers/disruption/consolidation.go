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
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// MinInstanceTypesForSpotToSpotConsolidation is the minimum number of instance types cheaper than a spot node that
// single-node consolidation needs to replace it with a spot node (the framework's cheaper rule).
const MinInstanceTypesForSpotToSpotConsolidation = planner.MinInstanceTypesForSpotToSpotConsolidation

// consolidation is what single-node, multi-node and pair consolidation share: the candidate rule (underutilized), the
// order they try candidates in (order), and the move they make (consolidate).
type consolidation struct {
	delay time.Duration
}

func newConsolidation(opts ...option.Function[MethodOptions]) consolidation {
	return consolidation{delay: moveDelay(opts...)}
}

// facts are a consolidation method's facts; metric is its consolidation_type label.
func (c consolidation) facts(metric string) planner.Facts {
	return planner.Facts{Reason: v1.DisruptionReasonUnderutilized, Class: planner.Graceful, Priority: planner.PriorityCost,
		Delay: c.delay, Search: true, Metric: metric}
}

// underutilized is the consolidation candidate rule: a node of a dynamic NodePool with consolidation enabled and a
// policy that allows consolidating a node with pods, whose instance type, capacity type and zone are known (for its
// price), that isn't empty (emptiness deletes empty nodes, against the Empty budgets), and that has been
// Consolidatable past its NodePool's consolidateAfter.
func (consolidation) underutilized(_ context.Context, c *planner.Candidate) (bool, string) {
	if ok, why := consolidationAllowed(c.NodePool); !ok {
		return false, why
	}
	if c.InstanceType() == nil {
		return false, fmt.Sprintf("Instance Type %q not found", c.Labels()[corev1.LabelInstanceTypeStable])
	}
	if _, ok := c.Labels()[v1.CapacityTypeLabelKey]; !ok {
		return false, fmt.Sprintf("Node does not have label %q", v1.CapacityTypeLabelKey)
	}
	if _, ok := c.Labels()[corev1.LabelTopologyZone]; !ok {
		return false, fmt.Sprintf("Node does not have label %q", corev1.LabelTopologyZone)
	}
	if c.IsEmpty() {
		return false, ""
	}
	if c.NodePool.Spec.Disruption.ConsolidationPolicy == v1.ConsolidationPolicyWhenEmpty {
		return false, fmt.Sprintf("NodePool %q has consolidation policy WhenEmpty, but node is not empty", c.NodePool.Name)
	}
	return pastConsolidateAfter(c), ""
}

// order is the consolidation order: cost per unit of disruption, highest first, so a search that stops early has
// tried the moves worth the most.
func (consolidation) order(candidates []*planner.Candidate) []*planner.Candidate {
	return bySavingsRatio(candidates)
}

// consolidate simulates removing sources and adds the move it allows: delete them if their pods fit elsewhere, or
// replace them with one cheaper node. It reports whether the plan took the move.
func (consolidation) consolidate(ctx context.Context, p *planner.Plan, sources ...*planner.Candidate) (bool, error) {
	m, err := consolidationMove(ctx, p, sources...)
	if m == nil || err != nil {
		return false, err
	}
	return p.Add(ctx, m), nil
}

// consolidationMove is the move consolidate would add, or nil: delete the sources, or replace them with one node
// cheaper than they are (planner.LaunchCheaper: the framework narrows the launch, the spot rules among it). Why there
// is none is published for a single source.
func consolidationMove(ctx context.Context, p *planner.Plan, sources ...*planner.Candidate) (*planner.Move, error) {
	sim, err := p.Simulate(ctx, sources)
	if err != nil {
		return nil, err
	}
	if !sim.AllPlaced() {
		return nil, nil
	}
	m := sim.Move(planner.LaunchCheaper())
	if why := m.PriceRefusal(); why != "" {
		if len(sources) == 1 {
			p.Blocked(sources[0], pretty.Sentence(why))
		}
		return nil, nil
	}
	return m, nil
}

// interweaved orders candidates by NodePool in turn, each NodePool's in their order, so a search that stops early
// has tried some of each.
func interweaved(candidates []*planner.Candidate) []*planner.Candidate {
	byPool := lo.GroupBy(candidates, func(c *planner.Candidate) string { return c.NodePool.Name })
	pools := lo.Keys(byPool)
	sort.Strings(pools)
	var out []*planner.Candidate
	for i := 0; len(out) < len(candidates); i++ {
		for _, pool := range pools {
			if i < len(byPool[pool]) {
				out = append(out, byPool[pool][i])
			}
		}
	}
	return out
}
