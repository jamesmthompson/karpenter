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
	"sort"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// MinInstanceTypesForSpotToSpotConsolidation is the minimum number of instance types cheaper than a spot node that
// single-node consolidation needs to replace it with a spot node.
const MinInstanceTypesForSpotToSpotConsolidation = 15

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

// consolidationMove is the move consolidate would add, or nil. Why there is none is published for a single source.
func consolidationMove(ctx context.Context, p *planner.Plan, sources ...*planner.Candidate) (*planner.Move, error) {
	blocked := func(why string) {
		if len(sources) == 1 && why != "" {
			p.Blocked(sources[0], pretty.Sentence(why))
		}
	}
	sim, err := p.Simulate(ctx, sources)
	if err != nil {
		return nil, err
	}
	if !sim.AllPlaced() {
		return nil, nil
	}
	ncs := sim.NewNodeClaims()
	switch len(ncs) {
	case 0:
		return sim.Move(), nil
	case 1:
	default:
		blocked(fmt.Sprintf("Can't remove without creating %d candidates", len(ncs)))
		return nil, nil
	}
	nc, why := cheaperReplacement(ctx, ncs[0], sources)
	if nc == nil {
		blocked(why)
		return nil, nil
	}
	return sim.Move(planner.Launching(nc)), nil
}

// cheaperReplacement narrows the simulation's new NodeClaim to what replaces sources for less: the instance types that
// may replace them (replacementOptions), launching for less than replacementCap, pinned to spot if it may launch spot
// and on-demand (a spot shortage then fails the launch instead of launching dearer on-demand). A single spot source is
// replaced only by one of the 15 cheapest types, and only if there are 15 cheaper. It narrows the simulation's
// NodeClaim in place, and returns nil and why if nothing is left.
func cheaperReplacement(ctx context.Context, nc *pscheduling.NodeClaim, sources []*planner.Candidate) (*pscheduling.NodeClaim, string) {
	spot, why := replacementOptions(ctx, nc, allSpot(sources))
	if why != "" {
		return nil, why
	}
	capped, err := nc.RemoveInstanceTypeOptionsByPriceAndMinValues(nc.Requirements, replacementCap(typeNames(nc), sources))
	if err != nil {
		return nil, fmt.Sprintf("Filtering by price: %v", err)
	}
	if len(capped.InstanceTypeOptions) == 0 {
		return nil, "Can't replace with a cheaper node"
	}
	if !spot {
		pinToSpot(capped)
		return capped, ""
	}
	if len(sources) > 1 {
		return capped, ""
	}
	// A single spot node is replaced only if at least 15 types are cheaper, and only by the 15 cheapest (or as many as
	// minValues needs): the launch then picks one of them, and the next pass doesn't replace it again with a cheaper
	// one of a longer list.
	if len(capped.InstanceTypeOptions) < MinInstanceTypesForSpotToSpotConsolidation {
		return nil, fmt.Sprintf("SpotToSpotConsolidation requires %d cheaper instance type options than the current candidate to consolidate, got %d",
			MinInstanceTypesForSpotToSpotConsolidation, len(capped.InstanceTypeOptions))
	}
	keep := MinInstanceTypesForSpotToSpotConsolidation
	if capped.Requirements.HasMinValues() {
		minTypes, _, _ := capped.InstanceTypeOptions.SatisfiesMinValues(capped.Requirements)
		keep = max(keep, minTypes)
	}
	capped.InstanceTypeOptions = lo.Slice(capped.InstanceTypeOptions, 0, keep)
	return capped, ""
}

// pinToSpot requires spot for a launch that allows spot and on-demand and has a launchable spot offering, so a spot
// shortage fails the launch instead of falling back to dearer on-demand: the price consolidation filtered by
// (WorstLaunchPrice) is the spot price of such a launch. It changes nc.
func pinToSpot(nc *pscheduling.NodeClaim) {
	ct := nc.Requirements.Get(v1.CapacityTypeLabelKey)
	if cloudprovider.HasCapacityTypeClass(ct, cloudprovider.CapacityTypeClassSpot) &&
		cloudprovider.HasCapacityTypeClass(ct, cloudprovider.CapacityTypeClassOnDemand) && hasSpotOffering(nc) {
		nc.Requirements.Add(scheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeSpot))
	}
}

func hasSpotOffering(nc *pscheduling.NodeClaim) bool {
	return lo.ContainsBy(nc.InstanceTypeOptions, func(it *cloudprovider.InstanceType) bool {
		return it.Offerings.Launchable().Compatible(nc.Requirements).HasCompatible(cloudprovider.CapacityTypeClassRequirements(cloudprovider.CapacityTypeClassSpot))
	})
}

// replacementOptions narrows nc, in place, to the instance types that may replace sources, cheapest first, before any
// price cap: sources that are all spot (allSpot), where nc may launch spot, only by spot, and only with the
// SpotToSpotConsolidation gate. It reports whether the replacement is spot to spot, and why nothing may replace the
// sources ("" if something may).
func replacementOptions(ctx context.Context, nc *pscheduling.NodeClaim, allSpot bool) (bool, string) {
	nc.InstanceTypeOptions = nc.InstanceTypeOptions.OrderByPrice(nc.Requirements)
	if !allSpot || !nc.Requirements.Get(v1.CapacityTypeLabelKey).Has(v1.CapacityTypeSpot) {
		return false, ""
	}
	if !options.FromContext(ctx).FeatureGates.SpotToSpotConsolidation {
		return true, "SpotToSpotConsolidation is disabled, can't replace a spot node with a spot node"
	}
	nc.Requirements.Add(scheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeSpot))
	nc.InstanceTypeOptions = nc.InstanceTypeOptions.Compatible(nc.Requirements)
	return true, ""
}

// allSpot reports whether every source is a spot node.
func allSpot(sources []*planner.Candidate) bool {
	return lo.EveryBy(sources, func(c *planner.Candidate) bool { return c.CapacityType() == v1.CapacityTypeSpot })
}

// replacementCap is the price a replacement of sources must launch for less than: the sources together, and any
// source whose own instance type is among own (the types the replacement may launch), since a replacement never
// launches a source's own type for what that source costs.
func replacementCap(own sets.Set[string], sources []*planner.Candidate) float64 {
	out := planner.SumPrice(sources)
	for _, c := range sources {
		if c.InstanceType() != nil && own.Has(c.InstanceType().Name) && c.Price > 0 {
			out = math.Min(out, c.Price)
		}
	}
	return out
}

// typeNames are the names of the instance types nc may launch.
func typeNames(nc *pscheduling.NodeClaim) sets.Set[string] {
	return sets.New(lo.Map(nc.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })...)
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
