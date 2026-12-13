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
	"cmp"
	"context"
	"slices"
	"sort"
	"strings"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// PairConsolidation deletes two nodes of one NodePool and zone, or replaces them with one cheaper node. Multi-node
// consolidation tries only prefixes of its order, so it misses pairs that together fit a cheaper shape.
type PairConsolidation struct{ consolidation }

func NewPairConsolidation(opts ...option.Function[MethodOptions]) *PairConsolidation {
	return &PairConsolidation{newConsolidation(opts...)}
}

func (pc *PairConsolidation) Facts() planner.Facts { return pc.facts("pair") }

func (pc *PairConsolidation) ShouldDisrupt(ctx context.Context, c *planner.Candidate) (bool, string) {
	return pc.underutilized(ctx, c)
}

// Generate simulates the pairs with the highest estimated savings first, and adds the first that consolidates. It
// simulates at most 50 pairs a pass; the next pass resumes after the last pair it tried. A pair whose simulation
// fails is logged and counted, and the search goes on: an error returned would end the round, and with it the other
// consolidation methods' moves.
func (pc *PairConsolidation) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	pairs, ok := pc.pairs(ctx, p, candidates)
	if !ok {
		// The time budget ran out building the estimate (OutOfTime): the next pass resumes where its last search stopped.
		return nil
	}
	for pr := range planner.Each(p, pairs, planner.AtMost(50)) {
		added, err := pc.consolidate(ctx, p, pr.a, pr.b)
		if err != nil {
			p.Errored(ctx, err, "failed computing pair consolidation", "pair", pr.Key())
			continue
		}
		if added {
			return nil
		}
	}
	return nil
}

type pair struct {
	a, b     *planner.Candidate
	estimate float64
}

// Key names the pair for Each.
func (pr pair) Key() string { return pr.a.Key() + "|" + pr.b.Key() }

// pairs are the pairs of one NodePool and zone, among the first 100 of each in consolidation order (at most 4,950
// estimates), that the plan allows and that are estimated to save, highest estimate first. Building them counts
// against the pass's time budget: it reports false if the budget ran out first.
func (pc *PairConsolidation) pairs(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) ([]pair, bool) {
	var out []pair
	groups := lo.GroupBy(pc.order(candidates), func(c *planner.Candidate) string { return c.NodePool.Name + "/" + c.Zone() })
	for _, group := range groups {
		if len(group) < 2 {
			continue
		}
		if p.OutOfTime() {
			return nil, false
		}
		group = lo.Slice(group, 0, 100)
		its, err := p.Reader().InstanceTypes(ctx, group[0].NodePool)
		if err != nil {
			log.FromContext(ctx).Error(err, "listing instance types for pair consolidation", "NodePool", group[0].NodePool.Name)
			continue
		}
		est := newPairEstimate(ctx, group[0].NodePool, group[0].Zone(), its)
		// Each candidate's pod requests and DaemonSet overhead, summed once rather than once per pair.
		requests := lo.Map(group, func(c *planner.Candidate, _ int) corev1.ResourceList { return c.PodRequests() })
		daemons := lo.Map(group, func(c *planner.Candidate, _ int) corev1.ResourceList { return c.DaemonSetRequests() })
		need := corev1.ResourceList{}
		for i, a := range group {
			if p.OutOfTime() {
				return nil, false
			}
			for j := i + 1; j < len(group); j++ {
				b := group[j]
				// The budget covers both, and deleting both, the best a pair can do, passes Balanced.
				if !p.Allows(ctx, a, b) {
					continue
				}
				// The replacement holds both nodes' pods and the larger of their DaemonSet overheads.
				clear(need)
				resources.MergeInto(resources.MergeInto(resources.MergeInto(need, requests[i]), requests[j]), resources.MaxResources(daemons[i], daemons[j]))
				if e, ok := est.savings(a, b, need); ok {
					out = append(out, pair{a, b, e})
				}
			}
		}
	}
	slices.SortStableFunc(out, func(x, y pair) int {
		return cmp.Or(cmp.Compare(y.estimate, x.estimate), strings.Compare(x.Key(), y.Key()))
	})
	return out, true
}

// pairEstimate estimates what replacing a pair of one NodePool and zone with one node saves, with the filters the
// framework's cheaper rule narrows the simulation's replacement by (planner.LaunchCheaper): the NodePool's
// requirements (capacity types among them) in the zone, spot to spot only with its gate (planner.CheaperOptions), and
// a price (planner.CheaperPrice) below planner.CheaperBound (so not a pair's own instance type at what that node
// costs). It ignores minValues and the pods' own scheduling constraints, so it can only be optimistic: it
// orders the pairs worth simulating, and leaves out those no simulation could consolidate by replacement.
type pairEstimate struct {
	// mixed is for pairs with an on-demand or reserved node, spot for pairs of spot nodes.
	mixed, spot replacements
}

// replacements are the instance types that may replace a kind of pair, cheapest first, or why none may.
type replacements struct {
	types  []replacementType
	byName map[string]corev1.ResourceList
	why    string
}

type replacementType struct {
	allocatable corev1.ResourceList
	// cheapest is what the type launches for at least (the move's savings count it); worst is what the cheaper rule
	// compares (planner.CheaperPrice).
	cheapest      float64
	cheapestPrice planner.Price
	worst         planner.Price
}

func newPairEstimate(ctx context.Context, np *v1.NodePool, zone string, its []*cloudprovider.InstanceType) pairEstimate {
	return pairEstimate{mixed: newReplacements(ctx, np, zone, its, false), spot: newReplacements(ctx, np, zone, its, true)}
}

func newReplacements(ctx context.Context, np *v1.NodePool, zone string, its []*cloudprovider.InstanceType, allSpot bool) replacements {
	reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(np.Spec.Template.Spec.Requirements...)
	reqs.Add(planner.InZone(zone).Values()...)
	nc := &pscheduling.NodeClaim{NodeClaimTemplate: pscheduling.NodeClaimTemplate{NodePoolName: np.Name, Requirements: reqs,
		InstanceTypeOptions: cloudprovider.InstanceTypes(its).Compatible(reqs)}}
	if _, why := planner.CheaperOptions(ctx, nc, allSpot); why != "" {
		return replacements{why: why}
	}
	out := replacements{byName: lo.SliceToMap(nc.InstanceTypeOptions, func(it *cloudprovider.InstanceType) (string, corev1.ResourceList) {
		return it.Name, it.Allocatable()
	})}
	for _, it := range nc.InstanceTypeOptions {
		if len(it.Offerings.Launchable().Compatible(nc.Requirements)) == 0 {
			continue
		}
		cheapest := planner.CheapestLaunchPrice(&pscheduling.NodeClaim{NodeClaimTemplate: pscheduling.NodeClaimTemplate{
			Requirements: nc.Requirements, InstanceTypeOptions: []*cloudprovider.InstanceType{it}}})
		out.types = append(out.types, replacementType{allocatable: it.Allocatable(), cheapest: cheapest,
			cheapestPrice: planner.PriceOf(cheapest), worst: planner.CheaperPrice(it, nc.Requirements)})
	}
	sort.SliceStable(out.types, func(i, j int) bool { return out.types[i].cheapest < out.types[j].cheapest })
	return out
}

// savings is what replacing a and b with the cheapest type that holds need is estimated to save, and false if no type
// that may replace them holds it.
func (e pairEstimate) savings(a, b *planner.Candidate, need corev1.ResourceList) (float64, bool) {
	sources := []*planner.Candidate{a, b}
	r := lo.Ternary(planner.AllSpot(sources), e.spot, e.mixed)
	if r.why != "" {
		return 0, false
	}
	// The simulation's replacement may launch the types that hold the pods; a source's own type among them caps it.
	own := sets.New[string]()
	for _, c := range sources {
		if it := c.InstanceType(); it != nil {
			if alloc, ok := r.byName[it.Name]; ok && resources.Fits(need, alloc) {
				own.Insert(it.Name)
			}
		}
	}
	limit := planner.CheaperBound(own, sources)
	for _, t := range r.types {
		if t.cheapestPrice >= limit {
			break
		}
		if t.worst < limit && resources.Fits(need, t.allocatable) {
			return planner.SumPrice(sources) - t.cheapest, true
		}
	}
	return 0, false
}
