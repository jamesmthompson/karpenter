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
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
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
// simulates at most 50 pairs a pass; the next pass resumes after the last pair it tried.
func (pc *PairConsolidation) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	for pr := range planner.Each(p, pc.pairs(ctx, p, candidates), pair.key, planner.AtMost(50)) {
		if added, err := pc.consolidate(ctx, p, pr.a, pr.b); added || err != nil {
			return err
		}
	}
	return nil
}

type pair struct {
	a, b     *planner.Candidate
	estimate float64
}

func (pr pair) key() string { return pr.a.Key() + "|" + pr.b.Key() }

// pairs are the pairs of one NodePool and zone, among the first 100 of each in consolidation order (at most 4,950
// estimates), that the plan allows and that are estimated to save, highest estimate first.
func (pc *PairConsolidation) pairs(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) []pair {
	var out []pair
	groups := lo.GroupBy(pc.order(candidates), func(c *planner.Candidate) string { return c.NodePool.Name + "/" + c.Zone() })
	for _, group := range groups {
		group = lo.Slice(group, 0, 100)
		its, err := p.Reader().InstanceTypes(ctx, group[0].NodePool)
		if err != nil {
			log.FromContext(ctx).Error(err, "listing instance types for pair consolidation", "NodePool", group[0].NodePool.Name)
			continue
		}
		fits := cheapestFits(its, group[0].Zone())
		// Each candidate's pod requests, summed once rather than once per pair.
		requests := lo.Map(group, func(c *planner.Candidate, _ int) corev1.ResourceList { return c.PodRequests() })
		need := corev1.ResourceList{}
		for i, a := range group {
			for j := i + 1; j < len(group); j++ {
				b := group[j]
				// The budget covers both, and deleting both, the best a pair can do, passes Balanced.
				if !p.Allows(ctx, a, b) {
					continue
				}
				clear(need)
				resources.MergeInto(resources.MergeInto(need, requests[i]), requests[j])
				if e := a.Price + b.Price - cheapestFor(fits, need); e > 0 {
					out = append(out, pair{a, b, e})
				}
			}
		}
	}
	slices.SortStableFunc(out, func(x, y pair) int {
		return cmp.Or(cmp.Compare(y.estimate, x.estimate), strings.Compare(x.key(), y.key()))
	})
	return out
}

type fit struct {
	allocatable corev1.ResourceList
	price       float64
}

// cheapestFits are the instance types, with their cheapest launchable price in the zone, cheapest first. Only the
// order of pairs depends on them; the simulation decides.
func cheapestFits(its []*cloudprovider.InstanceType, zone string) []fit {
	var out []fit
	for _, it := range its {
		if o := it.Offerings.Launchable().Compatible(planner.InZone(zone)).Cheapest(); o != nil {
			out = append(out, fit{it.Allocatable(), o.Price})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].price < out[j].price })
	return out
}

// cheapestFor is the price of the cheapest fit that holds need, or +Inf.
func cheapestFor(fits []fit, need corev1.ResourceList) float64 {
	if i := slices.IndexFunc(fits, func(f fit) bool { return resources.Fits(need, f.allocatable) }); i >= 0 {
		return fits[i].price
	}
	return math.Inf(1)
}
