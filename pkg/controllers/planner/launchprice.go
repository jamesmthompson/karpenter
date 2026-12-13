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
	"math"
	"slices"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// This file is the one place that decides what a move's launches may cost, against the nodes the move replaces: which
// instance types and capacity types they may launch. A method states a price rule as a MoveOption of Simulation.Move,
// and nothing else; it computes no price and pins no capacity type. The rules:
//
//   - CapLaunches(max): together the launches cost at most max per hour, at the most they can cost (MaxLaunchPrice).
//   - CapLaunchesPercent(percent): the same, with max percent% of what the sources cost together.
//   - LaunchCheaper(): one launch that costs less than its sources, by consolidation's rules (cheaperLaunch): the
//     spot-to-spot rules, pinning a launch that may be spot or on-demand to spot, and never a source's own type for
//     what that source costs.
//
// Simulation.Move narrows the launches to the rule (priceRule.narrow); Plan.Add refuses a move whose launches can't
// meet it, and the launch-price check before step 1 judges the rule again. With Facts.RecheckPrices that check reads
// the sources' prices and the launches' offerings afresh and narrows the launches again by the same rule, from all the
// instance types the simulation planned, so a move acts only on what is within the rule at the prices when it acts.
//
// Prices are compared as Price, whole millionths of a dollar per hour, so a comparison at a boundary is exact.
//
// A planned launch has two prices. MaxLaunchPrice is the most it can cost: the cloud provider may launch any
// launchable offering its requirements allow, of any capacity type, so a cap on what a move launches is checked with
// it. CheapestLaunchPrice is the least it can cost: what the move is expected to save, used only by savings, ranking
// and the Balanced score.

// Price is a price per hour in whole millionths of a dollar. The price rules compare Prices, never float64s, so
// $1.13 at 110% is $1.243 exactly (in float64 it is 1.2429999999999999, which refuses a $1.243 replacement), and a sum
// of prices doesn't depend on the order it is added in. Prices that differ by less than half a millionth of a dollar
// per hour are equal.
type Price int64

// MaxPrice is the price of what can't launch (+Inf), and of anything dearer than it.
const MaxPrice Price = math.MaxInt64

// PriceOf is dollars per hour as a Price, rounded to the nearest millionth.
func PriceOf(dollars float64) Price {
	switch {
	case math.IsNaN(dollars) || dollars >= float64(MaxPrice)/1e6:
		return MaxPrice
	case dollars <= float64(-MaxPrice)/1e6:
		return -MaxPrice
	}
	return Price(math.Round(dollars * 1e6))
}

// Dollars is the price in dollars per hour.
func (p Price) Dollars() float64 { return float64(p) / 1e6 }

// plus adds q to p, at most MaxPrice.
func (p Price) plus(q Price) Price {
	if q > 0 && p > MaxPrice-q {
		return MaxPrice
	}
	return p + q
}

// percent is percent% of p, rounded down (so a cap never allows more than it says), at most MaxPrice.
func (p Price) percent(percent int64) Price {
	if p > 0 && percent > 0 && p > MaxPrice/Price(percent) {
		return MaxPrice
	}
	return p * Price(percent) / 100
}

// MaxLaunchPrice is the most a NodeClaim can launch at, per hour, or +Inf if it has no launchable offering.
func MaxLaunchPrice(nc *pscheduling.NodeClaim) float64 {
	return mostPrice(nc.InstanceTypeOptions, nc.Requirements)
}

// mostPrice is the most a launch of its with reqs can cost, per hour, or +Inf if it has no launchable offering.
func mostPrice(its []*cloudprovider.InstanceType, reqs scheduling.Requirements) float64 {
	offerings := launchableOfferings(its, reqs)
	if len(offerings) == 0 {
		return math.Inf(1)
	}
	return offerings.MostExpensive().Price
}

// CheapestLaunchPrice is the least a NodeClaim can launch at, per hour, or 0 if it has no launchable offering.
func CheapestLaunchPrice(nc *pscheduling.NodeClaim) float64 {
	return cheapestPrice(nc.InstanceTypeOptions, nc.Requirements)
}

// cheapestPrice is the least a launch of its with reqs can cost, per hour, or 0 if it has no launchable offering.
func cheapestPrice(its []*cloudprovider.InstanceType, reqs scheduling.Requirements) float64 {
	offerings := launchableOfferings(its, reqs)
	if len(offerings) == 0 {
		return 0
	}
	return offerings.Cheapest().Price
}

// launchableOfferings are the offerings of its that a launch with reqs can launch on.
func launchableOfferings(its []*cloudprovider.InstanceType, reqs scheduling.Requirements) cloudprovider.Offerings {
	return lo.FlatMap(its, func(it *cloudprovider.InstanceType, _ int) []*cloudprovider.Offering {
		return it.Offerings.Launchable().Compatible(reqs)
	})
}

// CapLaunches caps what the move launches: together, the most its launches can cost (MaxLaunchPrice) is at most max
// per hour. The move launches only offerings within the cap: its launches drop the instance types and, if that
// leaves too little, the capacity types that cost more (narrowedTo). Plan.Add refuses the move, and publishes why, if
// no launch fits; the check before step 1 checks the cap again (launchPriceRule). It narrows the simulation's
// NodeClaims (or those of Launching) in place. A move that removes its sources first can't be capped: provisioning,
// not the move, launches its refills.
func CapLaunches(max float64) MoveOption {
	return func(o *moveOptions) { o.price = &priceRule{kind: capAt, max: PriceOf(max)} }
}

// CapLaunchesPercent is CapLaunches with max percent% of what the move's sources cost together (110 for "at most 10%
// more"), computed in Prices, so exactly 10% more is within it. A source whose price isn't known counts 0. With
// Facts.RecheckPrices the check before step 1 caps by what the sources cost then.
func CapLaunchesPercent(percent int) MoveOption {
	return func(o *moveOptions) { o.price = &priceRule{kind: capPercent, percent: int64(percent)} }
}

// LaunchCheaper holds the move to consolidation's rule: it launches one node, and that node costs less than its
// sources (cheaperLaunch). The framework narrows the launch to the instance types and capacity types that meet it;
// a move that launches nothing meets it. If the launch can't meet it, Move.PriceRefusal says why and Plan.Add refuses
// the move. Without Facts.RecheckPrices the rule isn't judged again before step 1.
func LaunchCheaper() MoveOption {
	return func(o *moveOptions) { o.price = &priceRule{kind: cheaper} }
}

type priceKind int

const (
	capAt priceKind = iota
	capPercent
	cheaper
)

// priceRule is the rule a move's launches are held to: a MoveOption above.
type priceRule struct {
	kind    priceKind
	max     Price
	percent int64
}

// movePrice is a move's price rule, as Simulation.Move applied it.
type movePrice struct {
	rule priceRule
	// bound is the cap the launches were narrowed to (the cap rules), at planning's prices.
	bound Price
	// unfit is why the launches couldn't meet the rule ("" if they could); refills, that the move removes its sources
	// first, so it can't be held to a price.
	unfit   string
	refills bool
	// simulated are the launches as the simulation planned them, before the rule narrowed them, kept for a check
	// before step 1 that judges the rule again at the prices then (Facts.RecheckPrices).
	simulated []simulatedLaunch
}

// simulatedLaunch is a launch as the simulation planned it: its NodePool, the instance types it allowed and its
// requirements.
type simulatedLaunch struct {
	pool  string
	types sets.Set[string]
	reqs  scheduling.Requirements
}

// sourcePrice is what the price rules read of a source: its instance type, its price, and whether it is spot.
type sourcePrice struct {
	instanceType string
	price        Price
	spot         bool
}

func sourcePricesOf(sources []*Candidate) []sourcePrice {
	return lo.Map(sources, func(c *Candidate, _ int) sourcePrice {
		return sourcePrice{instanceType: lo.TernaryF(c.InstanceType() != nil, func() string { return c.InstanceType().Name }, func() string { return "" }),
			price: PriceOf(c.Price), spot: c.CapacityType() == v1.CapacityTypeSpot}
	})
}

// apply holds the move to rule: it narrows launches, in place, to what the rule allows them to launch in place of
// the move's sources at their planning prices, and records the rule on the move.
func (rule priceRule) apply(m *Move, launches []*pscheduling.NodeClaim, spotToSpot, recheck bool) {
	mp := &movePrice{rule: rule, refills: len(m.Refills) > 0}
	m.price = mp
	if mp.refills || len(launches) == 0 {
		return
	}
	if recheck {
		mp.simulated = lo.Map(launches, func(nc *pscheduling.NodeClaim, _ int) simulatedLaunch {
			return simulatedLaunch{pool: nc.NodePoolName, types: typeNames(nc.InstanceTypeOptions), reqs: scheduling.NewRequirements(nc.Requirements.Values()...)}
		})
	}
	sources := sourcePricesOf(m.Sources())
	mp.bound = rule.bound(sources)
	_, mp.unfit = rule.narrow(spotToSpot, sources, launches)
}

// bound is the cap of a cap rule, given what the sources cost.
func (rule priceRule) bound(sources []sourcePrice) Price {
	switch rule.kind {
	case capAt:
		return rule.max
	case capPercent:
		return lo.Reduce(sources, func(sum Price, s sourcePrice, _ int) Price { return sum.plus(s.price) }, 0).percent(rule.percent)
	}
	return MaxPrice
}

// narrow narrows ncs, in place, to what the rule lets them launch in place of sources, and returns the bound each
// launch's instance types were held to (typeFits) and why they couldn't be narrowed ("" if they could). Planning
// (Simulation.Move) and the check before step 1 at current prices (launchesWithinNow) both narrow by it.
func (rule priceRule) narrow(spotToSpot bool, sources []sourcePrice, ncs []*pscheduling.NodeClaim) ([]Price, string) {
	if rule.kind == cheaper {
		bound, why := cheaperLaunch(spotToSpot, sources, ncs)
		return []Price{bound}, why
	}
	return capLaunches(rule.bound(sources), ncs)
}

// typeFits says whether a launch with reqs may keep instance type it under bound (narrow's): for a cap, every
// launchable offering is within bound; for a cheaper launch, the price consolidation compares (CheaperPrice) is below
// it.
func (rule priceRule) typeFits(it *cloudprovider.InstanceType, reqs scheduling.Requirements, bound Price) bool {
	if rule.kind == cheaper {
		return CheaperPrice(it, reqs) < bound
	}
	offerings := launchableOfferings([]*cloudprovider.InstanceType{it}, reqs)
	return len(offerings) > 0 && PriceOf(offerings.MostExpensive().Price) <= bound
}

// capLaunches narrows ncs, in place, to cost together at most max per hour, and returns the bound each was narrowed
// to and why it couldn't ("" if it could). Each gets its cheapest launch price plus an equal share of what max leaves
// over all their cheapest prices; one NodeClaim gets max.
func capLaunches(max Price, ncs []*pscheduling.NodeClaim) ([]Price, string) {
	bounds := make([]Price, len(ncs))
	if len(ncs) == 1 {
		bounds[0] = max
	} else {
		cheapest := lo.Map(ncs, func(nc *pscheduling.NodeClaim, _ int) Price { return PriceOf(CheapestLaunchPrice(nc)) })
		share := (max - lo.Reduce(cheapest, func(sum Price, p Price, _ int) Price { return sum.plus(p) }, 0)) / Price(len(ncs))
		for i := range ncs {
			bounds[i] = cheapest[i].plus(share)
		}
	}
	for i, nc := range ncs {
		if why := narrowedTo(nc, bounds[i]); why != "" {
			return bounds, why
		}
	}
	return bounds, ""
}

// narrowedTo narrows nc, in place, to launch only offerings that cost at most bound per hour, by MaxLaunchPrice's
// price, and returns why it couldn't ("" if it could). A NodeClaim allows instance types and capacity types, not
// offerings, so it keeps the instance types whose every launchable offering of the capacity types it keeps is within
// bound. Of the capacity type classes nc has launchable offerings of, it keeps those that leave it the most offerings:
// all of them if they leave as many as any fewer would, else as few as it must, in CapacityTypeClassPrecedence order
// on a tie. So a launch that allows spot and on-demand, where only spot is within bound, launches spot. It keeps
// minValues.
func narrowedTo(nc *pscheduling.NodeClaim, bound Price) string {
	offerings := launchableOfferings(nc.InstanceTypeOptions, nc.Requirements)
	classes := lo.Filter(cloudprovider.CapacityTypeClassPrecedence, func(class cloudprovider.CapacityTypeClass, _ int) bool {
		return offerings.HasCompatible(cloudprovider.CapacityTypeClassRequirements(class))
	})
	capped := priceRule{kind: capAt}
	var best cloudprovider.InstanceTypes
	var bestReq *scheduling.Requirement
	most := 0
	for _, kept := range largestFirst(classes) {
		reqs, req := nc.Requirements, (*scheduling.Requirement)(nil)
		if len(kept) < len(classes) {
			allowed := nc.Requirements.Get(v1.CapacityTypeLabelKey)
			req = scheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn,
				lo.Filter(lo.FlatMap(kept, func(c cloudprovider.CapacityTypeClass, _ int) []string { return cloudprovider.CapacityTypesOf(c) }), func(ct string, _ int) bool { return allowed.Has(ct) })...)
			reqs = scheduling.NewRequirements(nc.Requirements.Values()...)
			reqs.Add(req)
		}
		its := lo.Filter(nc.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) bool { return capped.typeFits(it, reqs, bound) })
		if _, _, err := its.SatisfiesMinValues(reqs); err != nil {
			continue
		}
		if n := len(launchableOfferings(its, reqs)); n > most {
			best, bestReq, most = its, req, n
		}
	}
	if most == 0 {
		return fmt.Sprintf("Can't launch a replacement for at most $%.4g/h", bound.Dollars())
	}
	nc.InstanceTypeOptions = best
	if bestReq != nil {
		nc.Requirements.Add(bestReq)
	}
	return ""
}

// largestFirst are the non-empty subsets of classes, the larger first, and of the same size in classes' order.
func largestFirst(classes []cloudprovider.CapacityTypeClass) [][]cloudprovider.CapacityTypeClass {
	var subsets [][]int
	for mask := 1; mask < 1<<len(classes); mask++ {
		subsets = append(subsets, lo.Filter(lo.Range(len(classes)), func(i int, _ int) bool { return mask&(1<<i) != 0 }))
	}
	slices.SortStableFunc(subsets, func(a, b []int) int {
		if d := len(b) - len(a); d != 0 {
			return d
		}
		return slices.Compare(a, b)
	})
	return lo.Map(subsets, func(subset []int, _ int) []cloudprovider.CapacityTypeClass {
		return lo.Map(subset, func(i int, _ int) cloudprovider.CapacityTypeClass { return classes[i] })
	})
}

// MinInstanceTypesForSpotToSpotConsolidation is the minimum number of instance types cheaper than a spot node that a
// cheaper launch needs to replace that one node with a spot node.
const MinInstanceTypesForSpotToSpotConsolidation = 15

// cheaperLaunch narrows ncs, in place, to what replaces sources for less, and returns the bound its instance types
// were held to (CheaperBound) and why nothing may ("" if something may). There must be one launch. Its instance types
// are those that may replace the sources (CheaperOptions), whose price (CheaperPrice) is below CheaperBound, keeping
// minValues; a launch that may be spot or on-demand is pinned to spot if it may launch spot (pinToSpot). A single spot
// source is replaced by spot only if at least 15 types are cheaper, and only by the 15 cheapest (or as many as
// minValues needs): the launch then picks one of them, and the next pass doesn't replace it again with a cheaper one
// of a longer list. Sources that are all spot are replaced spot to spot without that minimum.
func cheaperLaunch(spotToSpot bool, sources []sourcePrice, ncs []*pscheduling.NodeClaim) (Price, string) {
	if len(ncs) != 1 {
		return 0, fmt.Sprintf("Can't remove without creating %d candidates", len(ncs))
	}
	nc := ncs[0]
	spot, why := cheaperOptions(spotToSpot, nc, lo.EveryBy(sources, func(s sourcePrice) bool { return s.spot }))
	if why != "" {
		return 0, why
	}
	bound := cheaperBound(typeNames(nc.InstanceTypeOptions), sources)
	nc.InstanceTypeOptions = lo.Filter(nc.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) bool {
		return CheaperPrice(it, nc.Requirements) < bound
	})
	if _, _, err := nc.InstanceTypeOptions.SatisfiesMinValues(nc.Requirements); err != nil {
		return bound, fmt.Sprintf("Filtering by price: %v", err)
	}
	if len(nc.InstanceTypeOptions) == 0 {
		return bound, "Can't replace with a cheaper node"
	}
	if !spot {
		pinToSpot(nc)
		return bound, ""
	}
	if len(sources) > 1 {
		return bound, ""
	}
	if len(nc.InstanceTypeOptions) < MinInstanceTypesForSpotToSpotConsolidation {
		return bound, fmt.Sprintf("SpotToSpotConsolidation requires %d cheaper instance type options than the current candidate to consolidate, got %d",
			MinInstanceTypesForSpotToSpotConsolidation, len(nc.InstanceTypeOptions))
	}
	keep := MinInstanceTypesForSpotToSpotConsolidation
	if nc.Requirements.HasMinValues() {
		minTypes, _, _ := nc.InstanceTypeOptions.SatisfiesMinValues(nc.Requirements)
		keep = max(keep, minTypes)
	}
	nc.InstanceTypeOptions = lo.Slice(nc.InstanceTypeOptions, 0, keep)
	return bound, ""
}

// CheaperOptions narrows nc, in place, to the instance types that may replace sources by a cheaper launch, cheapest
// first, before any price: sources that are all spot (allSpot), where nc may launch spot, only by spot, and only with
// the SpotToSpotConsolidation gate. It reports whether the replacement is spot to spot, and why nothing may replace
// the sources ("" if something may). The cheaper rule narrows by it; pair consolidation's estimate calls it too.
func CheaperOptions(ctx context.Context, nc *pscheduling.NodeClaim, allSpot bool) (bool, string) {
	return cheaperOptions(options.FromContext(ctx).FeatureGates.SpotToSpotConsolidation, nc, allSpot)
}

func cheaperOptions(spotToSpot bool, nc *pscheduling.NodeClaim, allSpot bool) (bool, string) {
	nc.InstanceTypeOptions = nc.InstanceTypeOptions.OrderByPrice(nc.Requirements)
	if !allSpot || !nc.Requirements.Get(v1.CapacityTypeLabelKey).Has(v1.CapacityTypeSpot) {
		return false, ""
	}
	if !spotToSpot {
		return true, "SpotToSpotConsolidation is disabled, can't replace a spot node with a spot node"
	}
	nc.Requirements.Add(scheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeSpot))
	nc.InstanceTypeOptions = nc.InstanceTypeOptions.Compatible(nc.Requirements)
	return true, ""
}

// CheaperPrice is the price the cheaper rule compares for a launch of it with reqs: the dearest launchable offering of
// the capacity type class it would launch (WorstLaunchPrice; after pinToSpot, a launch that may be spot or on-demand
// launches spot), or MaxPrice if it has none.
func CheaperPrice(it *cloudprovider.InstanceType, reqs scheduling.Requirements) Price {
	return PriceOf(it.Offerings.Launchable().WorstLaunchPrice(reqs))
}

// CheaperBound is what a cheaper replacement of sources must cost less than: the sources together, and any source
// whose own instance type is among own (the types the replacement may launch), since a replacement never launches a
// source's own type for what that source costs.
func CheaperBound(own sets.Set[string], sources []*Candidate) Price {
	return cheaperBound(own, sourcePricesOf(sources))
}

func cheaperBound(own sets.Set[string], sources []sourcePrice) Price {
	out := lo.Reduce(sources, func(sum Price, s sourcePrice, _ int) Price { return sum.plus(s.price) }, 0)
	for _, s := range sources {
		if s.instanceType != "" && own.Has(s.instanceType) && s.price > 0 {
			out = min(out, s.price)
		}
	}
	return out
}

// AllSpot reports whether every source is a spot node: what the spot-to-spot rules apply to.
func AllSpot(sources []*Candidate) bool {
	return lo.EveryBy(sources, func(c *Candidate) bool { return c.CapacityType() == v1.CapacityTypeSpot })
}

// pinToSpot requires spot for a launch that allows spot and on-demand and has a launchable spot offering, so a spot
// shortage fails the launch instead of falling back to dearer on-demand: the price the cheaper rule compared
// (CheaperPrice) is the spot price of such a launch. It changes nc.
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

// typeNames are the names of its.
func typeNames(its []*cloudprovider.InstanceType) sets.Set[string] {
	return sets.New(lo.Map(its, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })...)
}

// PriceRefusal is why the move's launches can't meet its price rule, or "" if they can or it has none. Plan.Add
// refuses a move with one; a method that wants to say why in its own words, or to skip the move before Add, reads it.
func (m *Move) PriceRefusal() string {
	if err := m.overCap(); err != nil {
		return err.Error()
	}
	return ""
}

// CheckLaunchPrice names the launch-price rule's check.
const CheckLaunchPrice = "launch-price"

// launchPriceRule: the move's launches meet its price rule, at planning (Plan.Add, which publishes why on each source
// if they can't) and before step 1. Before step 1 a cap is checked again on the launches as planned, and with
// Facts.RecheckPrices any rule is judged again at the prices then (launchesWithinNow). Only a move with a price rule
// is held to it, and a cheaper launch only with RecheckPrices.
var launchPriceRule = moveRule{
	name: CheckLaunchPrice,
	applies: func(m *Move) bool {
		return m.price != nil && (m.price.rule.kind != cheaper || m.Facts.RecheckPrices)
	},
	check: func(ctx context.Context, r *Reader, m *Move) error {
		if m.Facts.RecheckPrices {
			return m.launchesWithinNow(ctx, r)
		}
		return m.overCap()
	},
	judge: func(ctx context.Context, p *Plan, m *Move, publish bool) bool {
		err := m.overCap()
		if err == nil {
			return true
		}
		log.FromContext(ctx).V(1).Info("not proposing a move, its launches can't meet its price rule", "move", m.String(), "reason", err)
		if publish {
			for _, c := range m.Sources() {
				p.Blocked(c, err.Error())
			}
		}
		return false
	},
}

// overCap is why the move's launches can't meet its price rule as planned (a Failure), or nil if they can or it has
// none: a cap is checked on what the launches can cost now (MaxLaunchPrice), against the cap planning narrowed to.
func (m *Move) overCap() error {
	switch {
	case m.price == nil:
		return nil
	case m.price.refills:
		return Fail("Can't cap the price of a move that removes its nodes before their replacements launch")
	case m.price.unfit != "":
		return Fail("%s", m.price.unfit)
	case m.price.rule.kind == cheaper:
		return nil
	}
	if most := m.launchesMost(m.Launches()); most > m.price.bound {
		return Fail("Replacements can cost $%.4g/h, more than $%.4g/h", most.Dollars(), m.price.bound.Dollars())
	}
	return nil
}

// launchesMost is the most launches can cost together.
func (m *Move) launchesMost(launches []*Launch) Price {
	return lo.Reduce(launches, func(sum Price, l *Launch, _ int) Price { return sum.plus(PriceOf(MaxLaunchPrice(l.NodeClaim))) }, 0)
}

// launchesWithinNow judges the move's price rule again at the prices now (Facts.RecheckPrices), before step 1: it
// reads the sources' prices and their launches' NodePools' instance types afresh, narrows each launch, from every
// instance type the simulation planned it with, by the rule (priceRule.narrow, as planning did), and keeps of the
// launch's own types those still within it, with minValues. It fails if the rule doesn't hold or a launch keeps none,
// and else narrows the launches in place. It never adds an instance type or capacity type a launch was planned
// without. Only the goroutine executing the move reads its launches before step 1 creates them.
func (m *Move) launchesWithinNow(ctx context.Context, r *Reader) error {
	launches := m.Launches()
	mp := m.price
	if mp.refills || mp.unfit != "" || len(launches) == 0 {
		return m.overCap()
	}
	its := map[string][]*cloudprovider.InstanceType{}
	typesOf := func(pool string) ([]*cloudprovider.InstanceType, error) {
		if list, ok := its[pool]; ok {
			return list, nil
		}
		np, err := r.NodePool(ctx, pool)
		if err != nil || np == nil {
			return nil, err
		}
		list, err := r.CloudProvider.GetInstanceTypes(ctx, np)
		its[pool] = list
		return list, err
	}
	sources := make([]sourcePrice, 0, len(m.Sources()))
	for _, c := range m.Sources() {
		list, err := typesOf(c.NodePool.Name)
		if err != nil {
			return err
		}
		s := sourcePrice{spot: c.CapacityType() == v1.CapacityTypeSpot}
		if it, ok := lo.Find(list, func(it *cloudprovider.InstanceType) bool {
			return c.InstanceType() != nil && it.Name == c.InstanceType().Name
		}); ok {
			price, _ := cloudprovider.PriceNodeClaim(ctx, c.NodeClaim, it)
			s.instanceType, s.price = it.Name, PriceOf(price)
		}
		sources = append(sources, s)
	}
	now := make([]*pscheduling.NodeClaim, len(launches))
	for i, sim := range mp.simulated {
		list, err := typesOf(sim.pool)
		if err != nil {
			return err
		}
		now[i] = &pscheduling.NodeClaim{NodeClaimTemplate: pscheduling.NodeClaimTemplate{NodePoolName: sim.pool,
			Requirements:        scheduling.NewRequirements(sim.reqs.Values()...),
			InstanceTypeOptions: lo.Filter(list, func(it *cloudprovider.InstanceType, _ int) bool { return sim.types.Has(it.Name) })}}
	}
	bounds, why := mp.rule.narrow(options.FromContext(ctx).FeatureGates.SpotToSpotConsolidation, sources, now)
	if why != "" {
		return Fail("At current prices: %s", why)
	}
	kept := make([]*pscheduling.NodeClaim, len(launches))
	for i, l := range launches {
		planned := typeNames(l.InstanceTypeOptions)
		reqs := scheduling.NewRequirements(l.Requirements.Values()...)
		reqs.Add(now[i].Requirements.Values()...)
		keep := lo.Filter(now[i].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) bool {
			return planned.Has(it.Name) && mp.rule.typeFits(it, reqs, bounds[i])
		})
		if _, _, err := cloudprovider.InstanceTypes(keep).SatisfiesMinValues(reqs); err != nil || len(keep) == 0 {
			return Fail("At current prices, none of the instance types the replacement was planned with is within its price rule")
		}
		kept[i] = &pscheduling.NodeClaim{NodeClaimTemplate: pscheduling.NodeClaimTemplate{Requirements: reqs, InstanceTypeOptions: keep}}
	}
	if mp.rule.kind != cheaper {
		bound := mp.rule.bound(sources)
		if most := lo.Reduce(kept, func(sum Price, nc *pscheduling.NodeClaim, _ int) Price { return sum.plus(PriceOf(MaxLaunchPrice(nc))) }, 0); most > bound {
			return Fail("At current prices, replacements can cost $%.4g/h, more than $%.4g/h", most.Dollars(), bound.Dollars())
		}
	}
	for i, l := range launches {
		l.InstanceTypeOptions, l.Requirements = kept[i].InstanceTypeOptions, kept[i].Requirements
	}
	return nil
}
