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
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// A planned launch has two prices. MaxLaunchPrice is the most it can cost: the cloud provider may launch any
// launchable offering its requirements allow, of any capacity type, so a cap on what a move launches is checked with
// it. CheapestLaunchPrice is the least it can cost: what the move is expected to save, used only by savings, ranking
// and the Balanced score.
//
// A method caps what a move launches with CapLaunches, and nothing else: the framework narrows the launches to the
// cap and checks them against it, by the same price, so what a launch may use is what its cap was checked on.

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
	return func(o *moveOptions) { o.launchCap = &max }
}

// launchCap is the cap a move's launches were narrowed to (CapLaunches), and why they couldn't be ("" if they were).
type launchCap struct {
	max     float64
	unfit   string
	refills bool
}

// capLaunches narrows ncs, in place, to cost together at most max per hour, and returns why it couldn't ("" if it
// could). Each gets its cheapest launch price plus an equal share of what max leaves over all their cheapest prices;
// one NodeClaim gets max.
func capLaunches(max float64, ncs []*pscheduling.NodeClaim) string {
	cheapest := lo.Map(ncs, func(nc *pscheduling.NodeClaim, _ int) float64 { return CheapestLaunchPrice(nc) })
	share := (max - lo.Sum(cheapest)) / float64(len(ncs))
	for i, nc := range ncs {
		if why := narrowedTo(nc, lo.Ternary(len(ncs) == 1, max, cheapest[i]+share)); why != "" {
			return why
		}
	}
	return ""
}

// narrowedTo narrows nc, in place, to launch only offerings that cost at most bound per hour, by MaxLaunchPrice's
// price, and returns why it couldn't ("" if it could). A NodeClaim allows instance types and capacity types, not
// offerings, so it keeps the instance types whose every launchable offering of the capacity types it keeps is within
// bound. Of the capacity type classes nc has launchable offerings of, it keeps those that leave it the most offerings:
// all of them if they leave as many as any fewer would, else as few as it must, in CapacityTypeClassPrecedence order
// on a tie. It keeps minValues.
func narrowedTo(nc *pscheduling.NodeClaim, bound float64) string {
	offerings := launchableOfferings(nc.InstanceTypeOptions, nc.Requirements)
	classes := lo.Filter(cloudprovider.CapacityTypeClassPrecedence, func(class cloudprovider.CapacityTypeClass, _ int) bool {
		return offerings.HasCompatible(cloudprovider.CapacityTypeClassRequirements(class))
	})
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
		its := lo.Filter(nc.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) bool {
			return mostPrice([]*cloudprovider.InstanceType{it}, reqs) <= bound
		})
		if _, _, err := its.SatisfiesMinValues(reqs); err != nil {
			continue
		}
		if n := len(launchableOfferings(its, reqs)); n > most {
			best, bestReq, most = its, req, n
		}
	}
	if most == 0 {
		return fmt.Sprintf("Can't launch a replacement for at most $%.4g/h", bound)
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

// CheckLaunchPrice names the launch-price rule's check.
const CheckLaunchPrice = "launch-price"

// launchPriceRule: the move's launches cost at most its cap (CapLaunches), at planning (Plan.Add, which publishes why
// on each source if they can't) and before step 1. Only a capped move is held to it.
var launchPriceRule = moveRule{
	name:    CheckLaunchPrice,
	applies: func(m *Move) bool { return m.launchCap != nil },
	check:   func(_ context.Context, _ *Reader, m *Move) error { return m.overCap() },
	judge: func(ctx context.Context, p *Plan, m *Move, publish bool) bool {
		err := m.overCap()
		if err == nil {
			return true
		}
		log.FromContext(ctx).V(1).Info("not proposing a move, its launches can cost more than its cap", "move", m.String(), "reason", err)
		if publish {
			for _, c := range m.Sources() {
				p.Blocked(c, err.Error())
			}
		}
		return false
	},
}

// overCap is why the move's launches can cost more than its cap (a Failure), or nil if they can't or it has none.
func (m *Move) overCap() error {
	switch {
	case m.launchCap == nil:
		return nil
	case m.launchCap.refills:
		return Fail("Can't cap the price of a move that removes its nodes before their replacements launch")
	case m.launchCap.unfit != "":
		return Fail("%s", m.launchCap.unfit)
	}
	if most := lo.SumBy(m.Launches(), func(l *Launch) float64 { return MaxLaunchPrice(l.NodeClaim) }); most > m.launchCap.max {
		return Fail("Replacements can cost $%.4g/h, more than $%.4g/h", most, m.launchCap.max)
	}
	return nil
}
