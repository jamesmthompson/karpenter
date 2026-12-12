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
	"math"

	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/state/cost"
)

// This file is the Balanced rule, the one place it is written: a move that unbinds pods under the Underutilized
// budget is approved in each of its sources' NodePools with the Balanced policy only if its share of the savings,
// against the NodePool's total cost, is at least 1/k of its share of the disruption, against the NodePool's total
// disruption cost. Planning (Allows, Add) and the balanced check both call balancedVerdict.

// nodePoolTotals are a NodePool's Balanced denominators: its total cost and total disruption cost.
type nodePoolTotals struct {
	Cost           float64
	DisruptionCost float64
}

// poolTotals are the totals of each NodePool with nodes. Cost is ClusterCost's when it has one, else the candidates'
// prices summed. DisruptionCost sums every node of the NodePool, candidate or not: a candidate's
// RescheduleDisruptionCost, read from its pods, and another node's DisruptionCost, which cluster state keeps.
func poolTotals(candidates []*Candidate, nodes []*state.StateNode, clusterCost *cost.ClusterCost) map[string]nodePoolTotals {
	byName := lo.KeyBy(candidates, func(c *Candidate) string { return c.Name() })
	pools := map[string]*v1.NodePool{}
	prices := map[string]float64{}
	for _, c := range candidates {
		pools[c.NodePool.Name] = c.NodePool
		prices[c.NodePool.Name] += c.Price
	}
	disruption := map[string]float64{}
	for _, n := range nodes {
		pool, ok := n.Labels()[v1.NodePoolLabelKey]
		if !ok {
			continue
		}
		if c, ok := byName[n.Name()]; ok {
			disruption[pool] += c.RescheduleDisruptionCost
		} else {
			disruption[pool] += n.DisruptionCost()
		}
	}
	out := make(map[string]nodePoolTotals, len(pools))
	for name, np := range pools {
		total := prices[name]
		if clusterCost != nil {
			if cc := clusterCost.GetNodepoolCost(np); cc > 0 {
				total = cc
			}
		}
		out[name] = nodePoolTotals{Cost: total, DisruptionCost: disruption[name]}
	}
	return out
}

// balancedScore is a move's Balanced score in one NodePool.
type balancedScore struct {
	SavingsFraction    float64
	DisruptionFraction float64
	K                  int32
}

// value is savings over disruption: 0 for no savings, +Inf for no disruption.
func (s balancedScore) value() float64 {
	if s.SavingsFraction <= 0 {
		return 0
	}
	if s.DisruptionFraction == 0 {
		return math.Inf(1)
	}
	return s.SavingsFraction / s.DisruptionFraction
}

func (s balancedScore) threshold() float64 { return 1.0 / float64(s.K) }
func (s balancedScore) approved() bool     { return s.value() >= s.threshold() }

// score scores savings and disruption against a NodePool's totals; with no totals there is nothing to normalize
// against, and the score is 0.
func score(savings, disruption float64, t nodePoolTotals) balancedScore {
	if t.Cost <= 0 || t.DisruptionCost <= 0 {
		return balancedScore{K: v1.BalancedK}
	}
	return balancedScore{SavingsFraction: savings / t.Cost, DisruptionFraction: disruption / t.DisruptionCost, K: v1.BalancedK}
}

type poolShare struct {
	nodePool          *v1.NodePool
	price, disruption float64
}

func poolShares(sources []*Candidate) map[string]poolShare {
	out := map[string]poolShare{}
	for _, c := range sources {
		s := out[c.NodePool.Name]
		s.nodePool = c.NodePool
		s.price += c.Price
		s.disruption += c.RescheduleDisruptionCost
		out[c.NodePool.Name] = s
	}
	return out
}

// balancedVerdict scores a move that saves savings by disrupting sources in each of their NodePools with the Balanced
// policy, each NodePool's savings in proportion to its share of the sources' price, and approves it if every one
// approves; a move judged in no NodePool is approved. It also returns the scores and the lowest (0 if none).
func balancedVerdict(savings float64, sources []*Candidate, totals map[string]nodePoolTotals) (bool, map[string]balancedScore, float64) {
	pools := poolShares(sources)
	totalPrice := lo.SumBy(lo.Values(pools), func(s poolShare) float64 { return s.price })
	scores := map[string]balancedScore{}
	for pool, s := range pools {
		if !s.nodePool.Spec.Disruption.ConsolidationPolicy.IsBalanced() {
			continue
		}
		poolSavings := savings
		if totalPrice > 0 && len(pools) > 1 {
			poolSavings = savings * s.price / totalPrice
		}
		scores[pool] = score(poolSavings, s.disruption, totals[pool])
	}
	lowest := 0.0
	if len(scores) > 0 {
		lowest = lo.Min(lo.Map(lo.Values(scores), func(s balancedScore, _ int) float64 { return s.value() }))
	}
	return lo.EveryBy(lo.Values(scores), func(s balancedScore) bool { return s.approved() }), scores, lowest
}

// isBalanced reports whether a move is judged by the Balanced rule: it unbinds pods under the Underutilized budget.
func isBalanced(m *Move) bool {
	return m.Facts.Budget() == v1.DisruptionReasonUnderutilized && lo.ContainsBy(m.Actions, func(a Action) bool { return a.Kind == UnbindPod })
}

// balancedNow is balancedVerdict for the balanced check: the sources as they are now, savings from the launches'
// instance types as their NodePools offer them now, and the NodePools' totals now, all from one listing.
func balancedNow(ctx context.Context, r *Reader, m *Move) (bool, float64, error) {
	in, err := r.listing(ctx)
	if err != nil {
		return false, 0, err
	}
	sources, err := r.sourcesIn(ctx, m.Sources(), m.Facts.Class, in)
	if err != nil {
		return false, 0, err
	}
	totals := r.totalsIn(ctx, in, lo.Keys(poolShares(sources))...)
	savings := SumPrice(sources) - lo.SumBy(m.Launches(), func(l *Launch) float64 {
		offered := in.instanceTypes[l.NodePoolName]
		return cheapestPrice(lo.FilterMap(l.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) (*cloudprovider.InstanceType, bool) {
			cur, ok := offered[it.Name]
			return cur, ok
		}), l.Requirements)
	})
	approved, _, lowest := balancedVerdict(savings, sources, totals)
	return approved, lowest, nil
}

// logScores logs a move's Balanced score in each NodePool it was judged in.
func logScores(ctx context.Context, m *Move, scores map[string]balancedScore, totals map[string]nodePoolTotals) {
	shares := poolShares(m.Sources())
	for pool, s := range scores {
		log.FromContext(ctx).V(1).Info("consolidation score",
			"nodepool", pool,
			"score", s.value(),
			"savings_fraction", s.SavingsFraction,
			"disruption_fraction", s.DisruptionFraction,
			"disruption_cost", shares[pool].disruption,
			"nodepool_total_cost", totals[pool].Cost,
			"nodepool_total_disruption_cost", totals[pool].DisruptionCost,
			"threshold", s.threshold(),
			"k", s.K,
			"approved", s.approved(),
			"decision", m.Decision(),
			"candidates", lo.FilterMap(m.Sources(), func(c *Candidate, _ int) (string, bool) { return c.Name(), c.NodePool.Name == pool }),
		)
	}
}
