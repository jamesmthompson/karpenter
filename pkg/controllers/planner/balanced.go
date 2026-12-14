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
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/state/cost"
)

// This file is the Balanced rule, the one place it is written: a move that unbinds pods under the Underutilized
// budget is approved in each of its sources' NodePools with the Balanced policy only if its share of the savings,
// against the NodePool's total cost, is at least 1/k of its share of the disruption, against the NodePool's total
// disruption cost. Planning (Allows, Add) and the balanced check both call balancedVerdict (balancedRule).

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

// CheckBalanced names the Balanced rule's check.
const CheckBalanced = "balanced"

// balancedRule: a move that unbinds pods under the Underutilized budget (isBalanced) is held to the Balanced rule:
//   - Plan.Allows, on deleting sources: a delete saves the most, so a source that fails it here fails it in any move.
//     As upstream's pre-filter (CanPassThreshold), a NodePool with no total cost (prices unknown) lets it through: its
//     moves are simulated and then rejected by the score, which counts them, so the rejection is seen (H13);
//   - Plan.Add: the score, against the NodePools' totals read once for the plan, which also sets the move's Score
//     and publishes the scores (logScores, publishApproved, recordScores), approved or not; a move Add takes
//     publishes ConsolidationCandidate on each source. Plan.Takes publishes nothing, but keeps the scores of the last
//     move it rejects for Plan.PublishRejected;
//   - the balanced check, before step 1: the move's savings, from current prices, still pass against the NodePools'
//     current totals, with its sources' current disruption cost (balancedNow).
var balancedRule = moveRule{
	name:    CheckBalanced,
	applies: isBalanced,
	late:    true,
	check: func(ctx context.Context, r *Reader, m *Move) error {
		approved, lowest, err := balancedNow(ctx, r, m)
		if err != nil {
			return err
		}
		if !approved {
			return Fail("the move scores %.3f, below the Balanced threshold", lowest)
		}
		return nil
	},
	allows: func(ctx context.Context, p *Plan, m *Move) bool {
		totals := p.balancedTotals(ctx)
		_, scores, _ := balancedVerdict(SumPrice(m.Sources()), m.Sources(), totals)
		return lo.EveryBy(lo.Keys(scores), func(pool string) bool { return scores[pool].approved() || totals[pool].Cost <= 0 })
	},
	judge: func(ctx context.Context, p *Plan, m *Move, publish bool) bool {
		totals := p.balancedTotals(ctx)
		approved, scores, lowest := balancedVerdict(m.Savings(), m.Sources(), totals)
		m.Score = lowest
		publishScores := func() {
			logScores(ctx, m, scores, totals)
			p.publishApproved(m, scores)
			recordScores(m, scores, approved)
		}
		switch {
		case publish:
			p.publish(m, publishScores)
		case !approved:
			// Takes publishes nothing; it keeps the last rejection for PublishRejected.
			p.rejected = &heldPublication{move: m, publish: publishScores}
		}
		return approved
	},
	took: func(p *Plan, m *Move) {
		p.publish(m, func() {
			for _, c := range m.Sources() {
				p.pass.recorder.Publish(disruptionevents.ConsolidationCandidate(c.Node, c.NodeClaim, m.stringForNode(c), m.Savings())...)
			}
		})
	},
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

// balancedTotals are the Balanced NodePools' totals, read once for the plan. If they can't be read, no NodePool has
// any, and the Balanced rule approves nothing in a Balanced NodePool.
func (p *Plan) balancedTotals(ctx context.Context) map[string]nodePoolTotals {
	if p.totals == nil {
		totals, err := p.pass.reader.totals(ctx)
		if err != nil {
			log.FromContext(ctx).Error(err, "failed reading NodePool totals")
		}
		p.totals = lo.Ternary(totals == nil, map[string]nodePoolTotals{}, totals)
	}
	return p.totals
}

// publishApproved publishes the Balanced approvals of a move: for one source, its NodePool's; for several, each
// approving NodePool's.
func (p *Plan) publishApproved(m *Move, scores map[string]balancedScore) {
	sources := m.Sources()
	for pool, s := range scores {
		if !s.approved() {
			continue
		}
		if len(sources) == 1 {
			p.pass.recorder.Publish(disruptionevents.ConsolidationApproved(sources[0].Node, sources[0].NodeClaim, s.value(), s.threshold(), s.K,
				s.SavingsFraction*100, s.DisruptionFraction*100)...)
			continue
		}
		if c, ok := lo.Find(sources, func(c *Candidate) bool { return c.NodePool.Name == pool }); ok {
			p.pass.recorder.Publish(disruptionevents.ConsolidationApprovedMultiNode(c.NodePool, s.value(), s.threshold(), s.K,
				s.SavingsFraction*100, s.DisruptionFraction*100))
		}
	}
}

// recordScores counts a move the Balanced rule judged in ConsolidationMovesTotal, in each of its sources' NodePools,
// with the move's decision (approved), and observes its score in each NodePool it was scored in, with that NodePool's
// decision, as upstream (ApproveCommand, EmitMultiNodeEvents).
func recordScores(m *Move, scores map[string]balancedScore, approved bool) {
	for pool, cs := range lo.GroupBy(m.Sources(), func(c *Candidate) string { return c.NodePool.Name }) {
		policy := string(cs[0].NodePool.Spec.Disruption.ConsolidationPolicy)
		labels := func(d Decision) map[string]string {
			return map[string]string{disruptionmetrics.DecisionLabel: string(d), metrics.NodePoolLabel: pool, disruptionmetrics.PolicyLabel: policy}
		}
		disruptionmetrics.ConsolidationMovesTotal.Inc(labels(lo.Ternary(approved, ApprovedDecision, RejectedDecision)))
		if s, scored := scores[pool]; scored {
			disruptionmetrics.ConsolidationScoreHistogram.Observe(s.value(), labels(lo.Ternary(s.approved(), ApprovedDecision, RejectedDecision)))
		}
	}
}

// totals returns the Balanced score's denominators for each NodePool in pools (every NodePool if none is given) with
// the Balanced policy: its total cost and disruption cost, over all its nodes, each node's graceful candidate where it
// has one. This is the one way planning and the balanced check read them. It publishes nothing.
func (r *Reader) totals(ctx context.Context, pools ...string) (map[string]nodePoolTotals, error) {
	in, err := r.listing(ctx)
	if err != nil {
		return nil, err
	}
	return r.totalsIn(ctx, in, pools...), nil
}

// totalsIn is Totals against a listing already read.
func (r *Reader) totalsIn(ctx context.Context, in *listing, pools ...string) map[string]nodePoolTotals {
	listed := sets.New(pools...)
	balanced := func(pool string) bool {
		np, ok := in.pools[pool]
		return (len(pools) == 0 || listed.Has(pool)) && ok && np.Spec.Disruption.ConsolidationPolicy.IsBalanced()
	}
	nodes := lo.Filter(r.nodes(), func(n *state.StateNode, _ int) bool { return balanced(n.Labels()[v1.NodePoolLabelKey]) })
	quiet := *r
	quiet.recorder = discardEvents{}
	candidates := lo.FilterMap(nodes, func(sn *state.StateNode, _ int) (*Candidate, bool) {
		c, _ := quiet.candidate(ctx, sn, Graceful, in)
		return c, c != nil
	})
	return poolTotals(candidates, nodes, r.ClusterCost)
}
