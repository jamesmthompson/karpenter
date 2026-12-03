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

	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/state/cost"
)

// NodePoolTotals holds precomputed cost and disruption sums for a NodePool.
type NodePoolTotals struct {
	TotalCost           float64
	TotalDisruptionCost float64
}

// poolTotals builds NodePoolTotals for each pool represented in
// allCandidates. TotalCost is read from ClusterCost (precomputed cluster state)
// when available, falling back to summing candidate prices. TotalDisruptionCost
// is computed from ALL nodes in the pool (not just candidates), per the RFC:
// "Non-candidate nodes still contribute to the denominators."
//
// For candidate nodes, we use the accurate RescheduleDisruptionCost already
// computed from pod objects. For non-candidate nodes, we use the exact
// disruption cost maintained incrementally on StateNode.
//
// The totals describe each pool as it runs now: the in-flight NodeClaims a joint move may cancel (Reader.InFlight)
// run nothing yet, so they add neither cost nor disruption cost. A move that cancels one still counts its price in its
// savings, the cost its provisioning move would otherwise add to the pool.
func poolTotals(_ context.Context, allCandidates []*Candidate, allNodes []*state.StateNode, inFlight []*Candidate, clusterCost *cost.ClusterCost) map[string]NodePoolTotals {
	inFlightByName := lo.KeyBy(inFlight, func(c *Candidate) string { return c.NodeClaim.Name })
	allNodes = lo.Reject(allNodes, func(n *state.StateNode, _ int) bool {
		_, ok := inFlightByName[lo.FromPtr(n.NodeClaim).Name]
		return n.NodeClaim != nil && ok
	})
	// Build candidate lookup by node name for O(1) access.
	candidateByName := make(map[string]*Candidate, len(allCandidates))
	for _, c := range allCandidates {
		candidateByName[c.Name()] = c
	}

	// First pass over candidates: collect NodePool references and fallback cost.
	type poolAccum struct {
		nodePool          *v1.NodePool
		totalCostFallback float64
	}
	accum := map[string]*poolAccum{}
	for _, c := range allCandidates {
		name := c.NodePool.Name
		a, ok := accum[name]
		if !ok {
			a = &poolAccum{nodePool: c.NodePool}
			accum[name] = a
		}
		a.totalCostFallback += c.Price
	}

	// Second pass over ALL nodes: sum disruption cost per pool.
	// Per the RFC, nodepool_total_disruption_cost = sum(node.disruption_cost for node in nodepool.nodes)
	// where node.disruption_cost = 1.0 + sum(max(0, EvictionCost(pod)) for pod in node.pods).
	disruptionByPool := map[string]float64{}
	for _, n := range allNodes {
		poolName, ok := n.Labels()[v1.NodePoolLabelKey]
		if !ok {
			continue
		}
		// Use candidate's precomputed cost when available (accurate, from pod objects).
		// For non-candidate nodes, use the incrementally-maintained exact disruption cost.
		if c, found := candidateByName[n.Name()]; found {
			disruptionByPool[poolName] += c.RescheduleDisruptionCost
		} else {
			disruptionByPool[poolName] += n.DisruptionCost()
		}
	}

	totalsMap := make(map[string]NodePoolTotals, len(accum))
	for name, a := range accum {
		totalCost := a.totalCostFallback
		if clusterCost != nil {
			// ClusterCost tracks every launched NodeClaim, in-flight ones included.
			if cc := clusterCost.GetNodepoolCost(a.nodePool) - SumPrice(lo.Filter(inFlight, func(c *Candidate, _ int) bool {
				return c.NodePool.Name == name
			})); cc > 0 {
				totalCost = cc
			}
		}
		totalsMap[name] = NodePoolTotals{
			TotalCost:           totalCost,
			TotalDisruptionCost: disruptionByPool[name],
		}
	}
	return totalsMap
}

// ScoreMove scores a consolidation move. Approved when
// (savings/total_cost) / (disruption/total_disruption) >= 1/k.
// Caller guarantees totals come from poolTotals, so
// TotalDisruptionCost >= PerNodeBaseDisruptionCost for any pool with candidates.
func ScoreMove(savings float64, disruptionCost float64, totals NodePoolTotals, k int32) ScoreResult {
	// Zero totals: nothing to normalize against
	if totals.TotalCost <= 0 || totals.TotalDisruptionCost <= 0 {
		return ScoreResult{K: k}
	}

	savingsFraction := savings / totals.TotalCost
	disruptionFraction := disruptionCost / totals.TotalDisruptionCost
	return ScoreResult{
		SavingsFraction:    savingsFraction,
		DisruptionFraction: disruptionFraction,
		K:                  k,
	}
}

// EvaluateBalancedMove is BalancedVerdict for generation, in the Balanced NodePools, with the move's savings, logging
// each NodePool's score. A move with no sources is not approved.
func EvaluateBalancedMove(ctx context.Context, cmd *Move, nodePoolTotals map[string]NodePoolTotals) (bool, map[string]ScoreResult) {
	if len(cmd.Sources()) == 0 {
		return false, nil
	}
	pools := poolShares(cmd.Sources())
	allApproved, perPool, _ := BalancedVerdict(cmd.Savings(), cmd.Sources(), nodePoolTotals, BalancedOnly)
	for poolName, result := range perPool {
		share := pools[poolName]
		totals := nodePoolTotals[poolName]
		log.FromContext(ctx).V(1).Info("consolidation score",
			"nodepool", poolName,
			"score", result.Score(),
			"savings_fraction", result.SavingsFraction,
			"disruption_fraction", result.DisruptionFraction,
			"disruption_cost", share.disruption,
			"nodepool_total_cost", totals.TotalCost,
			"nodepool_total_disruption_cost", totals.TotalDisruptionCost,
			"threshold", result.Threshold(),
			"k", v1.BalancedK,
			"approved", result.Approved(),
			"decision", cmd.Decision(),
			"candidates", lo.FilterMap(cmd.Sources(), func(c *Candidate, _ int) (string, bool) { return c.Name(), c.NodePool.Name == poolName }),
		)
	}
	return allApproved, perPool
}

// BalancedScope is which NodePools a move's Balanced score is judged in: the Balanced ones (BalancedOnly, the
// consolidation methods), or every NodePool it deletes from (EveryPool, joint moves, as the paper's stage 3 does). A
// generator's approval and its moves' balanced check use the same scope.
type BalancedScope int

const (
	BalancedOnly BalancedScope = iota
	EveryPool
)

// Judges reports whether the scope judges a move in np.
func (s BalancedScope) Judges(np *v1.NodePool) bool {
	return s == EveryPool || np.Spec.Disruption.ConsolidationPolicy.IsBalanced()
}

// BalancedVerdict is the Balanced rule, the one place it is written. It scores a move that saves savings by deleting
// sources in each NodePool scope judges, against totals, and approves it if every one of them approves; a move judged in
// no NodePool is approved. savings and sources are the move's as the caller reads them: planned for a generator, current
// for the check. It also returns the scores and the lowest one (0 if none).
func BalancedVerdict(savings float64, sources []*Candidate, totals map[string]NodePoolTotals, scope BalancedScope) (bool, map[string]ScoreResult, float64) {
	pools := poolShares(sources)
	scores := lo.PickBy(ScorePools(savings, sources, totals), func(pool string, _ ScoreResult) bool {
		return scope.Judges(pools[pool].nodePool)
	})
	return lo.EveryBy(lo.Values(scores), func(r ScoreResult) bool { return r.Approved() }), scores, lowestScore(scores)
}

// lowestScore is the lowest score among a move's NodePools, or 0 if it has none.
func lowestScore(scores map[string]ScoreResult) float64 {
	if len(scores) == 0 {
		return 0
	}
	return lo.Min(lo.Map(lo.Values(scores), func(r ScoreResult, _ int) float64 { return r.Score() }))
}

type poolShare struct {
	nodePool   *v1.NodePool
	nodes      int
	price      float64
	disruption float64
}

func poolShares(set []*Candidate) map[string]poolShare {
	out := map[string]poolShare{}
	for _, c := range set {
		s := out[c.NodePool.Name]
		s.nodePool = c.NodePool
		s.nodes++
		s.price += c.Price
		s.disruption += c.RescheduleDisruptionCost
		out[c.NodePool.Name] = s
	}
	return out
}

// ScorePools scores a move's savings in each of its sources' NodePools, attributing savings to each pool in
// proportion to its share of the source cost, as EvaluateBalancedMove does.
func ScorePools(savings float64, sources []*Candidate, totals map[string]NodePoolTotals) map[string]ScoreResult {
	pools := poolShares(sources)
	totalPrice := lo.SumBy(lo.Values(pools), func(s poolShare) float64 { return s.price })
	out := map[string]ScoreResult{}
	for pool, s := range pools {
		poolSavings := savings
		if totalPrice > 0 && len(pools) > 1 {
			poolSavings = savings * s.price / totalPrice
		}
		out[pool] = ScoreMove(poolSavings, s.disruption, totals[pool], v1.BalancedK)
	}
	return out
}

// approveBalanced scores a single-node or multi-node consolidation move against totals (EvaluateBalancedMove), and
// for a move with one source records the decision: every move is counted in ConsolidationMovesTotal, and in Balanced
// NodePools its score is observed and an approved move gets a ConsolidationApproved event. Rejections emit metrics
// only (not events) because rejection volume under Balanced is high enough to bury approvals.
func approveBalanced(ctx context.Context, recorder events.Recorder, cmd *Move, totals map[string]NodePoolTotals) (bool, map[string]ScoreResult) {
	allApproved, perPool := EvaluateBalancedMove(ctx, cmd, totals)
	cmd.Score = lowestScore(perPool)
	if sources := cmd.Sources(); len(sources) == 1 {
		candidate := sources[0]
		poolName := candidate.NodePool.Name
		policy := string(candidate.NodePool.Spec.Disruption.ConsolidationPolicy)
		result, scored := perPool[poolName]

		moveDecision := string(ApprovedDecision)
		if scored && !result.Approved() {
			moveDecision = string(RejectedDecision)
		}
		ConsolidationMovesTotal.Inc(map[string]string{decisionLabel: moveDecision, metrics.NodePoolLabel: poolName, policyLabel: policy})

		if scored {
			ConsolidationScoreHistogram.Observe(result.Score(), map[string]string{decisionLabel: moveDecision, metrics.NodePoolLabel: poolName, policyLabel: policy})
			if result.Approved() {
				recorder.Publish(disruptionevents.ConsolidationApproved(
					candidate.Node, candidate.NodeClaim,
					result.Score(), result.Threshold(), result.K,
					result.SavingsFraction*100, result.DisruptionFraction*100,
				)...)
			}
		}
	}
	return allApproved, perPool
}

// emitMultiNodeEvents records a multi-node consolidation decision per NodePool: ConsolidationMovesTotal, and in
// Balanced NodePools the score histogram and, if approved, a ConsolidationApprovedMultiNode event.
func emitMultiNodeEvents(recorder events.Recorder, cmd *Move, perPoolResults map[string]ScoreResult, approved bool) {
	byPool := lo.GroupBy(cmd.Sources(), func(c *Candidate) string { return c.NodePool.Name })

	moveDecision := string(ApprovedDecision)
	if !approved {
		moveDecision = string(RejectedDecision)
	}

	for poolName, poolCandidates := range byPool {
		nodePool := poolCandidates[0].NodePool
		policy := string(nodePool.Spec.Disruption.ConsolidationPolicy)
		ConsolidationMovesTotal.Inc(map[string]string{decisionLabel: moveDecision, metrics.NodePoolLabel: poolName, policyLabel: policy})

		result, scored := perPoolResults[poolName]
		if !scored {
			continue
		}
		poolDecision := string(ApprovedDecision)
		if !result.Approved() {
			poolDecision = string(RejectedDecision)
		}
		ConsolidationScoreHistogram.Observe(result.Score(), map[string]string{decisionLabel: poolDecision, metrics.NodePoolLabel: poolName, policyLabel: policy})

		if result.Approved() {
			recorder.Publish(disruptionevents.ConsolidationApprovedMultiNode(
				nodePool,
				result.Score(), result.Threshold(), result.K,
				result.SavingsFraction*100, result.DisruptionFraction*100,
			))
		}
	}
}

// canPassThreshold reports whether a candidate's best case, deleting it, passes BalancedVerdict: a delete saves the
// candidate's whole price, the upper bound on any move's score, so if it fails no replacement passes.
func canPassThreshold(c *Candidate, totals map[string]NodePoolTotals) bool {
	approved, _, _ := BalancedVerdict(c.Price, []*Candidate{c}, totals, BalancedOnly)
	return approved
}

// Balanced: the move's savings, computed from current prices, still pass BalancedVerdict in scope against the
// NodePools' current totals, with its sources' current disruption cost (a source that lost pods disrupts less).
func (ch Checks) Balanced(scope BalancedScope) Check {
	c := ch.check(CheckBalanced, beforeSteps1And2, func(ctx context.Context, s *Reader, m *Move, _ Step) error {
		approved, score, err := balancedScore(ctx, s, m, scope)
		if err != nil {
			return err
		}
		if !approved {
			return fail("the move scores %.3f, below the Balanced threshold", score)
		}
		return nil
	})
	return c
}

// balancedScore is BalancedVerdict for the balanced check: current sources, savings from current prices, and the
// current totals of the move's NodePools. It reports whether the move is approved and its lowest score.
func balancedScore(ctx context.Context, s *Reader, m *Move, scope BalancedScope) (bool, float64, error) {
	totals, err := s.Totals(ctx, scope, lo.Keys(poolShares(m.Sources()))...)
	if err != nil {
		return false, 0, err
	}
	sources, err := s.Sources(ctx, m.Sources(), m.Class())
	if err != nil {
		return false, 0, err
	}
	pools, err := s.nodePools(ctx)
	if err != nil {
		return false, 0, err
	}
	savings := SumPrice(sources) - lo.SumBy(m.Launches(), func(r *Replacement) float64 { return currentLaunchPrice(pools, r) })
	approved, _, lowest := BalancedVerdict(savings, sources, totals, scope)
	return approved, lowest, nil
}
