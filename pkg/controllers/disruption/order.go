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
	"sort"

	"github.com/samber/lo"
)

// Priority is a move's priority as a bit vector. ExecutionOrder compares it before anything else: the higher vector
// wins, so the most significant bit a move sets decides first. Each generator declares the bits its moves set. A move
// that does two things, such as a drift replacement that is also cheaper, may set two bits, and then beats a move
// with only one of them.
//
// The bits below are the whole policy. Changing it means changing these values: giving two bits the same value merges
// them, so that score decides between their moves.
type Priority uint8

// The bits, from least to most significant.
const (
	// PriorityCost is set by the moves made to save cost or to place pending pods at the lowest cost: emptiness,
	// multi-node and single-node consolidation, joint and provisioning moves.
	PriorityCost Priority = 1 << iota
	// PriorityDrift is set by drift moves.
	PriorityDrift
	// PriorityStaticDrift is set by static drift moves.
	PriorityStaticDrift
	// PriorityRepair is set by repair moves.
	PriorityRepair
)

// ExecutionOrder returns moves in execution order (stage 3's output).
//
//  1. By priority vector, higher first.
//  2. Within an equal vector, moves that place pending pods come first, as the paper's stage 4 says.
//  3. Then by savings (highest first), whichever generator made the move.
//  4. Ties break by score (highest first; Execute scores the moves with the cost bit that tie, other moves score 0),
//     then disruption cost (lowest first), then ID.
func ExecutionOrder(moves []*Move) []*Move {
	out := append([]*Move(nil), moves...)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Priority() != b.Priority() {
			return a.Priority() > b.Priority()
		}
		if a.PlacesPendingPods() != b.PlacesPendingPods() {
			return a.PlacesPendingPods()
		}
		// The Balanced threshold decides whether a move is acceptable at all (the balanced check). Among acceptable
		// moves, the one that saves more goes first, so a small move with a high ratio can't block a much larger one
		// it conflicts with (a single-node delete deferring a 100-node merge). Score breaks ties.
		if a.Savings() != b.Savings() {
			return a.Savings() > b.Savings()
		}
		if a.Score != b.Score {
			return a.Score > b.Score
		}
		if a.DisruptionCost() != b.DisruptionCost() {
			return a.DisruptionCost() < b.DisruptionCost()
		}
		return a.ID.String() < b.ID.String()
	})
	return out
}

// score sets the score each move with the cost bit and at least one source is ordered by: the lowest ScorePools score
// across the NodePools it deletes from, whatever their consolidation policy. Only the balanced check compares a score
// with a threshold.
func score(moves []*Move, totals map[string]NodePoolTotals) {
	for _, m := range lo.Filter(moves, func(m *Move, _ int) bool { return scored(m) }) {
		m.Score = lowestScore(ScorePools(m.Savings(), m.Sources(), totals))
	}
}

// tiedOnSavings returns the scored moves that ExecutionOrder could compare by score: those with the same priority
// vector, the same answer to PlacesPendingPods and the same savings as another scored move.
func tiedOnSavings(moves []*Move) []*Move {
	type key struct {
		p       Priority
		pending bool
		savings float64
	}
	keyOf := func(m *Move) key { return key{m.Priority(), m.PlacesPendingPods(), m.Savings()} }
	counts := lo.CountValuesBy(lo.Filter(moves, func(m *Move, _ int) bool { return scored(m) }), keyOf)
	return lo.Filter(moves, func(m *Move, _ int) bool { return scored(m) && counts[keyOf(m)] > 1 })
}

// scored reports whether a move is ordered by its score: it has the cost bit and deletes something.
func scored(m *Move) bool { return m.Priority()&PriorityCost != 0 && len(m.Sources()) > 0 }

// lowestScore is the lowest score among a move's NodePools, or 0 if it has none.
func lowestScore(scores map[string]ScoreResult) float64 {
	if len(scores) == 0 {
		return 0
	}
	return lo.Min(lo.Map(lo.Values(scores), func(r ScoreResult, _ int) float64 { return r.Score() }))
}
