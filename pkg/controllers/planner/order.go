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

import "sort"

// Priority is a move's bits in the ranking. Moves compare by their bits as a number, so a higher bit beats any
// combination of lower ones, and a move that sets two bits beats a move with only the higher of them. The bits are
// the whole policy: giving two bits the same value merges them, so that the later keys decide between their moves.
type Priority uint8

// The bits, from least to most significant.
const (
	// PriorityCost: moves made to save cost or to place pending pods at the lowest cost.
	PriorityCost Priority = 1 << iota
	// PriorityDrift: drift moves.
	PriorityDrift
	// PriorityStaticDrift: static drift moves.
	PriorityStaticDrift
	// PriorityRepair: repair moves.
	PriorityRepair
)

// Rank returns moves in the order the executor tries them:
//
//  1. by priority bits, higher first;
//  2. then moves that place pending pods;
//  3. then by savings, highest first, whichever method made the move, so a small move with a high Balanced score
//     can't block a much larger one it conflicts with;
//  4. then by the score from generation (highest first), disruption cost (lowest first) and ID.
func Rank(moves []*Move) []*Move {
	out := append([]*Move(nil), moves...)
	savings := make(map[*Move]float64, len(out))
	for _, m := range out {
		savings[m] = m.Savings()
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Facts.Priority != b.Facts.Priority {
			return a.Facts.Priority > b.Facts.Priority
		}
		if a.placesPendingPods() != b.placesPendingPods() {
			return a.placesPendingPods()
		}
		if savings[a] != savings[b] {
			return savings[a] > savings[b]
		}
		if a.Score != b.Score {
			return a.Score > b.Score
		}
		if a.disruptionCost() != b.disruptionCost() {
			return a.disruptionCost() < b.disruptionCost()
		}
		return a.ID.String() < b.ID.String()
	})
	return out
}
