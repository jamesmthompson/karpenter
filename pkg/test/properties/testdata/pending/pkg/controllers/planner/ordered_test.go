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

package planner_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
)

type rank struct {
	name           string
	pending        bool
	score, savings float64
	disruptionCost float64
	// priority is the move's priority vector; the cost bit if unset.
	priority disruption.Priority
}

// rankGenerator is the generator of a ranked move. Only its priority matters to the order.
type rankGenerator struct{ priority disruption.Priority }

func (rankGenerator) Reason() v1.DisruptionReason       { return v1.DisruptionReasonUnderutilized }
func (rankGenerator) Class() string                     { return "" }
func (rankGenerator) BudgetReason() v1.DisruptionReason { return v1.DisruptionReasonUnderutilized }
func (rankGenerator) ConsolidationType() string         { return "" }
func (g rankGenerator) Priority() disruption.Priority   { return g.priority }
func (rankGenerator) Delay() time.Duration              { return 0 }

func ranked(r rank) *disruption.Move {
	m := &disruption.Move{Generator: rankGenerator{priority: lo.Ternary(r.priority == 0, disruption.PriorityCost, r.priority)}, Score: r.score}
	if r.pending {
		m.Actions = []disruption.Action{{Kind: disruption.BindPod, Node: disruption.NewNodeName(0), Pending: true,
			Pod: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "pending"}}}}
	}
	// Every move but the provisioning move (pending, with no score) removes a node. The node's price is the move's
	// savings, since it launches nothing.
	if !r.pending || r.score > 0 {
		m.Actions = append(m.Actions, disruption.Action{Kind: disruption.RemoveNode, Source: &disruption.Candidate{Price: r.savings, RescheduleDisruptionCost: r.disruptionCost}})
	}
	rankNames[m] = r.name
	return m
}

var rankNames = map[*disruption.Move]string{}

func generators(ms []*disruption.Move) string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = rankNames[m]
	}
	return fmt.Sprint(out)
}

// Properties: P4.1
func TestOrdered(t *testing.T) {
	// The priority vector comes first: static drift's bit, then drift's, then the cost bit. Moves with the cost bit
	// then rank by savings, whichever method made them, with score breaking ties: the Balanced threshold decides
	// whether a move is acceptable, and among acceptable moves the one that saves more goes first. Emptiness shares the
	// cost bit, so it ranks among the consolidation moves, after drift.
	moves := []*disruption.Move{
		ranked(rank{name: "single-low", score: 1}),
		ranked(rank{name: "single-high", score: 3}),
		ranked(rank{name: "emptiness", score: 2}),
		ranked(rank{name: "drift", priority: disruption.PriorityDrift}),
		ranked(rank{name: "static-drift", priority: disruption.PriorityStaticDrift}),
		ranked(rank{name: "multi-cheap", score: 2, savings: 1}),
		ranked(rank{name: "multi-rich", score: 2, savings: 2}),
	}
	if got, want := generators(disruption.ExecutionOrder(moves)), "[static-drift drift multi-rich multi-cheap single-high emptiness single-low]"; got != want {
		t.Errorf("ExecutionOrder = %v, want %v", got, want)
	}
}

// Properties: P4.1 P7.10
func TestOrderedRanksMovesThatPlacePendingPodsBySavingsThenScoreThenDisruption(t *testing.T) {
	// Moves that place the same pending pod: by savings, then score, then disruption; a provisioning move, which saves
	// nothing and scores 0, last.
	moves := []*disruption.Move{
		ranked(rank{name: "provisioning", pending: true}),
		ranked(rank{name: "poor", pending: true, score: 1, savings: 3}),
		ranked(rank{name: "rough", pending: true, score: 2, savings: 1, disruptionCost: 5}),
		ranked(rank{name: "best", pending: true, score: 4, savings: 0.5}),
		ranked(rank{name: "gentle", pending: true, score: 2, savings: 1, disruptionCost: 1}),
	}
	if got, want := generators(disruption.ExecutionOrder(moves)), "[poor gentle rough best provisioning]"; got != want {
		t.Errorf("ExecutionOrder = %v, want %v", got, want)
	}
}

// Properties: P4.1
func TestOrderedPutsMovesThatPlacePendingPodsFirst(t *testing.T) {
	// Among cost-motivated moves, placing pending pods outranks any score.
	moves := []*disruption.Move{
		ranked(rank{name: "consolidation", score: 10}),
		ranked(rank{name: "provisioning", pending: true}),
	}
	if got, want := generators(disruption.ExecutionOrder(moves)), "[provisioning consolidation]"; got != want {
		t.Errorf("ExecutionOrder = %v, want %v", got, want)
	}
}

func TestOrderedPutsAMoveWithTwoBitsFirst(t *testing.T) {
	// A move that sets two bits beats a move with only the higher one, which beats a move with only the lower one.
	moves := []*disruption.Move{
		ranked(rank{name: "cost", score: 10}),
		ranked(rank{name: "drift", priority: disruption.PriorityDrift}),
		ranked(rank{name: "cheaper-drift", priority: disruption.PriorityDrift | disruption.PriorityCost}),
	}
	if got, want := generators(disruption.ExecutionOrder(moves)), "[cheaper-drift drift cost]"; got != want {
		t.Errorf("ExecutionOrder = %v, want %v", got, want)
	}
}
