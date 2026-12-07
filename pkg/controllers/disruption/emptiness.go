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
	"fmt"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
)

// Emptiness is a subreconciler that deletes empty candidates.
type Emptiness struct {
	consolidation
	delay time.Duration
}

func NewEmptiness(c consolidation, opts ...option.Function[MethodOptions]) *Emptiness {
	return &Emptiness{consolidation: c, delay: moveDelay(opts...)}
}

// newMove builds the move that deletes one empty node. It has only the checks its actions require: it moves no pods,
// so it is not simulated, and its sources check rechecks that the node is still empty.
func (e *Emptiness) newMove(c *Candidate) *Move {
	return e.NewMove(e, e.recheckFilter, nil, []*Candidate{c}, nil, scheduling.Results{}, "")
}

// ShouldDisrupt is a predicate used to filter candidates. It publishes an Unconsolidatable event for a node it rejects.
func (e *Emptiness) ShouldDisrupt(ctx context.Context, c *Candidate) bool {
	return e.shouldDisrupt(ctx, c, e.recorder)
}

// recheckFilter is ShouldDisrupt without events, for the moves' sources check.
func (e *Emptiness) recheckFilter(ctx context.Context, c *Candidate) bool {
	return e.shouldDisrupt(ctx, c, discardEvents{})
}

func (e *Emptiness) shouldDisrupt(_ context.Context, c *Candidate, recorder events.Recorder) bool {
	// Emptiness runs for every consolidation policy (WhenEmpty, WhenEmptyOrUnderutilized, Balanced).
	if !consolidatable(c, recorder) {
		return false
	}
	// A node hosting virtual buffer pods is not empty — the provisioner placed
	// buffer capacity here intentionally. Deleting it would trigger immediate
	// re-provisioning (pointless churn).
	if e.cluster.HasBufferPods(c.ProviderID()) {
		recorder.Publish(disruptionevents.Unconsolidatable(c.Node, c.NodeClaim, fmt.Sprintf("Node %q has buffer pods", c.Node.Name))...)
		return false
	}
	return c.IsEmpty() && pastConsolidateAfter(c)
}

// Generate returns one move per empty candidate, as many as the Empty budgets allow. Each node is checked and deleted
// on its own, so one that changes during the wait drops out alone. It checks the pass's generation budget before each
// candidate; the budget stops it with the moves it has made.
func (e *Emptiness) Generate(ctx context.Context, budgets BudgetsLeft, candidates ...*Candidate) ([]*Move, error) {
	if e.IsConsolidated() {
		return nil, nil
	}
	// if there are no candidates, but a nodepool had a fully blocking budget,
	// don't mark the cluster as consolidated, as it's possible this nodepool
	// should be consolidated the next time we try to disrupt.
	if len(candidates) == 0 {
		e.markConsolidated()
		return nil, nil
	}
	// ShouldDisrupt passed only empty candidates.
	candidates = e.sortCandidates(ctx, candidates)
	var moves []*Move
	for i, c := range candidates {
		if outOfTime(ctx) {
			stop(ctx, e)
			log.FromContext(ctx).V(1).Info("stopping emptiness, the generation budget ran out", "candidates_evaluated", i, "moves", len(moves))
			return moves, nil
		}
		if budgets.Take([]*Candidate{c}, e.BudgetReason()) == nil {
			moves = append(moves, e.newMove(c))
		}
	}
	return moves, nil
}

func (e *Emptiness) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonEmpty
}

// BudgetReason is Empty: its moves count against the Empty budgets.
func (e *Emptiness) BudgetReason() v1.DisruptionReason { return v1.DisruptionReasonEmpty }

func (e *Emptiness) Class() string {
	return GracefulDisruptionClass
}

func (e *Emptiness) ConsolidationType() string {
	return EmptyConsolidationType.Name
}

func (e *Emptiness) Priority() Priority { return PriorityCost }

func (e *Emptiness) Delay() time.Duration { return e.delay }
