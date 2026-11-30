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
	"github.com/samber/lo"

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

// newMove builds the move that deletes one empty node. It is rechecked for its source and budget. Its pods have no
// eviction cost, so it is not simulated.
func (e *Emptiness) newMove(c *Candidate) *Move {
	return NewMove(e, []Check{e.Sources(e.recheckFilter), e.Budget()}, []*Candidate{c}, nil, scheduling.Results{})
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
	if c.OwnedByStaticNodePool() {
		return false
	}
	// If consolidation is disabled, don't do anything. This emptiness should run for both WhenEmpty and WhenEmptyOrUnderutilized
	if c.NodePool.Spec.Disruption.ConsolidateAfter.Duration == nil {
		recorder.Publish(disruptionevents.Unconsolidatable(c.Node, c.NodeClaim, fmt.Sprintf("NodePool %q has consolidation disabled", c.NodePool.Name))...)
		return false
	}
	// A node hosting virtual buffer pods is not empty — the provisioner placed
	// buffer capacity here intentionally. Deleting it would trigger immediate
	// re-provisioning (pointless churn).
	if e.cluster.HasBufferPods(c.ProviderID()) {
		recorder.Publish(disruptionevents.Unconsolidatable(c.Node, c.NodeClaim, fmt.Sprintf("Node %q has buffer pods", c.Node.Name))...)
		return false
	}
	return c.IsEmpty() && c.NodeClaim.StatusConditions().Get(v1.ConditionTypeConsolidatable).IsTrue()
}

// Generate returns one move per empty candidate, as many as the Empty budgets allow. Each node is checked and deleted
// on its own, so one that changes during the wait drops out alone.
func (e *Emptiness) Generate(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]*Move, error) {
	if e.IsConsolidated() {
		return nil, nil
	}
	candidates = e.sortCandidates(ctx, candidates)

	empty := make([]*Candidate, 0, len(candidates))
	constrainedByBudgets := false
	for _, candidate := range candidates {
		if !candidate.IsEmpty() {
			continue
		}
		if disruptionBudgetMapping[candidate.NodePool.Name] == 0 {
			// set constrainedByBudgets to true if any node was a candidate but was constrained by a budget
			constrainedByBudgets = true
			continue
		}
		// If there's disruptions allowed for the candidate's nodepool,
		// add it to the list of candidates, and decrement the budget.
		empty = append(empty, candidate)
		disruptionBudgetMapping[candidate.NodePool.Name]--
	}
	// none empty, so do nothing
	if len(empty) == 0 {
		// if there are no candidates, but a nodepool had a fully blocking budget,
		// don't mark the cluster as consolidated, as it's possible this nodepool
		// should be consolidated the next time we try to disrupt.
		if !constrainedByBudgets {
			e.markConsolidated()
		}
		return nil, nil
	}
	return lo.Map(empty, func(c *Candidate, _ int) *Move { return e.newMove(c) }), nil
}

func (e *Emptiness) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonEmpty
}

func (e *Emptiness) Class() string {
	return GracefulDisruptionClass
}

func (e *Emptiness) ConsolidationType() string {
	return EmptyConsolidationType.Name
}

func (e *Emptiness) Priority() Priority { return PriorityCost }

func (e *Emptiness) Delay() time.Duration { return e.delay }

// maxSources: an emptiness move deletes one node (skipGeneration).
func (e *Emptiness) maxSources() int { return 1 }
