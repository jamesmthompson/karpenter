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
	"time"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

// StaticDrift is a subreconciler that deletes drifted static candidates.
type StaticDrift struct {
	// Checks holds the clients static drift plans with, and builds its moves' checks.
	Checks
}

func NewStaticDrift(c consolidation) *StaticDrift {
	return &StaticDrift{Checks: c.Checks}
}

// newMove builds a static drift move. It is rechecked for its source, budget, the NodePool's room under its node limit
// for its replacement, and the NodePool's drift back-off. The queue reserves the room when it launches the replacement.
func (d *StaticDrift) newMove(c *Candidate, launches []*Replacement, results scheduling.Results, terminateFirst TerminateFirstReason) *Move {
	checks := []Check{d.Sources(d.ShouldDisrupt), d.Budget(), d.Limits(), d.Backoff(), d.Static()}
	if len(c.ReschedulablePods()) > 0 {
		checks = append(checks, d.Destinations(), d.Pods())
	}
	return withTerminateFirst(NewMove(d, checks, []*Candidate{c}, launches, results), terminateFirst, results)
}

// ShouldDisrupt is a predicate used to filter candidates
func (d *StaticDrift) ShouldDisrupt(_ context.Context, c *Candidate) bool {
	return c.OwnedByStaticNodePool() && c.NodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeDrifted).IsTrue()
}

// Generate returns a move for each drifted candidate the NodePool's budget allows: a replacement while the NodePool has
// room under its node limit, otherwise (with terminate-first) a delete-only move.
func (d *StaticDrift) Generate(ctx context.Context, budgets BudgetsLeft, candidates ...*Candidate) ([]*Move, error) {
	// Group candidates by nodepool name
	candidatesByNodePool := lo.GroupBy(candidates, func(candidate *Candidate) string {
		return candidate.NodePool.Name
	})
	initDriftBackoffMetrics(ctx, d.backoff(), lo.Keys(candidatesByNodePool)...)
	var cmds []*Move
	for _, npCandidates := range candidatesByNodePool {
		np := npCandidates[0].NodePool
		// maxDrifts is how many of the NodePool's candidates its budget covers, one at a time.
		maxDrifts := int64(len(budgets.TakeEach(npCandidates, d.BudgetReason())))
		if maxDrifts == 0 {
			continue
		}
		if isDriftBackedOff(ctx, d.backoff(), d.recorder, np) {
			continue
		}

		pool, err := readStaticPool(ctx, d.cloudProvider, d.cluster, np, options.FromContext(ctx).FeatureGates.TerminateFirstDrift)
		// Other NodePools don't depend on this one, and returning here would discard their commands.
		if err != nil {
			log.FromContext(ctx).Error(err, "skipping static nodepool, failed checking capacity reservations")
			continue
		}
		// With every reservation full, a candidate holding a slot goes first: only it can terminate first.
		if pool.reservationsFull {
			eligible, rest := lo.FilterReject(npCandidates, func(c *Candidate, _ int) bool { return pool.holdsSlot(c) })
			npCandidates = append(eligible, rest...)
		}
		for i, c := range npCandidates[:maxDrifts] {
			if m := pool.staticMove(c, int64(i), d.publishBlocked, d.newMove); m != nil {
				cmds = append(cmds, m)
			}
		}
	}
	return cmds, nil
}

func (d *StaticDrift) publishBlocked(c *Candidate, why string) {
	d.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim, why)...)
}

func (d *StaticDrift) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonDrifted
}

// BudgetReason is Drifted: its moves count against the Drifted budgets.
func (d *StaticDrift) BudgetReason() v1.DisruptionReason { return v1.DisruptionReasonDrifted }

func (d *StaticDrift) Class() string {
	return EventualDisruptionClass
}

func (d *StaticDrift) ConsolidationType() string {
	return ""
}

func (d *StaticDrift) Priority() Priority { return PriorityStaticDrift }

// Delay is 0: static drift moves start as soon as they are generated, as today.
func (d *StaticDrift) Delay() time.Duration { return 0 }
