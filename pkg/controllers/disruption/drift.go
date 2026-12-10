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
	"slices"
	"sort"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// Drift replaces nodes whose NodeClaim has drifted from its NodePool or NodeClass, one node per pass.
type Drift struct{ backoff *DriftBackoff }

func NewDrift(backoff *DriftBackoff) *Drift { return &Drift{backoff: backoff} }

func (d *Drift) Facts() planner.Facts {
	return planner.Facts{
		Reason:   v1.DisruptionReasonDrifted,
		Class:    planner.Eventual,
		Priority: planner.PriorityDrift,
		Checks:   []planner.Check{d.backoff.Check()},
	}
}

// ShouldDisrupt: a drifted node of a dynamic NodePool. Static NodePools' nodes go to static drift.
func (d *Drift) ShouldDisrupt(_ context.Context, c *planner.Candidate) (bool, string) {
	return !c.OwnedByStaticNodePool() && drifted(c).IsTrue(), ""
}

// Generate adds at most one move, for the node that drifted first, empty nodes before the others. Empty nodes go
// first so that, when the budget is tight, pods moved off a busy node don't land on a node that is about to go.
func (d *Drift) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	d.backoff.InitMetrics(ctx, candidates)
	sort.SliceStable(candidates, func(i, j int) bool {
		return drifted(candidates[i]).LastTransitionTime.Before(&drifted(candidates[j]).LastTransitionTime)
	})
	empty, busy := lo.FilterReject(candidates, func(c *planner.Candidate, _ int) bool { return c.IsEmpty() })
	terminateFirst := planner.TerminateFirstIf(options.FromContext(ctx).FeatureGates.TerminateFirstDrift)
	for _, c := range slices.Concat(empty, busy) {
		// The budget covers c and its NodePool isn't backed off.
		if !p.Allows(ctx, c) {
			continue
		}
		sim, err := p.Simulate(ctx, []*planner.Candidate{c}, terminateFirst)
		if err != nil {
			return err
		}
		if !sim.AllPlaced() {
			if why := sim.Errors(); why != "" {
				p.Blocked(c, pretty.Sentence(why))
			}
			continue
		}
		// Delete if the pods fit on existing nodes, replace with what the simulation needs otherwise, or remove
		// first when the simulation says the node's reservation must be freed first.
		if p.Add(ctx, sim.Move()) {
			return nil
		}
	}
	return nil
}

// Finished records the move's outcome in its NodePool's drift back-off: a failed launch backs off, a replacement
// that succeeds resets it.
func (d *Drift) Finished(ctx context.Context, m *planner.Move, o planner.Outcome) {
	d.backoff.Record(ctx, m, o)
}

func drifted(c *planner.Candidate) *status.Condition {
	return c.NodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeDrifted)
}
