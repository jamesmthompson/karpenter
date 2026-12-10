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
	"sort"

	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

// StaticDrift replaces the drifted nodes of static NodePools, as many as each NodePool's budget allows, by the static
// replacement rule (static.go).
type StaticDrift struct{ backoff *DriftBackoff }

func NewStaticDrift(backoff *DriftBackoff) *StaticDrift { return &StaticDrift{backoff: backoff} }

func (d *StaticDrift) Facts() planner.Facts {
	return planner.Facts{
		Reason:   v1.DisruptionReasonDrifted,
		Class:    planner.Eventual,
		Priority: planner.PriorityStaticDrift,
		Checks:   []planner.Check{d.backoff.Check(), staticCheck()},
	}
}

// ShouldDisrupt: a drifted node of a static NodePool.
func (d *StaticDrift) ShouldDisrupt(_ context.Context, c *planner.Candidate) (bool, string) {
	return c.OwnedByStaticNodePool() && drifted(c).IsTrue(), ""
}

// Generate adds a move for each drifted node the NodePool's budget covers: a replacement while the NodePool has room
// under its node limit, otherwise (with terminate-first) a delete whose refill static provisioning launches.
func (d *StaticDrift) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	d.backoff.InitMetrics(ctx, candidates)
	byPool := lo.GroupBy(candidates, func(c *planner.Candidate) string { return c.NodePool.Name })
	pools := lo.Keys(byPool)
	sort.Strings(pools)
	for _, name := range pools {
		cs := byPool[name]
		// How many of the NodePool's candidates its budget covers.
		n := len(p.Covered(ctx, cs))
		// The budget covers one, the NodePool isn't backed off and isn't scaling down.
		if n == 0 || !p.Allows(ctx, cs[0]) {
			continue
		}
		pool, err := readStaticPool(ctx, p.Reader().CloudProvider, p.Reader().Cluster, cs[0].NodePool, options.FromContext(ctx).FeatureGates.TerminateFirstDrift)
		// Other NodePools don't depend on this one.
		if err != nil {
			log.FromContext(ctx).Error(err, "skipping static nodepool, failed checking capacity reservations")
			continue
		}
		// With every reservation full, a candidate holding a slot goes first: only it can terminate first.
		if pool.reservationsFull {
			eligible, rest := lo.FilterReject(cs, func(c *planner.Candidate, _ int) bool { return pool.holdsSlot(c) })
			cs = append(eligible, rest...)
		}
		for i, c := range cs[:n] {
			if m := pool.staticMove(p, c, int64(i)); m != nil {
				p.Add(ctx, m)
			}
		}
	}
	return nil
}

// Finished records the move's outcome in its NodePool's drift back-off.
func (d *StaticDrift) Finished(ctx context.Context, m *planner.Move, o planner.Outcome) {
	d.backoff.Record(ctx, m, o)
}
