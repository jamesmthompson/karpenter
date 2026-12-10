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
	"sort"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/status"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
)

// consolidationDelay is how long a consolidation move waits from generation to its first check, so that a cluster
// still settling (pods arriving, nodes initializing) can stop it first.
const consolidationDelay = 15 * time.Second

// Emptiness deletes empty nodes, one move per node, as many as the Empty budgets allow. Each node is checked and
// deleted on its own, so one that changes during the wait drops out alone.
type Emptiness struct {
	cluster *state.Cluster
	delay   time.Duration
}

func NewEmptiness(cluster *state.Cluster, opts ...option.Function[MethodOptions]) *Emptiness {
	return &Emptiness{cluster: cluster, delay: moveDelay(opts...)}
}

func (e *Emptiness) Facts() planner.Facts {
	return planner.Facts{Reason: v1.DisruptionReasonEmpty, Class: planner.Graceful, Priority: planner.PriorityCost,
		Delay: e.delay, Search: true, Metric: "empty"}
}

// ShouldDisrupt: an empty node, Consolidatable past its NodePool's consolidateAfter, of a dynamic NodePool with
// consolidation enabled, for every consolidation policy. A node hosting virtual buffer pods is not empty: the
// provisioner placed buffer capacity there, and deleting it would provision it again.
func (e *Emptiness) ShouldDisrupt(_ context.Context, c *planner.Candidate) (bool, string) {
	if ok, why := consolidationAllowed(c.NodePool); !ok {
		return false, why
	}
	if e.cluster.HasBufferPods(c.ProviderID()) {
		return false, fmt.Sprintf("Node %q has buffer pods", c.Node.Name)
	}
	return c.IsEmpty() && pastConsolidateAfter(c), ""
}

// Generate deletes each empty candidate the budget allows, those that save the most per unit of disruption first.
func (e *Emptiness) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	for c := range planner.Each(p, bySavingsRatio(candidates), (*planner.Candidate).Key) {
		if p.Allows(ctx, c) {
			p.Add(ctx, planner.Delete(c))
		}
	}
	return nil
}

// consolidationAllowed is the rule shared by emptiness and consolidation: the NodePool is dynamic and has
// consolidateAfter set. If not, it says why, for the Unconsolidatable event ("" for a static NodePool, which gets
// none).
func consolidationAllowed(np *v1.NodePool) (bool, string) {
	if np.Spec.Replicas != nil {
		return false, ""
	}
	if np.Spec.Disruption.ConsolidateAfter.Duration == nil {
		return false, fmt.Sprintf("NodePool %q has consolidation disabled", np.Name)
	}
	return true, ""
}

// pastConsolidateAfter reports whether the NodeClaim has been Consolidatable, past its NodePool's consolidateAfter.
func pastConsolidateAfter(c *planner.Candidate) bool {
	return c.NodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeConsolidatable).IsTrue()
}

// bySavingsRatio orders candidates by cost per unit of disruption, highest first.
func bySavingsRatio(candidates []*planner.Candidate) []*planner.Candidate {
	out := append([]*planner.Candidate(nil), candidates...)
	sort.SliceStable(out, func(i, j int) bool {
		return disruptionutils.SavingsRatio(out[i].Price, out[i].RescheduleDisruptionCost) >
			disruptionutils.SavingsRatio(out[j].Price, out[j].RescheduleDisruptionCost)
	})
	return out
}
