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

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
)

// NewRounds are the methods, in the rounds they generate in. The first round's moves start executing as soon as it is
// generated; the second round generates meanwhile, against what the first leaves. Drift and static drift share the
// NodePools' drift back-off, backoff. methodOpts apply to emptiness and the consolidation methods.
func NewRounds(ctx context.Context, cluster *state.Cluster, kubeClient client.Client, clk clock.Clock, cp cloudprovider.CloudProvider,
	backoff *nodepoolbackoff.State, methodOpts ...option.Function[MethodOptions]) planner.Rounds {
	var first []planner.Method
	// Repair outranks every other method: fixing a fault comes before any discretionary change. It isn't registered
	// while its feature gate is off, since its candidates cost cluster-wide reads; --legacy-node-repair replaces it with
	// legacy repair.
	if gates := options.FromContext(ctx).FeatureGates; gates.NodeRepair {
		if options.FromContext(ctx).LegacyNodeRepair {
			if len(cp.RepairPolicies()) != 0 {
				first = append(first, NewLegacyRepair(cp, clk))
			}
		} else {
			first = append(first, NewRepair(cluster, kubeClient, clk))
		}
	}
	driftBackoff := NewDriftBackoff(backoff)
	return planner.Rounds{First: append(first,
		// Replace the drifted nodes of static NodePools,
		NewStaticDrift(driftBackoff),
		// and those of other NodePools.
		NewDrift(driftBackoff),
		// Delete empty nodes across all consolidation policies (WhenEmpty, WhenEmptyOrUnderutilized, Balanced).
		NewEmptiness(cluster, methodOpts...),
	), Second: []planner.Method{
		// Consolidate several nodes at once, to reduce pod churn,
		NewMultiNodeConsolidation(methodOpts...),
		// then one at a time,
		NewSingleNodeConsolidation(methodOpts...),
		// and pairs that multi-node's prefixes miss.
		NewPairConsolidation(methodOpts...),
	}}
}

// MethodOptions change the methods NewRounds builds.
type MethodOptions struct {
	delay *time.Duration
}

// WithDelay sets how long a planner method's moves wait from generation to their first check (consolidationDelay by
// default).
func WithDelay(d time.Duration) option.Function[MethodOptions] {
	return func(o *MethodOptions) { o.delay = &d }
}

// moveDelay is the delay opts set, or consolidationDelay.
func moveDelay(opts ...option.Function[MethodOptions]) time.Duration {
	return lo.FromPtrOr(option.Resolve(opts...).delay, consolidationDelay)
}
