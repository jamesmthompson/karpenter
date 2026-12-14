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

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
)

// CheckBackoff is the name of the drift back-off check.
const CheckBackoff = "backoff"

// DriftBackoff is the drift back-off that drift and static drift share: a NodePool whose drift replacements fail to
// launch, again and again, is backed off from drift for a while. It is on with the NodePoolDriftBackoff gate.
type DriftBackoff struct{ state *nodepoolbackoff.State }

func NewDriftBackoff(state *nodepoolbackoff.State) *DriftBackoff { return &DriftBackoff{state: state} }

func (b *DriftBackoff) enabled(ctx context.Context) bool {
	return b != nil && b.state != nil && options.FromContext(ctx).FeatureGates.NodePoolDriftBackoff
}

// Check: no NodePool the move removes nodes from is backed off from drift. The back-off isn't cluster state; the check
// reads it every time. Failing at planning, it publishes a NodePoolDriftBackoff event.
func (b *DriftBackoff) Check() planner.Check {
	return planner.Check{Name: CheckBackoff, Run: func(ctx context.Context, _ *planner.Reader, m *planner.Move) error {
		if !b.enabled(ctx) {
			return nil
		}
		for _, np := range lo.UniqBy(lo.Map(m.Sources(), func(c *planner.Candidate, _ int) *v1.NodePool { return c.NodePool }),
			func(np *v1.NodePool) string { return np.Name }) {
			if level, until, backedOff := b.state.GetBackoff(np); backedOff {
				return planner.Fail("NodePool %s is backed off from drift", np.Name).Publish(disruptionevents.NodePoolDriftBackoff(np, until, level))
			}
		}
		return nil
	}}
}

// InitMetrics registers a zero-valued back-off counter for each candidate's NodePool, so that the metric is visible,
// at 0, for NodePools never backed off. Add(0) never changes a value.
func (b *DriftBackoff) InitMetrics(ctx context.Context, candidates []*planner.Candidate) {
	if !b.enabled(ctx) {
		return
	}
	for _, name := range lo.Uniq(lo.Map(candidates, func(c *planner.Candidate, _ int) string { return c.NodePool.Name })) {
		DriftBackoffsTotal.Add(0, map[string]string{metrics.NodePoolLabel: name})
	}
}

// Record records a drift move's outcome in its NodePool's back-off, as upstream's queue did for a drift command. A move
// that completed resets it if it launched (a delete that placed its pods on existing nodes shows nothing about
// replacement capacity), whatever happened to its sources: one another controller took over, or one given back because
// a pod landed on it, still saw its launches initialize. One whose launch failed (deleted by an ICE or the
// initialization timeout) arms or escalates it. Any other stop isn't a launch failure, and records nothing.
func (b *DriftBackoff) Record(ctx context.Context, m *planner.Move, o planner.Outcome) {
	if !b.enabled(ctx) || len(m.Sources()) == 0 {
		return
	}
	np := m.Sources()[0].NodePool
	switch o {
	case planner.Completed:
		if len(m.Launches()) > 0 {
			b.state.Reset(np.Name)
		}
		return
	case planner.LaunchFailed:
	default:
		return
	}
	if !b.state.Fail(np, m.CreatedAt) {
		return
	}
	DriftBackoffsTotal.Inc(map[string]string{metrics.NodePoolLabel: np.Name})
	level, until, _ := b.state.GetBackoff(np)
	log.FromContext(ctx).V(1).Info("backing off drift disruption for nodepool", "NodePool", klog.KObj(np), "level", level, "until", until)
}

// ClearUndrifted resets the back-off, escalation included, of every NodePool with no drifted NodeClaim that isn't
// deleted. The controller calls it at the start of each pass.
func (b *DriftBackoff) ClearUndrifted(ctx context.Context, cluster *state.Cluster) {
	if !b.enabled(ctx) {
		return
	}
	drifted := sets.New[string]()
	for n := range cluster.Nodes() {
		if n.NodeClaim != nil && !n.Deleted() && n.NodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeDrifted).IsTrue() {
			drifted.Insert(n.Labels()[v1.NodePoolLabelKey])
		}
	}
	b.state.ResetUndrifted(drifted)
}
