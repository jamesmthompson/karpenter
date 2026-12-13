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

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/controllers/state"
)

// What this package's external tests reach that nothing outside the package does.

var (
	NewNodeName     = newNodeName
	NewProvisioning = newProvisioningPlanner
	Draining        = draining
)

func (f Footprint) Overlaps(o Footprint) bool                          { return f.overlaps(o) }
func (m *Move) Claim(nodes sets.Set[string])                           { m.claim(nodes) }
func (c *Candidate) Class() Class                                      { return c.class }
func (c *Candidate) ReschedulablePods() []*corev1.Pod                  { return c.reschedulablePods }
func (c Check) RunsBefore(s Step) bool                                 { return c.runsBefore(s) }
func (s *Steps) Resume(ctx context.Context, nodes ...*state.StateNode) { s.resume(ctx, nil, nodes...) }
func (s *Steps) IsEmpty() bool                                         { return s.isEmpty() }

// CheckGroup is the check of the counted rule WithGroupCap registers.
const CheckGroup = "group"

// WithGroupCap registers, until the returned function is called, a counted rule that lets at most limit nodes with
// the same value of label be marked for deletion at a time, counting nodes Karpenter didn't mark too.
func WithGroupCap(label string, limit int) (unregister func()) {
	saved, savedRules := countedRules, moveRules
	countedRules = append(append([]countedRule(nil), countedRules...), groupCap{label: label, limit: limit})
	moveRules = buildMoveRules()
	return func() { countedRules, moveRules = saved, savedRules }
}

type groupCap struct {
	label string
	limit int
}

func (g groupCap) name() string { return CheckGroup }

func (g groupCap) need(_ Facts, sources []*Candidate) map[string]int {
	out := map[string]int{}
	for _, c := range sources {
		if v, ok := c.Labels()[g.label]; ok {
			out[v]++
		}
	}
	return out
}

func (g groupCap) read(_ context.Context, r *Reader, _ Facts) (func() tally, error) {
	return func() tally {
		t := tally{left: map[string]int{}, rest: g.limit}
		for n := range r.Cluster.Nodes() {
			if v, ok := n.Labels()[g.label]; ok && n.MarkedForDeletion() {
				t.left[v] = max(t.of(v)-1, 0)
			}
		}
		return t
	}, nil
}

func (g groupCap) refusal(_ Facts, key string, left, need int) string {
	return fmt.Sprintf("group %s has room for %d more, the move needs %d", key, left, need)
}
