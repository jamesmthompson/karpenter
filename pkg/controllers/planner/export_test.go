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
