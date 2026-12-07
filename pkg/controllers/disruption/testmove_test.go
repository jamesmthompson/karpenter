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
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
)

// testMove describes a move a test builds by hand. Method, when set, is its generator.
type testMove struct {
	Method               Method
	ID                   uuid.UUID
	Results              pscheduling.Results
	Candidates           []*Candidate
	Replacements         []*Replacement
	TerminateFirstReason TerminateFirstReason
}

func (t testMove) build() *Move {
	// A replacement given without its NodeClaim launches the simulation's NodeClaim at the same index, as the methods'
	// replacements do.
	for i, r := range t.Replacements {
		if r.NodeClaim == nil && i < len(t.Results.NewNodeClaims) {
			r.NodeClaim = t.Results.NewNodeClaims[i]
		}
	}
	m := NewHandBuiltMove(lo.Ternary[Generator](t.Method != nil, t.Method, handBuilt{}), []Check{NotRechecked("built by hand in a test")}, t.Candidates, t.Replacements, t.Results)
	if t.ID != uuid.Nil {
		m.ID = t.ID
	}
	m.TerminateFirstReason = t.TerminateFirstReason
	return m
}

// handBuilt is the generator of moves a test builds by hand without a method: they have no reason, class or labels,
// and the cost bit.
type handBuilt struct{}

func (handBuilt) Reason() v1.DisruptionReason       { return "" }
func (handBuilt) Class() string                     { return "" }
func (handBuilt) BudgetReason() v1.DisruptionReason { return "" }
func (handBuilt) ConsolidationType() string         { return "" }
func (handBuilt) Priority() Priority                { return PriorityCost }
func (handBuilt) Delay() time.Duration              { return 0 }
