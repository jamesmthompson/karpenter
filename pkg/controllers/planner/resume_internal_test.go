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
	"testing"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

type factsOnly struct{ f Facts }

func (m factsOnly) Facts() Facts { return m.f }
func (factsOnly) ShouldDisrupt(context.Context, *Candidate) (bool, string) {
	return false, ""
}
func (factsOnly) Generate(context.Context, *Plan, []*Candidate) error { return nil }

// A resumed drain takes the class and budget reason of the methods of its reason, so a method with a reason of its
// own resumes as it planned; a reason no method has keeps the built-in classes.
func TestResumedFacts(t *testing.T) {
	deprecated := v1.DisruptionReason("Deprecated")
	methods := []Method{factsOnly{Facts{Reason: deprecated, BudgetReason: v1.DisruptionReasonDrifted, Class: Eventual, Priority: PriorityDrift}}}
	for _, tc := range []struct {
		reason v1.DisruptionReason
		want   Facts
	}{
		{deprecated, Facts{Reason: deprecated, BudgetReason: v1.DisruptionReasonDrifted, Class: Eventual}},
		{v1.DisruptionReasonDrifted, Facts{Reason: v1.DisruptionReasonDrifted, Class: Eventual}},
		{v1.DisruptionReasonUnhealthy, Facts{Reason: v1.DisruptionReasonUnhealthy, Class: Repair}},
		{v1.DisruptionReasonUnderutilized, Facts{Reason: v1.DisruptionReasonUnderutilized, Class: Graceful, Priority: PriorityCost}},
	} {
		got := resumedFacts(tc.reason, methods)
		if got.Reason != tc.want.Reason || got.BudgetReason != tc.want.BudgetReason || got.Class != tc.want.Class || got.Priority != tc.want.Priority {
			t.Errorf("resumedFacts(%s) = %+v, want %+v", tc.reason, got, tc.want)
		}
	}
}
