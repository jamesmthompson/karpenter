//go:build !test_instrument && !test_performance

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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
)

// Without the test_instrument or test_performance build tag, the counters and shadow mode (instrument.go) are
// nothing.

func count(string)                                                          {}
func countf(string, ...any)                                                 {}
func timed(string) func()                                                   { return func() {} }
func shadowCheckFailed(context.Context, *Reader, *Move, Check, Step, error) {}
func shadowBudgetRead(*Reader)                                              {}
func shadowPoolUsage(*Reader, string, corev1.ResourceList)                  {}
func shadowSimulationPoolUsage(context.Context, *Reader)                    {}
func shadowReplayKept(context.Context, *Reader, *Move, *pdb.Limits, []*Candidate, sets.Set[types.UID], []*pscheduling.NodeClaim) {
}
