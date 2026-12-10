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

	"github.com/awslabs/operatorpkg/option"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/controllers/planner"
)

// SingleNodeConsolidation deletes one node, or replaces it with one cheaper node.
type SingleNodeConsolidation struct{ consolidation }

func NewSingleNodeConsolidation(opts ...option.Function[MethodOptions]) *SingleNodeConsolidation {
	return &SingleNodeConsolidation{newConsolidation(opts...)}
}

func (s *SingleNodeConsolidation) Facts() planner.Facts { return s.facts("single") }

func (s *SingleNodeConsolidation) ShouldDisrupt(ctx context.Context, c *planner.Candidate) (bool, string) {
	return s.underutilized(ctx, c)
}

// Generate adds the first candidate's move that the plan takes, trying the candidates in consolidation order, each
// NodePool's in turn.
func (s *SingleNodeConsolidation) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	for c := range planner.Each(p, interweaved(s.order(candidates)), (*planner.Candidate).Key) {
		// The budget covers c, and deleting it, the best a move of c can do, passes Balanced.
		if !p.Allows(ctx, c) {
			continue
		}
		added, err := s.consolidate(ctx, p, c)
		if err != nil {
			log.FromContext(ctx).Error(err, "failed computing consolidation")
			continue
		}
		if added {
			return nil
		}
	}
	return nil
}
