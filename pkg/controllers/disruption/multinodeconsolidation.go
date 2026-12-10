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
	"slices"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/controllers/planner"
)

// maxMultiNodeSources is the most nodes one multi-node consolidation move removes.
const maxMultiNodeSources = 100

// MultiNodeConsolidation deletes several nodes at once, or replaces them with one cheaper node. It binary-searches
// the prefixes of the candidates in consolidation order for the longest one that consolidates.
type MultiNodeConsolidation struct{ consolidation }

func NewMultiNodeConsolidation(opts ...option.Function[MethodOptions]) *MultiNodeConsolidation {
	return &MultiNodeConsolidation{newConsolidation(opts...)}
}

func (m *MultiNodeConsolidation) Facts() planner.Facts { return m.facts("multi") }

func (m *MultiNodeConsolidation) ShouldDisrupt(ctx context.Context, c *planner.Candidate) (bool, string) {
	return m.underutilized(ctx, c)
}

// prefixSearch is where the binary search over prefix lengths stands: prefixes of up to min+1 candidates are known to
// consolidate if savedMid >= 0 (the longest at savedMid+1), those over max+1 not to. ids are the candidates it
// searches, so a search the time budget stopped resumes only over the same candidates.
type prefixSearch struct {
	ids                []string
	min, max, savedMid int
}

// Generate adds the move of the longest prefix the plan takes, among the candidates the budget covers together (at
// most 100). A search the time budget stops resumes next pass; it adds the best move found so far.
func (m *MultiNodeConsolidation) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	candidates = lo.Slice(p.Covered(ctx, m.order(candidates)), 0, maxMultiNodeSources)
	if len(candidates) < 2 {
		return nil
	}
	s := prefixSearch{ids: lo.Map(candidates, func(c *planner.Candidate, _ int) string { return c.Key() }), min: 1, max: len(candidates) - 1, savedMid: -1}
	if r, ok := p.Resume().(prefixSearch); ok && slices.Equal(r.ids, s.ids) {
		log.FromContext(ctx).V(1).Info("resuming multi-node consolidation search where the time budget stopped it", "min", r.min, "max", r.max)
		s = r
	}
	try := func(n int) (*planner.Move, bool, error) {
		mv, err := consolidationMove(ctx, p, candidates[:n]...)
		if err != nil || p.OutOfTime() {
			return nil, false, err
		}
		return mv, mv != nil && p.Takes(ctx, mv), nil
	}
	var best *planner.Move
	for s.min <= s.max {
		if p.OutOfTime() {
			p.StopAt(s)
			return m.add(ctx, p, best)
		}
		mid := (s.min + s.max) / 2
		mv, ok, err := try(mid + 1)
		if err != nil {
			return err
		}
		if p.OutOfTime() {
			p.StopAt(s)
			return m.add(ctx, p, best)
		}
		if ok {
			best, s.savedMid, s.min = mv, mid, mid+1
		} else {
			s.max = mid - 1
		}
	}
	// A resumed search knew the longest prefix that consolidates, but not its move.
	if best == nil && s.savedMid > 0 {
		mv, ok, err := try(s.savedMid + 1)
		if err != nil {
			return err
		}
		if ok {
			best = mv
		}
	}
	return m.add(ctx, p, best)
}

func (m *MultiNodeConsolidation) add(ctx context.Context, p *planner.Plan, best *planner.Move) error {
	if best != nil {
		p.Add(ctx, best)
	}
	return nil
}
