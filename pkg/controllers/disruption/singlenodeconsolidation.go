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
	"errors"
	"strings"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
)

var SingleNodeConsolidationTimeoutDuration = 3 * time.Minute

// SingleNodeConsolidation evaluates one node at a time for consolidation.
type SingleNodeConsolidation struct {
	consolidation
	PreviouslyUnseenNodePools sets.Set[string]
	delay                     time.Duration
	// resumeAt is the candidate the pass's generation budget stopped at, or "": the next pass starts there.
	resumeAt string
}

func NewSingleNodeConsolidation(c consolidation, opts ...option.Function[MethodOptions]) *SingleNodeConsolidation {
	return &SingleNodeConsolidation{consolidation: c, PreviouslyUnseenNodePools: sets.New[string](), delay: moveDelay(opts...)}
}

// newMove builds a single-node consolidation move. It is rechecked for its source, budget, limits, destinations, pods
// and Balanced score.
func (s *SingleNodeConsolidation) newMove(sources []*Candidate, launches []*Replacement, results pscheduling.Results) *Move {
	return NewMove(s, []Check{s.Sources(s.recheckFilter), s.Budget(), s.Limits(), s.Destinations(), s.Pods(), s.Balanced(false)}, sources, launches, results)
}

// Generate returns at most one move: the first candidate, in order, that can be deleted or replaced with a cheaper node.
func (s *SingleNodeConsolidation) Generate(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]*Move, error) {
	if s.IsConsolidated() {
		return nil, nil
	}
	candidates = s.SortCandidates(ctx, candidates)
	// Resume where the generation budget stopped the last pass: the candidates from there on, then the others.
	if k := lo.IndexOf(lo.Map(candidates, func(c *Candidate, _ int) string { return NodeKey(c.StateNode) }), s.resumeAt); k > 0 {
		log.FromContext(ctx).V(1).Info("resuming single-node consolidation where the generation budget stopped it", "candidates_skipped", k)
		candidates = append(candidates[k:len(candidates):len(candidates)], candidates[:k]...)
	}
	s.resumeAt = ""
	totals, err := s.totals(ctx)
	if err != nil {
		return nil, err
	}
	simCtx, cancel := simulationContext(ctx)
	defer cancel()

	// Set a timeout
	timeout := s.clock.Now().Add(SingleNodeConsolidationTimeoutDuration)
	constrainedByBudgets := false

	unseenNodePools := sets.New(lo.Map(candidates, func(c *Candidate, _ int) string { return c.NodePool.Name })...)

	for i, candidate := range candidates {
		if s.clock.Now().After(timeout) {
			ConsolidationTimeoutsTotal.Inc(map[string]string{ConsolidationTypeLabel: s.ConsolidationType()})
			log.FromContext(ctx).V(1).Info("abandoning single-node consolidation due to timeout", "candidates_evaluated", i)

			s.PreviouslyUnseenNodePools = unseenNodePools

			return nil, nil
		}
		// The pass's generation budget ran out: the next pass starts at this candidate.
		if outOfTime(ctx) {
			stop(ctx, s)
			s.resumeAt = NodeKey(candidate.StateNode)
			s.PreviouslyUnseenNodePools = unseenNodePools
			log.FromContext(ctx).V(1).Info("stopping single-node consolidation, the generation budget ran out", "candidates_evaluated", i)
			return nil, nil
		}
		// Track that we've seen this nodepool
		unseenNodePools.Delete(candidate.NodePool.Name)

		// If the disruption budget doesn't allow this candidate to be disrupted,
		// continue to the next candidate. We don't need to decrement any budget
		// counter since single node consolidation commands can only have one candidate.
		if disruptionBudgetMapping[candidate.NodePool.Name] == 0 {
			constrainedByBudgets = true
			continue
		}
		// Skip candidates whose best-case score (delete ratio) cannot pass the
		// threshold. A DELETE is the upper bound; if it fails, no REPLACE will pass.
		if !canPassThreshold(candidate, totals) {
			continue
		}

		// compute a possible consolidation option
		cmd, err := s.computeConsolidation(simCtx, s.newMove, candidate)
		if errors.Is(err, context.DeadlineExceeded) && outOfTime(ctx) {
			stop(ctx, s)
			s.resumeAt = NodeKey(candidate.StateNode)
			s.PreviouslyUnseenNodePools = unseenNodePools
			return nil, nil
		}
		if err != nil {
			log.FromContext(ctx).Error(err, "failed computing consolidation")
			continue
		}
		if cmd == nil {
			continue
		}
		// Score the move: Balanced pools may reject; other policies pass through.
		if approved, _ := approveBalanced(ctx, s.recorder, cmd, totals); !approved {
			continue
		}
		return []*Move{cmd}, nil
	}

	if !constrainedByBudgets {
		// if there are no candidates because of a budget, don't mark
		// as consolidated, as it's possible it should be consolidatable
		// the next time we try to disrupt.
		s.markConsolidated()
	}

	s.PreviouslyUnseenNodePools = unseenNodePools

	return nil, nil
}

func (s *SingleNodeConsolidation) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonUnderutilized
}

func (s *SingleNodeConsolidation) Class() string {
	return GracefulDisruptionClass
}

func (s *SingleNodeConsolidation) ConsolidationType() string {
	return SingleNodeConsolidationType.Name
}

func (s *SingleNodeConsolidation) Priority() Priority { return PriorityCost }

func (s *SingleNodeConsolidation) Delay() time.Duration { return s.delay }

// maxSources: a single-node consolidation move deletes one node (skipGeneration).
func (s *SingleNodeConsolidation) maxSources() int { return 1 }

// SortCandidates applies the consolidation sort, then interweaves by NodePool.
func (s *SingleNodeConsolidation) SortCandidates(ctx context.Context, candidates []*Candidate) []*Candidate {
	candidates = s.sortCandidates(ctx, candidates)
	return s.shuffleCandidates(ctx, lo.GroupBy(candidates, func(c *Candidate) string { return c.NodePool.Name }))
}

func (s *SingleNodeConsolidation) shuffleCandidates(ctx context.Context, nodePoolCandidates map[string][]*Candidate) []*Candidate {
	var result []*Candidate
	// Log any timed out nodepools that we're prioritizing
	if s.PreviouslyUnseenNodePools.Len() != 0 {
		log.FromContext(ctx).V(1).Info("prioritizing nodepools that have not yet been considered due to timeouts in previous runs", "nodepools", strings.Join(s.PreviouslyUnseenNodePools.UnsortedList(), ", "))
	}
	sortedNodePools := s.PreviouslyUnseenNodePools.UnsortedList()
	sortedNodePools = append(sortedNodePools, lo.Filter(lo.Keys(nodePoolCandidates), func(nodePoolName string, _ int) bool {
		return !s.PreviouslyUnseenNodePools.Has(nodePoolName)
	})...)

	// Find the maximum number of candidates in any nodepool
	maxCandidatesPerNodePool := lo.MaxBy(lo.Values(nodePoolCandidates), func(a, b []*Candidate) bool {
		return len(a) > len(b)
	})

	// Interweave candidates from different nodepools
	for i := range maxCandidatesPerNodePool {
		for _, nodePoolName := range sortedNodePools {
			if i < len(nodePoolCandidates[nodePoolName]) {
				result = append(result, nodePoolCandidates[nodePoolName][i])
			}
		}
	}

	return result
}
