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
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
)

// unchangedFor is how long multi-node consolidation skips a search whose candidates haven't changed since it last found
// nothing. Like ConsolidationState, it searches again at least this often, for changes it can't see (instance type
// availability, room on nodes that aren't candidates).
const unchangedFor = 5 * time.Minute

type MultiNodeConsolidation struct {
	consolidation
	delay time.Duration
	// lastEmpty is what the last search that found nothing searched, or nil. A search the pass's generation budget
	// stopped found nothing only for lack of time, so it isn't recorded (timedOut).
	lastEmpty *emptySearch
	timedOut  bool
	// resume is where the last search the budget stopped was, or nil: the next search over the same candidates
	// continues from there.
	resume *searchResume
}

// searchResume is a binary search the generation budget stopped: the provider IDs of the candidates it searched
// (the first max+1, in order), its bounds, and the largest prefix it had found that consolidates (savedMid, or -1).
type searchResume struct {
	ids      []string
	min, max int
	savedMid int
}

// emptySearch is a search that found nothing: its candidates' provider IDs, sorted, the keys a change to them records, the cluster
// state version and epoch read before it, and when it ran.
type emptySearch struct {
	ids   []string
	keys  []state.Key
	at    uint64
	epoch uint64
	when  time.Time
}

func NewMultiNodeConsolidation(c consolidation, opts ...option.Function[MethodOptions]) *MultiNodeConsolidation {
	return &MultiNodeConsolidation{consolidation: c, delay: moveDelay(opts...)}
}

// unchanged reports whether candidates are the ones the last search that found nothing searched, and none of them, its
// queue membership or its NodePool changed since.
func (m *MultiNodeConsolidation) unchanged(candidates []*Candidate) bool {
	e := m.lastEmpty
	if e == nil || e.epoch != m.cluster.Epoch() || m.clock.Since(e.when) >= unchangedFor {
		return false
	}
	// The order of the candidates comes from what they are, so the same candidates, unchanged, sort the same.
	ids := lo.Map(candidates, func(c *Candidate, _ int) string { return NodeKey(c.StateNode) })
	slices.Sort(ids)
	if !slices.Equal(ids, e.ids) {
		return false
	}
	_, changed := m.cluster.ChangedSince(e.at, e.keys...)
	return !changed
}

func (m *MultiNodeConsolidation) searchKeys(candidates []*Candidate) []state.Key {
	var keys []state.Key
	for _, c := range candidates {
		id := NodeKey(c.StateNode)
		keys = append(keys, state.NodeKey(id), state.QueueKey(id), state.NodePoolSpecKey(c.NodePool.Name))
	}
	return keys
}

// newMove builds a multi-node consolidation move. It is rechecked for its sources, budget, limits, destinations, pods
// and Balanced score. A replacement of one of the sources' own instance types must cost less than that source, or
// deleting only the others would disrupt less (filterOutSameInstanceType); if no instance type is left, there is no
// move.
func (m *MultiNodeConsolidation) newMove(sources []*Candidate, launches []*Replacement, results pscheduling.Results) *Move {
	if len(launches) == 1 {
		replacement, err := filterOutSameInstanceType(launches[0], sources)
		if err != nil || len(replacement.InstanceTypeOptions) == 0 {
			return nil
		}
	}
	return NewMove(m, []Check{m.Sources(m.recheckFilter), m.Budget(), m.Limits(), m.Destinations(), m.Pods(), m.Balanced(false)}, sources, launches, results)
}

// maxMultiNodeSources is the most nodes a multi-node consolidation move deletes.
const maxMultiNodeSources = 100

// Generate returns at most one move: the largest prefix of the candidates, in order, that can be deleted or replaced
// together.
func (m *MultiNodeConsolidation) Generate(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]*Move, error) {
	if m.IsConsolidated() {
		return nil, nil
	}
	candidates = m.sortCandidates(ctx, candidates)

	// In order, filter out all candidates that would violate the budget.
	// Since multi-node consolidation relies on the ordering of
	// these candidates, and does computation in batches of these nodes by
	// simulateScheduling(nodes[0, n]), doing a binary search on n to find
	// the optimal consolidation command, this pre-filters out nodes that
	// would have violated the budget anyway, preserving the ordering
	// and only considering a number of nodes that can be disrupted.
	disruptableCandidates := make([]*Candidate, 0, len(candidates))
	constrainedByBudgets := false
	for _, candidate := range candidates {
		// If there's disruptions allowed for the candidate's nodepool,
		// add it to the list of candidates, and decrement the budget.
		if disruptionBudgetMapping[candidate.NodePool.Name] == 0 {
			constrainedByBudgets = true
			continue
		}
		// set constrainedByBudgets to true if any node was a candidate but was constrained by a budget
		disruptableCandidates = append(disruptableCandidates, candidate)
		disruptionBudgetMapping[candidate.NodePool.Name]--
	}

	// Only consider a maximum batch of maxMultiNodeSources NodeClaims to save on computation.
	// This could be further configurable in the future.
	maxParallel := lo.Clamp(len(disruptableCandidates), 0, maxMultiNodeSources)

	// The search is skipped when its candidates haven't changed since it last found nothing.
	if m.unchanged(disruptableCandidates) {
		count("multinode-skipped-unchanged")
		return nil, nil
	}
	ids := lo.Map(disruptableCandidates, func(c *Candidate, _ int) string { return NodeKey(c.StateNode) })
	slices.Sort(ids)
	search := &emptySearch{ids: ids,
		keys: m.searchKeys(disruptableCandidates), at: m.cluster.Version(), epoch: m.cluster.Epoch(), when: m.clock.Now()}
	m.lastEmpty = nil

	totals, err := m.totals(ctx)
	if err != nil {
		return nil, err
	}
	cmd, perPoolResults, err := m.firstNConsolidationOption(ctx, disruptableCandidates, maxParallel, totals)
	if err != nil {
		return nil, err
	}

	if cmd == nil {
		// if there are no candidates because of a budget, don't mark
		// as consolidated, as it's possible it should be consolidatable
		// the next time we try to disrupt.
		if !constrainedByBudgets {
			m.markConsolidated()
		}
		if !m.timedOut {
			m.lastEmpty = search
		}
		return nil, nil
	}

	// Emit balanced scoring events per NodePool
	if perPoolResults != nil {
		emitMultiNodeEvents(m.recorder, cmd, perPoolResults, true)
	}

	return []*Move{cmd}, nil
}

// firstNConsolidationOption looks at the first N NodeClaims to determine if they can all be consolidated at once. It
// binary-searches for the largest prefix of the candidates, of at least 2 and at most max+1 nodes, that consolidates
// and passes the Balanced score. A search the pass's generation budget stopped over the same candidates continues
// within its bounds, and falls back to the largest prefix it had found if nothing larger consolidates.
func (m *MultiNodeConsolidation) firstNConsolidationOption(ctx context.Context, candidates []*Candidate, max int, totals map[string]NodePoolTotals) (*Move, map[string]ScoreResult, error) {
	// we always operate on at least two NodeClaims at once, for single NodeClaims standard consolidation will find all solutions
	if len(candidates) < 2 {
		return nil, nil, nil
	}
	search := m.startSearch(ctx, candidates, max)
	m.timedOut = false
	simCtx, cancel := simulationContext(ctx)
	defer cancel()
	for search.min <= search.max {
		if outOfTime(ctx) {
			return m.stopSearch(ctx, search)
		}
		mid := (search.min + search.max) / 2
		// The simulation stops when the budget runs out, on real time.
		cmd, perPool, approved, err := m.tryPrefix(ctx, simCtx, candidates[0:mid+1], totals)
		if errors.Is(err, context.DeadlineExceeded) {
			return m.stopSearch(ctx, search)
		}
		if err != nil {
			return nil, nil, err
		}
		search.record(mid, cmd, perPool, approved)
	}
	// A resumed search that found nothing larger builds the largest prefix the stopped search had found.
	if search.best == nil && search.savedMid > 0 {
		cmd, perPool, approved, err := m.tryPrefix(ctx, simCtx, candidates[0:search.savedMid+1], totals)
		if errors.Is(err, context.DeadlineExceeded) {
			search.min, search.max = search.savedMid+1, search.savedMid
			return m.stopSearch(ctx, search)
		}
		if err != nil {
			return nil, nil, err
		}
		if approved {
			search.best, search.bestPerPool = cmd, perPool
		}
	}
	// If the search found no move and balanced scoring rejected at least one, emit the rejection once, for the last
	// (smallest failing) prefix, rather than at every step.
	if search.best == nil && search.rejectedPerPool != nil {
		emitMultiNodeEvents(m.recorder, search.rejected, search.rejectedPerPool, false)
	}
	return search.best, search.bestPerPool, nil
}

// prefixSearch is the state of the binary search over prefixes of the candidates: the provider IDs of the candidates
// it searches (the first max+1, in order), its bounds, the largest prefix found that consolidates (savedMid, or -1)
// and its move, and the last move the Balanced score rejected.
type prefixSearch struct {
	ids                          []string
	min, max, savedMid           int
	best, rejected               *Move
	bestPerPool, rejectedPerPool map[string]ScoreResult
}

// startSearch starts the search over candidates[:max+1], or resumes the one the generation budget stopped over the
// same candidates.
func (m *MultiNodeConsolidation) startSearch(ctx context.Context, candidates []*Candidate, max int) *prefixSearch {
	if len(candidates) <= max {
		max = len(candidates) - 1
	}
	search := &prefixSearch{ids: lo.Map(candidates[:max+1], func(c *Candidate, _ int) string { return NodeKey(c.StateNode) }),
		min: 1, max: max, savedMid: -1}
	if r := m.resume; r != nil && slices.Equal(r.ids, search.ids) {
		search.min, search.max, search.savedMid = r.min, r.max, r.savedMid
		log.FromContext(ctx).V(1).Info("resuming multi-node consolidation search where the generation budget stopped it", "min", search.min, "max", search.max)
	}
	m.resume = nil
	return search
}

// tryPrefix computes the move for a prefix of the candidates and scores it: it reports the move (nil if the prefix
// doesn't consolidate), its per-NodePool scores, and whether it is approved.
func (m *MultiNodeConsolidation) tryPrefix(ctx, simCtx context.Context, prefix []*Candidate, totals map[string]NodePoolTotals) (*Move, map[string]ScoreResult, bool, error) {
	cmd, err := m.computeConsolidation(simCtx, m.newMove, prefix...)
	// newMove already dropped a replacement that only makes sense as a delete (filterOutSameInstanceType).
	if err != nil || cmd == nil {
		return nil, nil, false, err
	}
	// Balanced pools may reject; other policies pass through.
	approved, perPool := approveBalanced(ctx, m.recorder, cmd, totals)
	return cmd, perPool, approved, nil
}

// record moves the search's bounds after trying the prefix [0, mid].
func (s *prefixSearch) record(mid int, cmd *Move, perPool map[string]ScoreResult, approved bool) {
	if cmd != nil && !approved {
		s.rejected, s.rejectedPerPool = cmd, perPool
	}
	if !approved {
		s.max = mid - 1
		return
	}
	// We can consolidate NodeClaims [0,mid]
	s.best, s.savedMid, s.min = cmd, mid, mid+1
	if perPool != nil {
		s.bestPerPool = perPool
	}
}

// stopSearch records where the pass's generation budget stopped the search, and returns the largest move found so
// far.
func (m *MultiNodeConsolidation) stopSearch(ctx context.Context, search *prefixSearch) (*Move, map[string]ScoreResult, error) {
	m.timedOut = true
	stop(ctx, m)
	m.resume = &searchResume{ids: search.ids, min: search.min, max: search.max, savedMid: search.savedMid}
	if search.best == nil {
		log.FromContext(ctx).V(1).Info("failed to find a multi-node consolidation before the generation budget ran out", "last_batch_size", (search.min+search.max)/2)
		return nil, nil, nil
	}
	log.FromContext(ctx).V(1).WithValues(search.best.LogValues()...).Info("stopping multi-node consolidation, the generation budget ran out, returning last valid command")
	return search.best, search.bestPerPool, nil
}

// filterOutSameInstanceType filters out instance types that are more expensive than the cheapest instance type that is being
// consolidated if the list of replacement instance types include one of the instance types that is being removed
//
// This handles the following potential consolidation result:
// NodeClaims=[t3a.2xlarge, t3a.2xlarge, t3a.small] -> 1 of t3a.small, t3a.xlarge, t3a.2xlarge
//
// In this case, we shouldn't perform this consolidation at all.  This is equivalent to just
// deleting the 2x t3a.xlarge NodeClaims.  This code will identify that t3a.small is in both lists and filter
// out any instance type that is the same or more expensive than the t3a.small
//
// For another scenario:
// NodeClaims=[t3a.2xlarge, t3a.2xlarge, t3a.small] -> 1 of t3a.nano, t3a.small, t3a.xlarge, t3a.2xlarge
//
// This code sees that t3a.small is the cheapest type in both lists and filters it and anything more expensive out
// leaving the valid consolidation:
// NodeClaims=[t3a.2xlarge, t3a.2xlarge, t3a.small] -> 1 of t3a.nano
func filterOutSameInstanceType(replacement *Replacement, consolidate []*Candidate) (*Replacement, error) {
	existingInstanceTypes := sets.New[string]()
	pricesByInstanceType := map[string]float64{}

	// get the price of the cheapest node that we currently are considering deleting indexed by instance type
	for _, c := range consolidate {
		existingInstanceTypes.Insert(c.instanceType.Name)
		if c.Price <= 0 {
			continue
		}
		existingPrice, ok := pricesByInstanceType[c.instanceType.Name]
		if !ok {
			existingPrice = math.MaxFloat64
		}
		if p := c.Price; p < existingPrice {
			pricesByInstanceType[c.instanceType.Name] = p
		}
	}

	maxPrice := math.MaxFloat64
	for _, it := range replacement.InstanceTypeOptions {
		// we are considering replacing multiple NodeClaims with a single NodeClaim of one of the same types, so the replacement
		// node must be cheaper than the price of the existing node, or we should just keep that one and do a
		// deletion only to reduce cluster disruption (fewer pods will re-schedule).
		if existingInstanceTypes.Has(it.Name) {
			if pricesByInstanceType[it.Name] < maxPrice {
				maxPrice = pricesByInstanceType[it.Name]
			}
		}
	}
	var err error
	replacement.NodeClaim, err = replacement.RemoveInstanceTypeOptionsByPriceAndMinValues(replacement.Requirements, maxPrice)
	if err != nil {
		return nil, fmt.Errorf("filtering instance types by price, %w", err)
	}
	return replacement, nil
}

func (m *MultiNodeConsolidation) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonUnderutilized
}

func (m *MultiNodeConsolidation) Class() string {
	return GracefulDisruptionClass
}

func (m *MultiNodeConsolidation) ConsolidationType() string {
	return MultiNodeConsolidationType.Name
}

func (m *MultiNodeConsolidation) Priority() Priority { return PriorityCost }

func (m *MultiNodeConsolidation) Delay() time.Duration { return m.delay }

// maxSources: a multi-node consolidation move deletes at most maxMultiNodeSources nodes (skipGeneration).
func (m *MultiNodeConsolidation) maxSources() int { return maxMultiNodeSources }
