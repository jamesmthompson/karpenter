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

// MultiNodeConsolidationTimeoutDuration is how long multi-node consolidation searches in each pass, by default. Today
// it runs only in a pass where no earlier method acted, with a minute to search. Here it runs in every pass, so its
// search is bounded like the joint generator's (2s): at 5,000 nodes one simulation of its binary search takes about
// half a second, so 2s allows about four of its at most seven halvings, and the search returns the largest move found
// so far. Below about 2,000 nodes the whole search fits.
const MultiNodeConsolidationTimeoutDuration = 2 * time.Second

// unchangedFor is how long multi-node consolidation skips a search whose candidates haven't changed since it last found
// nothing. Like ConsolidationState, it searches again at least this often, for changes it can't see (instance type
// availability, room on nodes that aren't candidates).
const unchangedFor = 5 * time.Minute

type MultiNodeConsolidation struct {
	consolidation
	delay      time.Duration
	timeBudget time.Duration
	// lastEmpty is what the last search that found nothing searched, or nil. A search that ran out of time found nothing
	// only for lack of time, so it isn't recorded (timedOut).
	lastEmpty *emptySearch
	timedOut  bool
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
	return &MultiNodeConsolidation{consolidation: c, delay: moveDelay(opts...),
		timeBudget: lo.FromPtrOr(option.Resolve(opts...).multiNodeBudget, MultiNodeConsolidationTimeoutDuration)}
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

// firstNConsolidationOption looks at the first N NodeClaims to determine if they can all be consolidated at once.  The
// NodeClaims are sorted by increasing disruption order which correlates to likelihood of being able to consolidate the node
func (m *MultiNodeConsolidation) firstNConsolidationOption(ctx context.Context, candidates []*Candidate, max int, totals map[string]NodePoolTotals) (*Move, map[string]ScoreResult, error) {
	// we always operate on at least two NodeClaims at once, for single NodeClaims standard consolidation will find all solutions
	if len(candidates) < 2 {
		return nil, nil, nil
	}
	min := 1
	if len(candidates) <= max {
		max = len(candidates) - 1
	}

	var lastSavedMove *Move
	var lastSavedPerPool map[string]ScoreResult
	// Defer rejection events until search completes to avoid log2(N) * pools
	// duplicate emissions.
	var lastRejectedCmd *Move
	var lastRejectedPerPool map[string]ScoreResult
	// Set a timeout
	m.timedOut = false
	timeoutCtx, cancel := context.WithTimeout(ctx, m.timeBudget)
	defer cancel()
	for min <= max {
		mid := (min + max) / 2
		candidatesToConsolidate := candidates[0 : mid+1]

		// Pass the timeout context to ensure sub-operations can be canceled
		cmd, err := m.computeConsolidation(timeoutCtx, m.newMove, candidatesToConsolidate...)
		// context deadline exceeded will return to the top of the loop and either return nothing or the last saved command
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				m.timedOut = true
				ConsolidationTimeoutsTotal.Inc(map[string]string{ConsolidationTypeLabel: m.ConsolidationType()})
				if lastSavedMove == nil {
					log.FromContext(ctx).V(1).Info("failed to find a multi-node consolidation after timeout", "last_batch_size", (min+max)/2)
					return nil, nil, nil
				}
				log.FromContext(ctx).V(1).WithValues(lastSavedMove.LogValues()...).Info("stopping multi-node consolidation after timeout, returning last valid command")
				return lastSavedMove, lastSavedPerPool, nil

			}
			return nil, nil, err
		}
		// newMove already dropped a replacement that only makes sense as a delete (filterOutSameInstanceType).
		validDecision := cmd != nil
		// Score the move: Balanced pools may reject; other policies pass through.
		if validDecision {
			if approved, perPool := approveBalanced(ctx, m.recorder, cmd, totals); !approved {
				validDecision = false
				lastRejectedCmd = cmd
				lastRejectedPerPool = perPool
			} else if perPool != nil {
				lastSavedPerPool = perPool
			}
		}
		if validDecision {
			// We can consolidate NodeClaims [0,mid]
			lastSavedMove = cmd
			min = mid + 1
		} else {
			max = mid - 1
		}
	}
	// If binary search found no valid command and balanced scoring rejected at
	// least one iteration, emit rejection metrics once using the final (smallest
	// failing window) results rather than at every iteration.
	if lastSavedMove == nil && lastRejectedPerPool != nil {
		emitMultiNodeEvents(m.recorder, lastRejectedCmd, lastRejectedPerPool, false)
	}
	return lastSavedMove, lastSavedPerPool, nil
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
