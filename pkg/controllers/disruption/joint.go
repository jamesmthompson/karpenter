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
	"sort"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
)

// JointConsolidationType labels joint moves' metrics and events.
const JointConsolidationType = "joint"

// jointScope is the NodePools a joint move's Balanced score is judged in, at generation and in its balanced check: every
// NodePool it deletes from, whatever its consolidation policy, as the paper's stage 3 does.
const jointScope = EveryPool

// Joint generates joint moves. Provisioning acts first: each batch's provisioning move launches its NodeClaims at once,
// as today. A joint move then cancels one of those NodeClaims while it is still in flight (not initialized, no pods
// bound), deletes underutilized nodes with it, and launches one node for the NodeClaim's pending pods together with
// the deleted nodes' pods. Cancelling the in-flight NodeClaim evicts nothing.
//
// For a set of sources, one in-flight NodeClaim and some underutilized nodes, it runs the consolidation simulation,
// which places the sources' pods together with the pending pods. A joint move's savings are the consolidation formula,
// Move.Savings: the sources' price minus the new nodes' price. The in-flight NodeClaim's price is what its provisioning
// move spent, and cancelling it recovers that.
type Joint struct {
	consolidation
	// resumeAt is the in-flight NodeClaim the pass's generation budget stopped the search at, or "".
	resumeAt   string
	maxSources int
	// readyAllowance is how much later than an in-flight NodeClaim the joint move's new node may be ready
	// (ReadyNoLater).
	readyAllowance time.Duration
}

func NewJoint(c consolidation, opts ...option.Function[MethodOptions]) *Joint {
	o := option.Resolve(opts...)
	return &Joint{consolidation: c, maxSources: lo.FromPtrOr(o.maxJointSources, 8),
		readyAllowance: lo.FromPtrOr(o.jointReadyAllowance, DefaultJointReadyAllowance)}
}

// ShouldDisrupt accepts the nodes consolidation accepts: underutilized, consolidatable, in a NodePool that allows it.
// Joint publishes no events for the nodes it rejects; consolidation already reports them.
func (j *Joint) ShouldDisrupt(ctx context.Context, c *Candidate) bool { return j.recheckFilter(ctx, c) }

func (j *Joint) Reason() v1.DisruptionReason { return v1.DisruptionReasonUnderutilized }

func (j *Joint) Class() string { return GracefulDisruptionClass }

func (j *Joint) ConsolidationType() string { return JointConsolidationType }

func (j *Joint) Priority() Priority { return PriorityCost }

// Delay is 0: a joint move is checked at once, because the NodeClaim it cancels is on its way and its pods bind as soon
// as it is ready.
func (j *Joint) Delay() time.Duration { return 0 }

// newMove builds a joint move. It is rechecked for its sources (the in-flight NodeClaim is still in flight with no pods
// bound), budget, limits, pending pods (still pending), destinations, pods and Balanced score, in every NodePool.
func (j *Joint) newMove(sources []*Candidate, launches []*Replacement, results pscheduling.Results) *Move {
	return NewMove(j, []Check{j.Sources(j.recheckFilter), j.Budget(), j.Limits(), j.Pending(), j.ReadyNoLater(j.readyAllowance),
		j.Destinations(), j.Pods(), j.Balanced(jointScope)}, sources, launches, results)
}

// Generate tries, for each in-flight NodeClaim, the candidates one at a time and then the first 2, 4, 8, ... together,
// up to maxSources nodes, as long as the budget covers them and the pass's generation budget lasts. The moves it returns overlap;
// the executor starts the best and defers the rest.
func (j *Joint) Generate(ctx context.Context, budgets BudgetsLeft, candidates ...*Candidate) ([]*Move, error) {
	inFlight, err := j.Reader().InFlight(ctx)
	if err != nil {
		return nil, err
	}
	// An in-flight NodeClaim the ready-no-later check would refuse to cancel is not searched.
	now := j.clock.Now()
	inFlight = lo.Filter(inFlight, func(c *Candidate, _ int) bool {
		return readyNoLater(c.NodeClaim.CreationTimestamp.Time, now, j.readyAllowance)
	})
	if len(inFlight) == 0 || len(candidates) == 0 {
		return nil, nil
	}
	sort.SliceStable(inFlight, func(a, b int) bool { return inFlight[a].NodeClaim.Name < inFlight[b].NodeClaim.Name })
	// Resume at the in-flight NodeClaim the pass's generation budget stopped the last search at.
	if k := lo.IndexOf(lo.Map(inFlight, func(c *Candidate, _ int) string { return c.NodeClaim.Name }), j.resumeAt); k > 0 {
		inFlight = append(inFlight[k:len(inFlight):len(inFlight)], inFlight[:k]...)
	}
	j.resumeAt = ""
	candidates = j.sortCandidates(ctx, candidates)
	var out []*Move
	for _, n := range inFlight {
		for _, set := range sourceSets(candidates, j.maxSources-1) {
			if err := budgets.Covers(set, j.Reason()); err != nil {
				continue
			}
			if outOfTime(ctx) {
				stop(ctx, j)
				j.resumeAt = n.NodeClaim.Name
				log.FromContext(ctx).V(1).Info("stopping joint move search, the generation budget ran out", "moves", len(out))
				return out, nil
			}
			m, err := j.evaluate(ctx, append([]*Candidate{n}, set...))
			if err != nil {
				if r := (*rejection)(nil); errors.As(err, &r) {
					log.FromContext(ctx).V(1).Info("not a joint move", "sources", lo.Map(append([]*Candidate{n}, set...), func(c *Candidate, _ int) string { return c.Name() }), "reason", r.reason)
					continue
				}
				return out, err
			}
			out = append(out, m)
		}
	}
	return out, nil
}

// sourceSets are the sets of existing sources to try: each candidate alone, then the first 2, 4, 8, ... candidates,
// up to max.
func sourceSets(sources []*Candidate, max int) [][]*Candidate {
	if max < 1 {
		return nil
	}
	var out [][]*Candidate
	for _, c := range sources {
		out = append(out, []*Candidate{c})
	}
	for n := 2; n <= lo.Min([]int{max, len(sources)}); n *= 2 {
		out = append(out, sources[:n])
	}
	return out
}

type rejection struct{ reason string }

func (r *rejection) Error() string { return r.reason }
func reject(format string, a ...any) error {
	return &rejection{reason: fmt.Sprintf(format, a...)}
}

// evaluate simulates deleting sources, the in-flight NodeClaim first, and returns the joint move, or a rejection.
func (j *Joint) evaluate(ctx context.Context, sources []*Candidate) (*Move, error) {
	results, err := j.planningReader().Simulate(ctx, nil,
		[]pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{Record: true}, sources...)
	if err != nil {
		return nil, reject("simulation failed, %s", err)
	}
	if !results.AllNonPendingPodsScheduled() {
		return nil, reject("the sources' pods don't all fit: %s", results.NonPendingPodSchedulingErrors())
	}
	// Every new node takes some of the deleted nodes' pods. A new node for pending pods alone is the provisioner's to
	// launch: the move would only swap one in-flight NodeClaim for another.
	sourcePods := sets.New[types.UID]()
	for _, c := range sources {
		for _, p := range c.ReschedulablePods() {
			sourcePods.Insert(p.UID)
		}
	}
	if len(results.NewNodeClaims) == 0 {
		return nil, reject("the pods fit on existing nodes; that is consolidation")
	}
	pending := sets.New[types.UID]()
	for _, nc := range results.NewNodeClaims {
		if !lo.SomeBy(nc.Pods, func(p *corev1.Pod) bool { return sourcePods.Has(p.UID) }) {
			return nil, reject("a new node would hold only pending pods")
		}
		for _, p := range nc.Pods {
			if p.Spec.NodeName == "" {
				pending.Insert(p.UID)
			}
		}
	}
	if pending.Len() == 0 {
		return nil, reject("the new nodes take no pending pod; that is consolidation")
	}
	// The savings before capping decide the cap; the move built after it saves what its capped launches cost.
	if savings := j.newMove(sources, replacementsFromNodeClaims(results.NewNodeClaims...), results).Savings(); savings <= 0 {
		return nil, reject("saves %.4f/h", savings)
	} else if err := capInstanceTypes(results.NewNodeClaims, savings); err != nil {
		return nil, reject("%s", err)
	}
	m := j.newMove(sources, replacementsFromNodeClaims(results.NewNodeClaims...), results)
	// The move also binds the pending pods its new nodes take, and keeps the simulation's record for its first
	// destinations check.
	m.Actions = append(m.Actions, BindActions(results, func(p *corev1.Pod) bool { return pending.Has(p.UID) })...)
	recordPlanning(m, results)
	if m.Savings() <= 0 {
		return nil, reject("saves %.4f/h after capping instance types", m.Savings())
	}
	// The score reads the totals of the NodePools the move deletes from, and only those.
	totals, err := j.Reader().Totals(ctx, jointScope, lo.Keys(poolShares(m.Sources()))...)
	if err != nil {
		return nil, err
	}
	if err := launchesWithinLimits(ctx, j.planningReader(), m); isCheckFailure(err) {
		return nil, reject("%s", err)
	}
	approved, scores, lowest := BalancedVerdict(m.Savings(), m.Sources(), totals, jointScope)
	m.Score = lowest
	if !approved {
		pool, _ := lo.FindKeyBy(scores, func(_ string, r ScoreResult) bool { return !r.Approved() })
		r := scores[pool]
		return nil, reject("NodePool %s scores %.3f, below the Balanced threshold %.3f", pool, r.Score(), r.Threshold())
	}
	return m, nil
}

// capInstanceTypes keeps the savings guarantee when a new node launches at a price other than its cheapest option. It
// splits the savings evenly among the move's new NodeClaims and drops each one's instance types whose worst launch
// price is not below its cheapest price plus its share. Whatever instance types launch, the move then costs less than
// its sources.
func capInstanceTypes(ncs []*pscheduling.NodeClaim, savings float64) error {
	share := savings / float64(lo.Max([]int{len(ncs), 1}))
	for i, nc := range ncs {
		capped, err := nc.RemoveInstanceTypeOptionsByPriceAndMinValues(nc.Requirements, LaunchPrice(nc)+share)
		if err != nil {
			return fmt.Errorf("capping instance types, %w", err)
		}
		if len(capped.InstanceTypeOptions) == 0 {
			return fmt.Errorf("no instance type launches within the savings")
		}
		ncs[i] = capped
	}
	return nil
}
