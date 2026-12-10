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

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
)

// This file is the rule for replacing a node of a static NodePool, the one place it is written. Static drift and
// repair both call it: a static NodePool isn't reactively scheduled, so a replacement is the bare NodePool template,
// launched first while the NodePool has room under its node limit; otherwise, with terminate-first, the node is deleted
// first and static provisioning refills the NodePool.

// CheckStatic is the name of the static replacement rule's check.
const CheckStatic = "static"

const (
	staticReservationsFullReason = "static NodePool's capacity reservations are full and cannot stage a replacement"
	staticAtLimitReason          = "static NodePool is at its node limit and cannot stage a replacement"
)

// staticDecision is what to do with one candidate of a static NodePool.
type staticDecision int

const (
	// staticReplace launches a replacement first.
	staticReplace staticDecision = iota
	// staticTerminateFirst deletes the candidate first; static provisioning refills the NodePool.
	staticTerminateFirst
	// staticBlocked can do neither; the candidate gets a Blocked event.
	staticBlocked
	// staticNone does nothing with the candidate now: the NodePool has no more room this pass.
	staticNone
)

// staticPool is what the static replacement rule reads about a NodePool: its replacement's template, whether it is
// scaling down, whether every reservation it could launch into is full (and the ones still offered), its room under its
// node limit, and the terminate-first feature gate of the caller (TerminateFirstDrift or TerminateFirstRepair).
type staticPool struct {
	np               *v1.NodePool
	template         *scheduling.NodeClaimTemplate
	gate             bool
	scalingDown      bool
	reservationsFull bool
	offered          sets.Set[string]
	room             int64
}

// readStaticPool reads np for the static replacement rule. Reservations are read only with the gate on, since without
// terminate-first there's nothing to do but replace first, and not while the NodePool scales down.
func readStaticPool(ctx context.Context, cp cloudprovider.CloudProvider, cluster *state.Cluster, np *v1.NodePool, gate bool) (*staticPool, error) {
	p := &staticPool{np: np, template: scheduling.NewNodeClaimTemplate(np), gate: gate, scalingDown: staticScalingDown(cluster, np),
		room: provisioning.StaticRoom(np, cluster.NodePoolState.UsedNodeCount(np.Name))}
	if p.scalingDown || !gate {
		return p, nil
	}
	full, offered, err := staticReservations(ctx, cp, np, p.template)
	if err != nil {
		return nil, err
	}
	p.reservationsFull, p.offered = full, offered
	return p, nil
}

// staticScalingDown reports whether a static NodePool has more nodes than its replicas: a replacement would be surplus
// the scale-down deletes, so its nodes aren't replaced until the scale-down completes. A move's replacement doesn't
// count as surplus once it starts: step 1 marks its source deleting as it creates the replacement, and deleting nodes
// don't count.
func staticScalingDown(cluster *state.Cluster, np *v1.NodePool) bool {
	active, _, pendingDisruption := cluster.NodePoolState.GetNodeCount(np.Name)
	return int64(active+pendingDisruption) > lo.FromPtr(np.Spec.Replicas)
}

// staticCheck: each static NodePool the move removes nodes from is not scaling down (staticScalingDown), and, for a
// terminate-first move, static provisioning can still refill it (staticRefillable): the rules the static replacement
// rule applied at generation, with the NodePool as it is now.
func staticCheck() planner.Check {
	return planner.Check{Name: CheckStatic, Run: func(ctx context.Context, r *planner.Reader, m *planner.Move) error {
		for _, name := range lo.Uniq(lo.FilterMap(m.Sources(), func(c *planner.Candidate, _ int) (string, bool) {
			return c.NodePool.Name, c.OwnedByStaticNodePool()
		})) {
			np, err := r.NodePool(ctx, name)
			if err != nil {
				return err
			}
			if np == nil {
				return planner.Fail("NodePool %s was deleted", name)
			}
			if staticScalingDown(r.Cluster, np) {
				return planner.Fail("static NodePool %s is scaling down", name)
			}
			if m.TerminateFirst != "" && !staticRefillable(np) {
				return planner.Fail("static NodePool %s can't be refilled: it is not ready or is deleting", name)
			}
		}
		return nil
	}}
}

// staticRefillable reports whether static provisioning can refill np: it refuses NotReady or deleting NodePools, so
// terminating first there would strand the workload with no replacement.
func staticRefillable(np *v1.NodePool) bool {
	return np.StatusConditions(status.WithObservedOnly()).Root().IsTrue() && np.DeletionTimestamp.IsZero()
}

// holdsSlot reports whether deleting c frees a reservation slot its refill can launch into.
func (p *staticPool) holdsSlot(c *planner.Candidate) bool {
	return holdsOfferedReservation(c.CapacityType(), c.Labels()[cloudprovider.ReservationIDLabel], p.offered)
}

// decide is the static replacement rule for candidate c, the replacing-th of the NodePool's candidates this pass:
//   - while the NodePool scales down, nothing;
//   - with every reservation full, only a candidate holding an offered slot can terminate first (it frees the slot its
//     refill uses), if the gate is on and the NodePool can be refilled; any other is blocked;
//   - at its node limit, terminate first under the same conditions, or blocked;
//   - otherwise replace first, as many as the NodePool has room for.
//
// It returns the terminate-first reason, or the Blocked event's text.
func (p *staticPool) decide(c *planner.Candidate, replacing int64) (staticDecision, planner.TerminateFirstReason, string) {
	terminateFirst := p.gate && staticRefillable(p.np)
	switch {
	case p.scalingDown:
		return staticNone, "", ""
	case p.reservationsFull:
		if terminateFirst && p.holdsSlot(c) {
			return staticTerminateFirst, planner.TerminateFirstNoReservedCapacity, ""
		}
		return staticBlocked, "", staticReservationsFullReason
	case p.room == 0:
		if terminateFirst {
			return staticTerminateFirst, planner.TerminateFirstStaticAtLimit, ""
		}
		return staticBlocked, "", staticAtLimitReason
	case replacing >= p.room:
		return staticNone, "", ""
	default:
		return staticReplace, "", ""
	}
}

// staticMove is the move decide chooses for c, the replacing-th of the NodePool's candidates this pass, or nil, having
// published why if c is blocked.
func (p *staticPool) staticMove(pl *planner.Plan, c *planner.Candidate, replacing int64) *planner.Move {
	decision, reason, blocked := p.decide(c, replacing)
	switch decision {
	case staticReplace, staticTerminateFirst:
		return planner.ReplaceFromTemplate(c, &scheduling.NodeClaim{NodeClaimTemplate: *p.template}, reason)
	case staticBlocked:
		pl.Blocked(c, blocked)
	}
	return nil
}
