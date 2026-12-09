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
	"fmt"
	"strings"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
)

// placementRecord is where a simulation for a move placed the move's pods, kept so that the next destinations check
// can replay it rather than simulate (scheduling.Record).
//
// A replay tries again, against the cluster as it is then, every recorded pod on an existing node, and the recorded
// pods on the new NodeClaims that hold a move's pod. The other pods the simulation would place now (new pending pods,
// pods from newly deleting nodes, and recorded pods left unplaced or on other new NodeClaims) aren't replayed: they
// compete, and each counts against the room of every destination it could go to (scheduling.ReplayPlacements).
// Replaying the pending pods the record placed elsewhere, rather than counting them against every destination,
// keeps a record whose every placement still holds: with a few hundred pending pods, counting each against every
// destination made every replay fail. A replay that places
// every replayed pod where it was recorded passes the destinations check without a simulation. One that doesn't, or
// can't decide, never fails the move: the check then simulates, as it would have without a record.
type placementRecord struct {
	*scheduling.Record
	// pods are the pods the simulation placed or failed to place.
	pods sets.Set[types.UID]
	// nodes are the existing nodes it placed any pod on, and claims the new NodeClaims (by hostname placeholder) it
	// placed a move's pod on.
	nodes, claims sets.Set[string]
	// launchOf is the move's launch (an index into Move.Launches) each new NodeClaim in claims stands for, where it is
	// known: the planning simulation's NodeClaims are the launches, and a check's simulation pairs its NodeClaims with
	// them (matchLaunches).
	launchOf map[string]int
}

// newPlacementRecord is the record of a simulation for a move whose pods are moving, or nil if it recorded nothing.
func newPlacementRecord(results scheduling.Results, moving sets.Set[types.UID]) *placementRecord {
	if results.Recorded == nil {
		return nil
	}
	r := &placementRecord{Record: results.Recorded, pods: sets.New[types.UID](), nodes: sets.New[string](), claims: sets.New[string]()}
	for _, p := range r.Placements {
		r.pods.Insert(p.Pod.UID)
		if p.Node != "" {
			r.nodes.Insert(p.Node)
		} else if moving.Has(p.Pod.UID) {
			r.claims.Insert(p.NodeClaim)
		}
	}
	for p := range results.PodErrors {
		r.pods.Insert(p.UID)
	}
	return r
}

// replayed reports whether a replay tries the placement again: one on an existing node, or on a new NodeClaim that holds
// a move's pod.
func (r *placementRecord) replayed(p scheduling.Placement) bool {
	return r.nodes.Has(p.Node) || r.claims.Has(p.NodeClaim)
}

// replayInput is what a replay simulates (simulateScheduling with SimulationOptions.Replay): the replayed pods, as they
// are now, where they were recorded, and the pods that compete with them. destinationsOnly is false for shadow mode's
// check, which places the competing pods as any simulation does, against every node.
type replayInput struct {
	record           *placementRecord
	destinationsOnly bool
	// With destinationsOnly, Reader.Simulate sets destination, which returns the record of a destination by name, or
	// nil if it is gone, marked for deletion or a source (scheduling.ReplayOnDestinations).
	destination func(name string) *state.StateNode
}

// prepare returns the pods to simulate and the scheduler option that replays them, from the pods a simulation would
// place now and the sources' pods among them, or why the record can't be replayed.
//
// The pods now on the sources must be a subset of the ones the record replays: a recorded pod that left isn't
// replayed, and a pod on a source that the record doesn't replay (it wasn't simulated, or the record left it unplaced
// or placed it where it doesn't replay, as for a pending pod that bound to a source during the wait) forces a full
// simulation, which places it or fails the move.
func (in *replayInput) prepare(pods, sourcePods []*corev1.Pod) ([]*corev1.Pod, scheduling.Options, string) {
	r := in.record
	if r.Unreplayable != "" {
		return nil, nil, "unreplayable: " + r.Unreplayable
	}
	now := lo.SliceToMap(pods, func(p *corev1.Pod) (types.UID, *corev1.Pod) { return p.UID, p })
	var placements []scheduling.Placement
	replayed := sets.New[types.UID]()
	for _, p := range r.Placements {
		current, ok := now[p.Pod.UID]
		if !ok || !r.replayed(p) {
			continue
		}
		p.Pod = current
		placements = append(placements, p)
		replayed.Insert(p.Pod.UID)
	}
	if p, ok := lo.Find(sourcePods, func(p *corev1.Pod) bool { return !replayed.Has(p.UID) }); ok {
		return nil, nil, fmt.Sprintf("new source pod: %s isn't replayed", klog.KObj(p))
	}
	if !in.destinationsOnly {
		return pods, scheduling.ReplayPlacements(placements), ""
	}
	competing := lo.Reject(pods, func(p *corev1.Pod, _ int) bool { return replayed.Has(p.UID) })
	pods = lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return replayed.Has(p.UID) })
	var destinations []*state.StateNode
	for name := range sets.New(lo.FilterMap(placements, func(p scheduling.Placement, _ int) (string, bool) { return p.Node, p.Node != "" })...) {
		if n := in.destination(name); n != nil {
			destinations = append(destinations, n)
		}
	}
	return pods, scheduling.ReplayOnDestinations(placements, destinations, competing), ""
}

// replayFailure says why a replay's results don't keep the record, or is "": it couldn't decide, or a replayed pod no
// longer fits where it was recorded.
func replayFailure(results scheduling.Results, record *placementRecord) string {
	if results.Undecided != "" {
		return results.Undecided
	}
	replayed := sets.New(lo.FilterMap(record.Placements, func(p scheduling.Placement, _ int) (types.UID, bool) { return p.Pod.UID, record.replayed(p) })...)
	for p, err := range results.PodErrors {
		if replayed.Has(p.UID) {
			return fmt.Sprintf("pod no longer fits: %s, %s", klog.KObj(p), err)
		}
	}
	return ""
}

// reasonKind is the first part of a fallback reason, before ":", for counting.
func reasonKind(why string) string {
	kind, _, _ := strings.Cut(why, ":")
	return kind
}

// recordPlanning keeps the record of the planning simulation a move was made from (results), so that the move's first
// destinations check can replay it rather than simulate. It returns the move.
func recordPlanning(m *Move, results scheduling.Results) *Move {
	if m == nil {
		return nil
	}
	moving := m.PendingPods()
	for _, c := range m.Sources() {
		for _, p := range c.ReschedulablePods() {
			moving.Insert(p.UID)
		}
	}
	// The planning simulation's new NodeClaims are the move's launches, in order.
	launchOf := map[string]int{}
	if len(results.NewNodeClaims) == len(m.Launches()) {
		for i, nc := range results.NewNodeClaims {
			launchOf[nc.Hostname()] = i
		}
	}
	m.setPlacementRecord(newPlacementRecord(results, moving).withLaunches(launchOf))
	return m
}

// withLaunches is the record with launchOf as its pairing of new NodeClaims with the move's launches.
func (r *placementRecord) withLaunches(launchOf map[string]int) *placementRecord {
	if r != nil {
		r.launchOf = launchOf
	}
	return r
}

// onNodes is the record with each placement on a NodeClaim the move launched moved to the node that NodeClaim became,
// for the destinations check before step 2, when the launches are nodes. It says why it can't be, or is "": there is
// no record, it can't be replayed, or a placement is on a new NodeClaim that isn't one of the move's launches, or whose
// launch has no node yet.
func (r *placementRecord) onNodes(m *Move, s *Reader) (*placementRecord, string) {
	switch {
	case r == nil:
		return nil, "no record"
	case r.Unreplayable != "":
		return nil, "unreplayable: " + r.Unreplayable
	}
	launches := m.Launches()
	out := &placementRecord{Record: &scheduling.Record{}, pods: r.pods, nodes: sets.New[string](), claims: sets.New[string]()}
	for _, p := range r.Placements {
		if p.Node == "" && r.claims.Has(p.NodeClaim) {
			i, ok := r.launchOf[p.NodeClaim]
			if !ok || i >= len(launches) {
				return nil, fmt.Sprintf("unpaired: pod %s is on a new NodeClaim the move doesn't launch", klog.KObj(p.Pod))
			}
			n := s.ch.cluster.NodeByNodeClaim(launches[i].Name)
			if n == nil || n.Node == nil {
				return nil, fmt.Sprintf("no node: replacement %s has no node", launches[i].Name)
			}
			p.Node, p.NodeClaim, p.NodePool = n.Name(), "", ""
		}
		if p.Node != "" {
			out.nodes.Insert(p.Node)
		}
		out.Placements = append(out.Placements, p)
	}
	return out, ""
}
