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
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// This file is the rule for what blocks a node's disruption: the do-not-disrupt annotation, on the node or on a pod,
// and a PodDisruptionBudget that allows no eviction of a pod now. Cluster state finds the blockers
// (state.ValidateNodeDisruptable and ValidatePodsDisruptable). This file says what each class of method makes of them
// (nodeBlocks, podsOf), which blocked pods a move plans room for (blockedRoom), which pods of deleting nodes every simulation finds room
// for (deletingPods), the check before step 2 that a drain
// with no deadline could empty its sources (evictable), the drain's stop on a do-not-disrupt pod (neverEmpties), and
// how moves under one PDB share what it allows (pdbDrains).

// PDBs returns the PodDisruptionBudgets' limits.
func (r *Reader) PDBs(ctx context.Context) (pdb.Limits, error) {
	limits, err := pdb.NewLimits(ctx, r.KubeClient)
	if err != nil {
		return nil, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
	}
	return limits, nil
}

// nodeBlocks is why sn's own state keeps it from being a candidate of class (state.ValidateNodeDisruptable), or nil.
// Repair is not discretionary: neither do-not-disrupt on the node nor a node that never initializes strands a broken
// node.
func nodeBlocks(class Class, sn *state.StateNode, clk clock.Clock) error {
	err := sn.ValidateNodeDisruptable(clk)
	if err != nil && class == Repair {
		err = state.IgnoreNodeUninitializedError(state.IgnoreNodeDoNotDisruptError(err))
	}
	return err
}

// podsOf returns the pods that would leave sn (state.ValidatePodsDisruptable), and why they keep it from being a
// candidate of class, or nil. A pod blocks with do-not-disrupt, or under a PDB that allows no disruption now:
//   - for a graceful method, any blocking pod keeps the node out;
//   - for an eventual method, blocking pods are allowed if the NodeClaim has a terminationGracePeriod, which bounds
//     the drain;
//   - for repair, they are allowed, and podBlockers says there are some: repair resolves its drain bound later
//     (HasPodBlockers).
func (r *Reader) podsOf(ctx context.Context, sn *state.StateNode, class Class, in *listing) (pods []*corev1.Pod, podBlockers bool, err error) {
	pods, err = sn.ValidatePodsDisruptable(ctx, r.KubeClient, in.pdbs, in.clock, r.recorder)
	if err == nil {
		return pods, false, nil
	}
	switch {
	case class == Repair:
		err = state.IgnorePodBlockEvictionError(err)
		return pods, err == nil, err
	case class == Eventual && sn.NodeClaim.Spec.TerminationGracePeriod != nil:
		err = state.IgnorePodBlockEvictionError(err)
	}
	return pods, false, err
}

// HasPodBlockers reports that a repair candidate's pods block eviction.
func (c *Candidate) HasPodBlockers() bool { return c.podBlockers }

// blockedRoom is which of its sources' reschedulable pods whose eviction is blocked now a move plans room for.
type blockedRoom int

const (
	// noBlocked: none. Karpenter doesn't know when they will be evicted, and room for them until then is waste.
	noBlocked blockedRoom = iota
	// recreatedBlocked: those a controller recreates. An eventual move's drain deletes them at its deadline, and they
	// need a home then. A Job's pod finishes on its own and a pod with no owner isn't recreated, so neither gets room.
	recreatedBlocked
	// allBlocked: every one. A repair move drains every pod.
	allBlocked
)

// blockedRoomFor is the blocked pods a method's moves plan room for, by its class.
func blockedRoomFor(c Class) blockedRoom {
	switch c {
	case Repair:
		return allBlocked
	case Eventual:
		return recreatedBlocked
	default:
		return noBlocked
	}
}

// recreatingControllers are the controllers that recreate a pod once it is deleted.
var recreatingControllers = []schema.GroupVersionKind{
	{Group: "apps", Version: "v1", Kind: "ReplicaSet"},
	{Group: "apps", Version: "v1", Kind: "StatefulSet"},
	{Version: "v1", Kind: "ReplicationController"},
}

// includes reports whether a move plans room for a blocked pod. It is the one rule for which of those pods a move
// plans room for, at planning and at each destinations check.
func (b blockedRoom) includes(p *corev1.Pod) bool {
	return b == allBlocked || (b == recreatedBlocked && podutils.IsControlledBy(p, recreatingControllers))
}

// plannedPods are the sources' pods a simulation plans room for: those whose eviction isn't blocked now, and the
// blocked ones room includes.
func (r *Reader) plannedPods(ctx context.Context, room blockedRoom, sources []*Candidate) ([]*corev1.Pod, error) {
	if room == allBlocked {
		return lo.FlatMap(sources, func(c *Candidate, _ int) []*corev1.Pod { return c.reschedulablePods }), nil
	}
	pdbs, err := r.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	return lo.FlatMap(sources, func(c *Candidate, _ int) []*corev1.Pod {
		return lo.Filter(c.reschedulablePods, func(p *corev1.Pod, _ int) bool {
			return pdbs.IsCurrentlyReschedulable(p, r.Clock, r.recorder) || room.includes(p)
		})
	}), nil
}

// roomsInFlight are, by node name, the blocked pods each move's sources were planned with room for, for the moves in
// flight that plan room for some.
func roomsInFlight(moves []*Move) map[string]blockedRoom {
	rooms := map[string]blockedRoom{}
	for _, m := range moves {
		room := m.simulationSettings().blocked
		if room == noBlocked {
			continue
		}
		for _, src := range m.ActiveSources() {
			rooms[src.Name()] = room
		}
	}
	return rooms
}

// deletingPods are the pods of the deleting nodes that a simulation, the provisioner's or a move's, finds room for:
// those that can be evicted now (CurrentlyReschedulablePods), as upstream, and on a deleting node rooms names, the
// blocked pods its move planned room for. So the room a move sized its launches for is kept for all its pods: other
// pending pods aren't counted onto it. It is the one rule for which pods of deleting nodes simulations count.
func deletingPods(ctx context.Context, c Clients, recorder events.Recorder, deleting state.StateNodes, rooms map[string]blockedRoom) ([]*corev1.Pod, error) {
	pods, err := deleting.CurrentlyReschedulablePods(ctx, c.KubeClient, c.Clock, recorder)
	if err != nil {
		return nil, fmt.Errorf("failed to get pods from deleting nodes, %w", err)
	}
	if len(rooms) == 0 {
		return pods, nil
	}
	names := lo.FilterMap(deleting, func(n *state.StateNode, _ int) (string, bool) {
		_, ok := rooms[n.Name()]
		return n.Name(), ok && n.Node != nil
	})
	if len(names) == 0 {
		return pods, nil
	}
	all, err := nodeutils.GetPods(ctx, c.KubeClient, names...)
	if err != nil {
		return nil, fmt.Errorf("failed to get pods from deleting sources, %w", err)
	}
	evictable := sets.New(lo.Map(pods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	return append(pods, lo.Filter(all, func(p *corev1.Pod, _ int) bool {
		return !evictable.Has(p.UID) && podutils.IsReschedulable(p) && rooms[p.Spec.NodeName].includes(p)
	})...), nil
}

// evictable fails, before step 2, when a move whose drain has no deadline couldn't empty a source now: a pod on it has
// do-not-disrupt, or a PodDisruptionBudget allows none of its evictions. The drain would wait for it with no deadline.
// The empty check calls it.
func evictable(ctx context.Context, r *Reader, m *Move) error {
	pdbs, err := r.PDBs(ctx)
	if err != nil {
		return err
	}
	for _, src := range m.ActiveSources() {
		if m.DrainBound(src) != nil {
			continue
		}
		sn := r.Node(src.Key())
		if sn == nil {
			continue
		}
		if _, err := sn.ValidatePodsDisruptable(ctx, r.KubeClient, pdbs, r.Clock, discardEvents{}); err != nil {
			return Fail("node %s can't be emptied now, %s", src.Name(), err)
		}
	}
	return nil
}

// neverEmpties stops a drain with no deadline when a pod with do-not-disrupt is on the source, since the source would
// never empty. A repair move doesn't honor the annotation.
func (s *Steps) neverEmpties(ctx context.Context, m *Move, node *corev1.Node, deadline *time.Time) error {
	if deadline != nil || m.Facts.Class == Repair {
		return nil
	}
	waiting, err := s.Terminator.WaitingPods(ctx, node, terminator.LeaveCriticalDaemonSets())
	if err != nil {
		return err
	}
	if po, ok := lo.Find(waiting, func(p *corev1.Pod) bool { return !podutils.IsDisruptable(p, s.Clock, discardEvents{}) }); ok {
		return &unrecoverable{fmt.Errorf("pod %s has the %q annotation, so node %s would never be empty", klog.KObj(po), v1.DoNotDisruptAnnotationKey, node.Name)}
	}
	return nil
}

// DrainHold is the longest a move whose drain ended keeps the next move under a PodDisruptionBudget waiting for the PDB
// to allow a disruption again (pdbDrains): time for its evicted pods' replacements to become Ready.
const DrainHold = 2 * time.Minute

// pdbDrains are, in one executor, the moves admitted to step 2 that evict pods under a PodDisruptionBudget, by ID,
// until their drain ends and the PDBs allow a disruption again. version counts their admissions. The executor's lock
// guards both.
//
// Moves under one PDB drain together up to what it allows now, and a move waits only where waiting can help. For each
// PDB over the pods a move evicts:
//   - While other admitted moves still have pods under it to evict, those pods and the move's must be no more than the
//     PDB allows: a PDB that allows 1 lets one move drain at a time.
//   - Once they have none left, but one of them drained under it, the move waits until the PDB allows a disruption
//     again, for at most DrainHold: the evicted pods' replacements aren't Ready yet, and the move's checks before step
//     2 would find the PDB allowing none. The evicted pods count only through what the PDB's status allows, not again
//     here.
//   - A move alone under it is admitted whatever it allows; its checks before step 2 judge it.
//   - A PDB that never allows an eviction (maxUnavailable 0, minAvailable 100%) is left out, and so is a PDB that
//     allows none now over the pods of a source whose drain has a deadline (DrainBound): the drain deletes what it
//     couldn't evict at the deadline, so waiting only delays that. These pods don't count against other moves either.
//
// A move holds the PDBs it evicts under from its checks before step 2 through the drain, as it holds the NodePools
// whose limits it rechecks from its checks before step 1 through step 1. A move that waits is not stopped; the steps
// poll again. A graceful move waits no longer than the wait for its launches allows, from its creation, and then stops
// (waitOrDrain); an eventual or repair move waits as long as the drains it waits on.
type pdbDrains struct {
	e        *Executor
	draining map[uuid.UUID]*drainHolder
	version  uint64
}

// drainHolder is a move admitted to step 2 that evicts pods under PodDisruptionBudgets.
type drainHolder struct {
	// pods are the move's pods each PDB it waits on selects, by the PDB's namespace/name.
	pods map[string][]*corev1.Pod
	// ended is when the move's drain ended (ended); zero while it drains.
	ended time.Time
}

func newPDBDrains(e *Executor) any {
	return &pdbDrains{e: e, draining: map[uuid.UUID]*drainHolder{}}
}

// admit decides whether m can start its drain (the rule above). It admits a move already admitted, one that evicts
// nothing, and one with no PDB to wait on over the pods it evicts.
func (d *pdbDrains) admit(ctx context.Context, m *Move, s Step) (admission, error) {
	if s != Step2 {
		return nil, nil
	}
	var admitted bool
	d.e.withLock(func() { _, admitted = d.draining[m.ID] })
	if admitted || len(m.Of(UnbindPod)) == 0 {
		return nil, nil
	}
	// The PDBs and pods are read outside the lock, since reading them can call the API server.
	limits, err := d.e.base.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	allowed := lo.MapKeys(limits.DisruptionsAllowed(), func(_ int32, k client.ObjectKey) string { return k.String() })
	blocking := limits.FullyBlocking()
	deadline := sets.New(lo.FilterMap(m.ActiveSources(), func(c *Candidate, _ int) (string, bool) { return c.Key(), m.DrainBound(c) != nil })...)
	own := map[string][]*corev1.Pod{}
	for _, a := range m.Of(UnbindPod) {
		for _, k := range limits.Matching([]*corev1.Pod{a.Pod}) {
			if blocking.Has(k) || (allowed[k.String()] == 0 && deadline.Has(a.Node)) {
				continue
			}
			own[k.String()] = append(own[k.String()], a.Pod)
		}
	}
	if len(own) == 0 {
		return nil, nil
	}
	now := d.e.steps.Clock.Now()
	others := map[string][]*drainHolder{}
	var version uint64
	d.e.withLock(func() {
		for id, h := range d.draining {
			if !h.ended.IsZero() {
				// A move whose drain ended matters under a PDB until the PDB allows a disruption again, or the hold is over.
				for k := range h.pods {
					if a, ok := allowed[k]; !ok || a > 0 || now.Sub(h.ended) >= DrainHold {
						delete(h.pods, k)
					}
				}
				if len(h.pods) == 0 {
					delete(d.draining, id)
					continue
				}
			}
			for k := range own {
				if _, ok := h.pods[k]; ok {
					others[k] = append(others[k], h)
				}
			}
		}
		version = d.version
	})
	for k, pods := range own {
		hs := others[k]
		if len(hs) == 0 {
			continue
		}
		left := 0
		for _, h := range hs {
			if h.ended.IsZero() {
				n, err := d.notEvicted(ctx, h.pods[k])
				if err != nil {
					return nil, err
				}
				left += n
			}
		}
		need := 1
		if left > 0 {
			need = left + len(pods)
		}
		if int(allowed[k]) < need {
			return refused, nil
		}
	}
	return func() (bool, func()) {
		// Another move admitted meanwhile isn't in the counts: poll again.
		if d.version != version {
			return false, nil
		}
		return true, func() {
			d.draining[m.ID] = &drainHolder{pods: own}
			d.version++
		}
	}, nil
}

// notEvicted is how many of pods are still there and not terminating: a drain still has to evict them.
func (d *pdbDrains) notEvicted(ctx context.Context, pods []*corev1.Pod) (int, error) {
	n := 0
	for _, p := range pods {
		got := &corev1.Pod{}
		if err := d.e.base.KubeClient.Get(ctx, client.ObjectKeyFromObject(p), got); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return 0, err
		}
		if got.UID == p.UID && got.DeletionTimestamp.IsZero() {
			n++
		}
	}
	return n, nil
}

// ended records that m's drain ended, or that m stopped. A move whose drain never started evicted nothing and stops
// mattering under its PDBs at once; one whose drain started matters while a PDB allows no disruption (admit).
func (d *pdbDrains) ended(m *Move, s Step) {
	if s != Step2 {
		return
	}
	h := d.draining[m.ID]
	switch {
	case h == nil || !h.ended.IsZero():
	case m.progress.drainStart.IsZero():
		delete(d.draining, m.ID)
	default:
		h.ended = d.e.steps.Clock.Now()
	}
}
