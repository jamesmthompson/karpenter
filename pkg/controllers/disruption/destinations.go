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
	"maps"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// Destinations: the move's pods still have somewhere to go. It runs the scheduling simulation every method plans
// with, against the cluster as it is now (its nodes, pending pods and PDBs), for the move's current sources: their pods
// compete for capacity with pending pods and with pods on other deleting nodes, and topology spread, affinity, PDBs and
// DRA are handled as everywhere else. But it judges only the move's own pods (the sources' pods and the pending pods it
// binds). They must all be placed, on initialized nodes or on no more new nodes than the move launches. New nodes that
// hold only other pods are another move's business, so an unrelated pending pod that needs its own node doesn't stop
// the move. As today's validation, a single replacement's instance types must still fit. Unlike today's validation, it
// doesn't fail a move whose pods now fit with no new node: that is a question of a cheaper move, which the checks leave
// to the next planning simulation, as they do a cheaper replacement.
//
// It keeps one thing between steps: where the last simulation for the move placed its pods (placementRecord). Before
// a step it first replays that record against the cluster as it is now, trying each recorded pod only where it was
// placed, through the scheduler's own checks. If every pod still fits there, and the replay is judged as a simulation
// is, the check passes without simulating. Otherwise, or if the record can't be replayed, it simulates as above and
// keeps the new simulation's record. A replay never fails the move: only a simulation does.
//
// Before each step, the existing nodes that step's simulation placed the move's pods on are claimed into the move's
// footprint. The claim refuses nodes another executing move uses, which stops the move, and nodes another move claimed
// since the simulation began, which re-runs the check once (Executor.claim). So two moves never count the same free
// capacity, at step 1 or at step 2. Destinations checks run in parallel; only the claim is serialized.
//
// For a move that drains its sources itself (drainsFirst), it also runs before step 2, the drain
// (destinationsBeforeUnbind). For any other move that launches replacements, it also runs before step 3, when the replacements are
// initialized and the sources are about to be deleted (destinationsBeforeDelete). A destination relabelled or tainted
// while the replacements started is caught there, while the pods are still running on the sources. A move that
// launches nothing goes from step 2 to step 3 at once, and a terminate-first move deletes its sources before anything
// is launched, so neither has anything to recheck there.
func (ch Checks) Destinations(steps []Step) Check {
	return ch.check(CheckDestinations, steps, func(ctx context.Context, s *Reader, m *Move, step Step) error {
		switch step {
		case StepDelete:
			return ch.destinationsBeforeDelete(ctx, s, m)
		case StepUnbind:
			return ch.destinationsBeforeUnbind(ctx, s, m)
		}
		for attempt := 0; ; attempt++ {
			at := s.claimCount()
			used, err := ch.destinations(ctx, s, m)
			if err != nil {
				return err
			}
			err = s.claim(m, used, at)
			var since *claimedSinceError
			if !errors.As(err, &since) {
				return err
			}
			if attempt > 0 {
				return failed(&claimRefusedError{fmt.Errorf("another move claimed nodes the move's pods were placed on while it was checked: %v", since.nodes)})
			}
			count("claim-reruns")
		}
	})
}

// destinations runs the simulation for the move's pods, judges it, records which of the sources' pods it placed
// (Move.wasPlaced, for the pods check), and returns the existing nodes it placed the move's pods on.
func (ch Checks) destinations(ctx context.Context, s *Reader, m *Move) (sets.Set[string], error) {
	sources, err := s.Sources(ctx, m.Sources(), m.Class())
	if err != nil {
		return nil, err
	}
	sourcePods := sets.New[types.UID]()
	for _, c := range sources {
		for _, p := range c.ReschedulablePods() {
			sourcePods.Insert(p.UID)
		}
	}
	moving := sourcePods.Union(m.PendingPods())
	if moving.Len() == 0 {
		return sets.New[string](), nil
	}
	pdbs, err := s.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	planned := m.newNodes()
	results, used, why := ch.replay(ctx, s, m, pdbs, sources, moving, planned)
	if why == "" {
		count("destinations/kept")
		shadowReplayKept(ctx, s, m, pdbs, sources, moving, planned)
	} else {
		countf("destinations/fallback/%s", reasonKind(why))
		count("destinations/simulations")
		opts, sim := m.simulation()
		sim.Record = true
		results, err = s.Simulate(ctx, pdbs, opts, sim, sources...)
		if err != nil {
			return nil, failed(err)
		}
		var launchOf map[string]int
		if used, launchOf, err = judgeAndPairDestinations(results, moving, planned); err != nil {
			return nil, failed(err)
		}
		s.setPlacementRecord(m, newPlacementRecord(results, moving).withLaunches(launchOf))
	}
	placed := sets.New[types.UID]()
	for _, pods := range append(lo.Map(results.ExistingNodes, func(en *pscheduling.ExistingNode, _ int) []*corev1.Pod { return en.Pods }),
		lo.Map(results.NewNodeClaims, func(nc *pscheduling.NodeClaim, _ int) []*corev1.Pod { return nc.Pods })...) {
		for _, p := range pods {
			if sourcePods.Has(p.UID) {
				placed.Insert(p.UID)
			}
		}
	}
	s.markPlaced(m, placed)
	for range used {
		count("destinations/used-nodes")
	}
	for range moving {
		count("destinations/moved-pods")
	}
	return used, nil
}

// destinationsBeforeDelete is the destinations check before step 3. The move's sources are tainted and marked for
// deletion, and its replacements are nodes now. So it simulates the pods of every deleting node, the sources' among
// them, with the pending pods, onto the cluster as it is, and judges only the move's pods: each must fit on an
// existing node, which includes the move's own replacements. A pod that would need a new node, dynamic or static,
// stops the move: the move launches nothing more. It always simulates: the record from step 2 placed pods on NodeClaims that are nodes
// now. Pods whose eviction a PDB blocks now aren't simulated, as at steps 1 and 2 outside repair.
func (ch Checks) destinationsBeforeDelete(ctx context.Context, s *Reader, m *Move) error {
	moving := sets.New[types.UID]()
	for _, src := range m.Sources() {
		sn, ok := s.node(NodeKey(src.StateNode))
		if !ok {
			continue
		}
		pods, err := s.NodePods(ctx, sn)
		if err != nil {
			return err
		}
		for _, p := range pods {
			if podutils.IsReschedulable(p) {
				moving.Insert(p.UID)
			}
		}
	}
	if moving.Len() == 0 {
		return nil
	}
	pdbs, err := s.PDBs(ctx)
	if err != nil {
		return err
	}
	count("destinations/simulations")
	// A static NodePool's scheduler needs its template opened, as at steps 1 and 2. A pod placed on that new static
	// NodeClaim, like one placed on any new node, has nowhere to go now: the move launches nothing more.
	_, sim := m.simulation()
	results, err := s.Simulate(ctx, pdbs, nil, SimulationOptions{Static: sim.Static})
	if err != nil {
		return failed(err)
	}
	for _, nc := range results.NewNodeClaims {
		if po, ok := lo.Find(nc.Pods, func(po *corev1.Pod) bool { return moving.Has(po.UID) }); ok {
			return fail("pod %s no longer fits on an existing node, and the move launches no more nodes", klog.KObj(po))
		}
	}
	used, err := judgeDestinations(results, moving, nil)
	if err != nil {
		return failed(err)
	}
	placed := sets.New[types.UID]()
	for _, en := range results.ExistingNodes {
		for _, p := range en.Pods {
			if moving.Has(p.UID) {
				placed.Insert(p.UID)
			}
		}
	}
	s.markPlaced(m, placed)
	return s.claim(m, used, s.claimCount())
}

// destinationSteps are the steps the destinations check runs before: step 1, and before the drain for a move
// that drains its sources itself, or before the deletion for another move that launches replacements.
func destinationSteps(m *Move) []Step {
	switch {
	case drainsFirst(m):
		return []Step{StepLaunch, StepUnbind}
	case len(m.Launches()) > 0:
		return []Step{StepLaunch, StepDelete}
	default:
		return beforeStep1
	}
}

// destinationsBeforeUnbind is the destinations check before step 2 of a move that drains its sources itself. The
// sources are closed and marked deleting, and the replacements are nodes now. The pods on the sources now, the pods
// that bound before the taint among them, are the move's pods.
//
// It first replays the move's record with each NodeClaim the move launched replaced by the node it became
// (placementRecord.onNodes): every recorded pod is tried again only where it was placed. If every pod still fits
// there, the check passes. Otherwise, or if the record can't be replayed, it simulates the pods of every deleting node
// with the pending pods onto the cluster as it is, and judges only the move's pods: each must fit on an existing node,
// which includes the move's own replacements, or on the move's refills. Only the simulation stops the move.
func (ch Checks) destinationsBeforeUnbind(ctx context.Context, s *Reader, m *Move) error {
	moving := sets.New[types.UID]()
	sourceNodes := sets.New[string]()
	for _, src := range m.activeSources() {
		sn, ok := s.node(NodeKey(src.StateNode))
		if !ok {
			continue
		}
		sourceNodes.Insert(sn.Name())
		pods, err := s.NodePods(ctx, sn)
		if err != nil {
			return err
		}
		for _, p := range pods {
			if podutils.IsReschedulable(p) {
				moving.Insert(p.UID)
			}
		}
	}
	if moving.Len() == 0 {
		return nil
	}
	pdbs, err := s.PDBs(ctx)
	if err != nil {
		return err
	}
	// The replacements are nodes now and within their consolidateAfter, so the simulation doesn't leave them out as
	// consolidation's does; a terminate-first move's reservation is credited back as at step 1.
	sim, opts := m.simulationOptions(), m.reservationOptions()
	if record, why := m.placementRecord().onNodes(m, s); why == "" {
		results, err := s.Simulate(ctx, pdbs, opts, SimulationOptions{Static: sim.Static, SourceNodes: sourceNodes,
			Replay: &replayInput{record: record, destinationsOnly: true}})
		if err == nil {
			why = replayFailure(results, record)
		}
		if err == nil && why == "" {
			if used, err := judgeDestinations(results, moving, m.Refills); err == nil {
				count("destinations/kept")
				return s.claim(m, used, s.claimCount())
			}
		}
	} else {
		countf("destinations/fallback/%s", reasonKind(why))
	}
	count("destinations/simulations")
	results, err := s.Simulate(ctx, pdbs, opts, SimulationOptions{Static: sim.Static})
	if err != nil {
		return failed(err)
	}
	used, err := judgeDestinations(results, moving, m.Refills)
	if err != nil {
		return failed(err)
	}
	return s.claim(m, used, s.claimCount())
}

// replay replays the move's record (placementRecord) and judges it as a simulation is judged. It returns the replay's
// results and the existing nodes they place the move's pods on, or why the record doesn't keep, and the check must
// simulate.
func (ch Checks) replay(ctx context.Context, s *Reader, m *Move, pdbs *pdb.Limits, sources []*Candidate, moving sets.Set[types.UID],
	planned []*pscheduling.NodeClaim) (pscheduling.Results, sets.Set[string], string) {
	record := m.placementRecord()
	switch {
	case record == nil:
		return pscheduling.Results{}, nil, "no record"
	case record.Unreplayable != "":
		return pscheduling.Results{}, nil, "unreplayable: " + record.Unreplayable
	}
	opts, sim := m.simulation()
	sim.Replay = &replayInput{record: record, destinationsOnly: true}
	results, err := s.Simulate(ctx, pdbs, opts, sim, sources...)
	if err != nil {
		return pscheduling.Results{}, nil, fmt.Sprintf("replay error: %s", err)
	}
	if why := replayFailure(results, record); why != "" {
		return pscheduling.Results{}, nil, why
	}
	used, err := judgeDestinations(results, moving, planned)
	if err != nil {
		return pscheduling.Results{}, nil, fmt.Sprintf("judged: %s", err)
	}
	return results, used, ""
}

// simulation is how the destinations check simulates the move: as its method planned it.
//   - A move made to save cost (consolidation) doesn't place pods on nodes still within their consolidateAfter.
//   - A repair move simulates all of its sources' reschedulable pods, even those whose eviction is blocked now.
//   - A terminate-first move whose source holds a full reservation simulates with the source's slot credited back, in
//     strict mode, as SimulateSchedulingWithReservedFallback's second pass does.
//   - A static NodePool isn't reactively scheduled, so the move's static NodeClaims, launches or refills, are opened
//     from their templates before scheduling, with their labels and taints, and the pods may be placed on them.
func (m *Move) simulation() ([]pscheduling.Options, SimulationOptions) {
	var opts []pscheduling.Options
	if m.Kind() == ConsolidationMove {
		opts = append(opts, pscheduling.IsConsolidationSimulation)
	}
	return append(opts, m.reservationOptions()...), m.simulationOptions()
}

// reservationOptions are the scheduler options of a terminate-first move whose source holds a full reservation: the
// source's slot credited back, in strict mode.
func (m *Move) reservationOptions() []pscheduling.Options {
	var opts []pscheduling.Options
	if m.TerminateFirstReason == TerminateFirstNoReservedCapacity {
		for _, c := range m.Sources() {
			if id := c.Labels()[cloudprovider.ReservationIDLabel]; id != "" && c.capacityType == v1.CapacityTypeReserved {
				opts = append(opts, pscheduling.DisableReservedCapacityFallback, pscheduling.CreditReservationCapacity(id, 1))
			}
		}
	}
	return opts
}

// simulationOptions are the move's SimulationOptions (Move.simulation).
func (m *Move) simulationOptions() SimulationOptions {
	return SimulationOptions{
		IncludeBlockedCandidatePods: m.Class() == RepairDisruptionClass,
		Static: lo.FilterMap(m.newNodes(), func(nc *pscheduling.NodeClaim, _ int) (*pscheduling.NodeClaimTemplate, bool) {
			return &nc.NodeClaimTemplate, nc.IsStaticNodeClaim
		}),
	}
}

// claimedSinceError says another move claimed some of the nodes after the check that would claim them began.
type claimedSinceError struct{ nodes []string }

func (e *claimedSinceError) Error() string {
	return fmt.Sprintf("nodes %v were claimed since the check began", e.nodes)
}

// claimRefusedError marks a destinations failure that comes from the claim, not from the cluster: another move holds
// the nodes. A check run again without claiming (shadow mode) doesn't see it.
type claimRefusedError struct{ err error }

func (e *claimRefusedError) Error() string { return e.err.Error() }
func (e *claimRefusedError) Unwrap() error { return e.err }

// judgeDestinations applies the destinations rules to a simulation and returns the existing nodes it placed the
// move's pods on.
func judgeDestinations(results pscheduling.Results, moving sets.Set[types.UID], planned []*pscheduling.NodeClaim) (sets.Set[string], error) {
	used, _, err := judgeAndPairDestinations(results, moving, planned)
	return used, err
}

// judgeAndPairDestinations is judgeDestinations that also returns which of the planned NodeClaims each new NodeClaim of
// the simulation holding the move's pods was paired with (matchLaunches), by the new NodeClaim's hostname placeholder.
func judgeAndPairDestinations(results pscheduling.Results, moving sets.Set[types.UID], planned []*pscheduling.NodeClaim) (sets.Set[string], map[string]int, error) {
	for po, err := range results.PodErrors {
		if moving.Has(po.UID) {
			return nil, nil, fmt.Errorf("pod %s no longer fits, %w", klog.KObj(po), err)
		}
	}
	holdsMovePod := func(pods []*corev1.Pod) bool {
		return lo.SomeBy(pods, func(po *corev1.Pod) bool { return moving.Has(po.UID) })
	}
	used := sets.New[string]()
	for _, en := range results.ExistingNodes {
		if holdsMovePod(en.Pods) {
			used.Insert(NodeKey(en.StateNode))
		}
	}
	got := lo.Filter(results.NewNodeClaims, func(nc *pscheduling.NodeClaim, _ int) bool { return holdsMovePod(nc.Pods) })
	// The simulation's static NodeClaims are the move's own, opened from their templates (Move.simulation), so only
	// the other new nodes are compared with what the move plans.
	got = lo.Reject(got, func(nc *pscheduling.NodeClaim, _ int) bool { return nc.IsStaticNodeClaim })
	index := lo.SliceToMap(lo.Range(len(planned)), func(i int) (*pscheduling.NodeClaim, int) { return planned[i], i })
	planned = lo.Reject(planned, func(nc *pscheduling.NodeClaim, _ int) bool { return nc.IsStaticNodeClaim })
	switch {
	case len(got) > len(planned):
		return nil, nil, fmt.Errorf("the pods need %d new nodes, the move launches %d", len(got), len(planned))
	case len(got) == 1 && len(planned) == 1:
		// As today's validation: the instance types the move launches must still be among those that fit.
		names := sets.New(lo.Map(got[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })...)
		if !lo.EveryBy(planned[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType) bool { return names.Has(it.Name) }) {
			return nil, nil, fmt.Errorf("the move's instance types no longer fit its pods")
		}
	case len(got) > 0 && CheapestLaunchCost(got) > CheapestLaunchCost(planned)+1e-9:
		return nil, nil, fmt.Errorf("the pods need new nodes costing %.4f/h, the move launches %.4f/h", CheapestLaunchCost(got), CheapestLaunchCost(planned))
	}
	pairs, err := matchLaunches(got, planned)
	if err != nil {
		return nil, nil, err
	}
	launchOf := map[string]int{}
	for i, nc := range got {
		launchOf[nc.Hostname()] = index[planned[pairs[i]]]
	}
	return used, launchOf, nil
}

// matchLaunches pairs each new NodeClaim the simulation needs for the move's pods with a different one the move plans,
// that launchFits, and returns the index in planned of each one's pair. Count and cost alone don't say the planned NodeClaims can take the pods: a pod whose constraints
// changed after planning (a selector a method derives from an annotation, for example) needs a node with other labels
// than the one the move would launch. It pairs greedily, so it can refuse a move a better pairing would allow; that
// only stops the move, which is safe.
func matchLaunches(got, planned []*pscheduling.NodeClaim) ([]int, error) {
	free := lo.Range(len(planned))
	pairs := make([]int, len(got))
	for g, nc := range got {
		var why error
		i := lo.IndexOf(lo.Map(free, func(p int, _ int) bool {
			err := launchFits(planned[p], nc)
			if err != nil && why == nil {
				why = err
			}
			return err == nil
		}), true)
		if i < 0 {
			return nil, fmt.Errorf("no NodeClaim the move launches fits the new node its pods need: %w", why)
		}
		pairs[g] = free[i]
		free = append(free[:i], free[i+1:]...)
	}
	return pairs, nil
}

// launchFits returns why planned, a NodeClaim the move launches, can't stand in for needed, a NodeClaim the
// simulation needs for the move's pods, or nil. planned must come from the same NodePool, carry the same labels from
// its template, and be at least as narrow as needed on every requirement: each value planned allows for a key, needed
// allows. Then any node the planned NodeClaim becomes has labels the simulation's pods accept. Instance types are
// judged separately (judgeDestinations), and hostnames are placeholders that differ between simulations.
func launchFits(planned, needed *pscheduling.NodeClaim) error {
	if planned.NodePoolName != needed.NodePoolName {
		return fmt.Errorf("the pods need a node from NodePool %s, the move launches one from %s", needed.NodePoolName, planned.NodePoolName)
	}
	if !maps.Equal(planned.Labels, needed.Labels) {
		return fmt.Errorf("the pods need a node labelled %v, the move launches one labelled %v", needed.Labels, planned.Labels)
	}
	for key, req := range needed.Requirements {
		if key == corev1.LabelHostname || key == corev1.LabelInstanceTypeStable {
			continue
		}
		if !planned.Requirements.Get(key).Within(req) {
			return fmt.Errorf("the pods need %s, the move launches %s", req, planned.Requirements.Get(key))
		}
	}
	return nil
}
