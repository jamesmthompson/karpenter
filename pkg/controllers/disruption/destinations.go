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

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Destinations: the move's pods still have somewhere to go. It runs the scheduling simulation every method plans
// with, against the cluster as it is now (its nodes, pending pods and PDBs), for the move's current sources: their pods
// compete for capacity with pending pods and with pods on other deleting nodes, and topology spread, affinity, PDBs and
// DRA are handled as everywhere else. But it judges only the move's own pods (the sources' pods and the pending pods it
// binds). They must all be placed, on initialized nodes or on no more new nodes than the move launches. New nodes that
// hold only other pods are another move's business, so an unrelated pending pod that needs its own node doesn't stop
// the move. As today's validation, it also fails if the pods now fit with no new node, and a single replacement's
// instance types must still fit.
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
func (ch Checks) Destinations() Check {
	return ch.check(CheckDestinations, beforeSteps1And2, func(ctx context.Context, s *Reader, m *Move, _ Step) error {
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
	planned := lo.Map(m.Launches(), func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim })
	results, used, why := ch.replay(ctx, s, m, pdbs, sources, moving, planned)
	if why == "" {
		count("destinations/kept")
		shadowReplayKept(ctx, s, m, pdbs, sources, moving, planned)
	} else {
		countf("destinations/fallback/%s", reasonKind(why))
		count("destinations/simulations")
		results, err = s.Simulate(ctx, pdbs, []pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{Record: true}, sources...)
		if err != nil {
			return nil, failed(err)
		}
		if used, err = judgeDestinations(results, moving, planned); err != nil {
			return nil, failed(err)
		}
		s.setPlacementRecord(m, newPlacementRecord(results, moving))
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
	results, err := s.Simulate(ctx, pdbs, []pscheduling.Options{pscheduling.IsConsolidationSimulation},
		SimulationOptions{Replay: &replayInput{record: record, destinationsOnly: true}}, sources...)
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
	if why := ch.mightFitExistingNodes(results, moving, sources); why != "" {
		return pscheduling.Results{}, nil, why
	}
	return results, used, ""
}

// mightFitExistingNodes says why a moved pod the replay placed on a new NodeClaim might now fit on an existing node,
// or is "". The judge fails a move whose pods fit with no new node, but a replay tries the pods only on their
// recorded NodeClaims, so it can't see that; a node with less room than a pod requests can't take it, so while no
// node has the room, every node still rejects the pods, and otherwise the check simulates.
func (ch Checks) mightFitExistingNodes(results pscheduling.Results, moving sets.Set[types.UID], sources []*Candidate) string {
	var requests []corev1.ResourceList
	for _, nc := range results.NewNodeClaims {
		for _, p := range nc.Pods {
			if moving.Has(p.UID) {
				requests = append(requests, resources.RequestsForPods(p))
			}
		}
	}
	if len(requests) == 0 {
		return ""
	}
	names := sets.New(lo.Map(sources, func(c *Candidate, _ int) string { return c.Name() })...)
	var room string
	for n := range ch.cluster.Nodes() {
		if n.Node == nil || n.MarkedForDeletion() || !n.Initialized() || names.Has(n.Name()) {
			continue
		}
		available := n.Available()
		if lo.SomeBy(requests, func(r corev1.ResourceList) bool { return resources.Fits(r, available) }) {
			room = n.Name()
			break
		}
	}
	if room != "" {
		return fmt.Sprintf("might fit an existing node: node %s has room for a pod the move puts on a new node", room)
	}
	return ""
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
	for po, err := range results.PodErrors {
		if moving.Has(po.UID) {
			return nil, fmt.Errorf("pod %s no longer fits, %w", klog.KObj(po), err)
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
	switch {
	case len(got) > len(planned):
		return nil, fmt.Errorf("the pods need %d new nodes, the move launches %d", len(got), len(planned))
	case len(got) == 0 && len(planned) > 0:
		// As today's validation: the pods now fit without a new node, so there is a cheaper move.
		return nil, fmt.Errorf("the pods fit on existing nodes, the move launches %d", len(planned))
	case len(got) == 1 && len(planned) == 1:
		// As today's validation: the instance types the move launches must still be among those that fit.
		names := sets.New(lo.Map(got[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })...)
		if !lo.EveryBy(planned[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType) bool { return names.Has(it.Name) }) {
			return nil, fmt.Errorf("the move's instance types no longer fit its pods")
		}
	case len(got) > 0 && LaunchCost(got) > LaunchCost(planned)+1e-9:
		return nil, fmt.Errorf("the pods need new nodes costing %.4f/h, the move launches %.4f/h", LaunchCost(got), LaunchCost(planned))
	}
	return used, nil
}
