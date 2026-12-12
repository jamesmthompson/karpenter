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
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// destinations: the move's pods still have somewhere to go. It runs the scheduling simulation planning ran, with the
// settings the move keeps, against the cluster as it is now (its nodes, pending pods and PDBs), for the move's current
// sources: their pods compete for capacity with pending pods and with pods on other deleting nodes, and topology
// spread, affinity, PDBs and DRA are handled as everywhere else. But it judges only the move's own pods (the sources'
// pods and the pending pods it binds). They must all be placed, on initialized nodes or on no more new nodes than the
// move launches, each matching one of its launches (matchLaunches). New nodes that hold only other pods are another
// move's business. A single launch's instance types must still fit. It doesn't fail a move whose pods now fit with no
// new node: a cheaper move is the next planning simulation's question.
//
// It keeps one thing between steps: where the last simulation for the move placed its pods (placementRecord). Before a
// step it first replays that record against the cluster as it is now, trying each recorded pod only where it was
// placed. If every pod still fits there, and the replay is judged as a simulation is, the check passes without
// simulating. Otherwise it simulates and keeps the new record. A replay never fails the move: only a simulation does.
//
// Before each step, the existing nodes the move's pods were placed on are claimed into its footprint (Claims). The
// claim refuses nodes another executing move uses, which stops the move, and nodes another move claimed since the
// check began, which runs the check once more. So two moves never count the same free capacity.
//
// Before step 2 (destinationsBeforeUnbind), the launches are nodes and the sources are closed and marked deleting. A
// destination relabelled or tainted meanwhile, and a pod that bound to a source before kube-scheduler saw the taint,
// are caught there, while the pods still run on the sources.
var destinationsCheck = Check{Name: CheckDestinations, Steps: []Step{Step1, Step2}, Run: func(ctx context.Context, r *Reader, m *Move) error {
	if r.Step() == Step2 {
		return destinationsBeforeUnbind(ctx, r, m)
	}
	for attempt := 0; ; attempt++ {
		at := r.claimCount()
		used, err := destinations(ctx, r, m)
		if err != nil {
			return err
		}
		err = r.claim(m, used, at)
		var since *claimedSinceError
		if !errors.As(err, &since) {
			return err
		}
		count("claim-reruns")
		if attempt > 0 {
			return &Failure{msg: fmt.Sprintf("another move claimed nodes the move's pods were placed on while it was checked: %v", since.nodes), claim: true}
		}
	}
}}

// claimer serializes the claims destinations checks make on existing nodes: the executor.
type claimer interface {
	// claimCount is how many claims have been made.
	claimCount() uint64
	// claim claims nodes into m's footprint. It refuses (a Failure) nodes another executing move uses, and returns a
	// *claimedSinceError for nodes another move claimed after the count at.
	claim(m *Move, used sets.Set[string], at uint64) error
}

// withClaims returns a reader whose destinations checks claim through claims.
func (r *Reader) withClaims(claims claimer) *Reader {
	c := *r
	c.claims = claims
	return &c
}

func (r *Reader) claimCount() uint64 {
	if r.claims == nil {
		return 0
	}
	return r.claims.claimCount()
}

// claim claims the nodes through the reader's Claims; outside the executor nothing else executes, so the move just
// takes them.
func (r *Reader) claim(m *Move, used sets.Set[string], at uint64) error {
	if r.dry {
		return nil
	}
	if r.claims != nil {
		return r.claims.claim(m, used, at)
	}
	m.claim(used)
	return nil
}

// destinations runs the simulation for the move's pods, judges it, and returns the existing nodes it placed the move's
// pods on.
func destinations(ctx context.Context, r *Reader, m *Move) (sets.Set[string], error) {
	sources, err := r.Sources(ctx, m.Sources(), m.Facts.Class)
	if err != nil {
		return nil, err
	}
	sourcePods := sets.New[types.UID]()
	for _, c := range sources {
		for _, p := range c.reschedulablePods {
			sourcePods.Insert(p.UID)
		}
	}
	moving := sourcePods.Union(m.pendingPods())
	if moving.Len() == 0 {
		return sets.New[string](), nil
	}
	pdbs, err := r.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	planned := m.newNodes()
	_, used, why := replay(ctx, r, m, &pdbs, sources, moving, planned)
	if why == "" {
		count("destinations/kept")
		shadowReplayKept(ctx, r, m, &pdbs, sources, moving, planned)
		return used, nil
	}
	countf("destinations/fallback/%s", reasonKind(why))
	count("destinations/simulations")
	var launchOf map[string]int
	results, err := r.simulate(ctx, &pdbs, simulation{settings: m.simulationSettings(), record: true, static: m.staticTemplates()}, sources...)
	if err != nil {
		return nil, Fail("%s", err)
	}
	used, launchOf, err = judgeAndPairDestinations(results, moving, planned)
	if err != nil {
		return nil, Fail("%s", err)
	}
	if !r.dry {
		m.setRecord(newPlacementRecord(results, moving).withLaunches(launchOf))
	}
	return used, nil
}

// staticTemplates are the templates of the move's static NodeClaims, launches or refills, opened before each
// simulation: a static NodePool isn't reactively scheduled.
func (m *Move) staticTemplates() []*pscheduling.NodeClaimTemplate {
	return lo.FilterMap(m.newNodes(), func(nc *pscheduling.NodeClaim, _ int) (*pscheduling.NodeClaimTemplate, bool) {
		return &nc.NodeClaimTemplate, nc.IsStaticNodeClaim
	})
}

// destinationsBeforeUnbind is the destinations check before step 2. The sources are closed and marked deleting, and
// the launches are nodes. The pods on the sources now, the pods that bound before the taint among them, are the
// move's pods.
//
// It first replays the move's record with each NodeClaim the move launched replaced by the node it became
// (placementRecord.onNodes). If every pod still fits where it was placed, the check passes. Otherwise it simulates the
// pods of every deleting node with the pending pods onto the cluster as it is, and judges only the move's pods: each
// must fit on an existing node, the move's own launches among them, or on the move's refills.
func destinationsBeforeUnbind(ctx context.Context, r *Reader, m *Move) error {
	moving := sets.New[types.UID]()
	sourceNodes := sets.New[string]()
	for _, src := range m.ActiveSources() {
		sn := r.Node(src.Key())
		if sn == nil {
			continue
		}
		sourceNodes.Insert(sn.Name())
		pods, err := sn.SharedPods(ctx, r.KubeClient)
		if err != nil {
			return fmt.Errorf("listing pods on %s, %w", sn.Name(), err)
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
	pdbs, err := r.PDBs(ctx)
	if err != nil {
		return err
	}
	// The launches are nodes now and within their consolidateAfter, so the simulation doesn't leave them out as a
	// consolidation simulation would; a terminate-first move's reservation is credited back as at step 1.
	set := m.simulationSettings()
	set.consolidation = false
	sim := simulation{settings: set, static: m.staticTemplates(), sourceNodes: sourceNodes}
	if record, why := m.placementRecord().onNodes(m, r); why == "" {
		replaying := sim
		replaying.replay = &replayInput{record: record, destinationsOnly: true}
		results, err := r.simulate(ctx, &pdbs, replaying)
		if err == nil && replayFailure(results, record) == "" {
			if used, err := judgeDestinations(results, moving, m.Refills); err == nil {
				return r.claim(m, used, r.claimCount())
			}
		}
	}
	results, err := r.simulate(ctx, &pdbs, sim)
	if err != nil {
		return Fail("%s", err)
	}
	used, err := judgeDestinations(results, moving, m.Refills)
	if err != nil {
		return Fail("%s", err)
	}
	return r.claim(m, used, r.claimCount())
}

// replay replays the move's record and judges it as a simulation is judged. It returns the replay's results and the
// existing nodes they place the move's pods on, or why the record doesn't keep, and the check must simulate.
func replay(ctx context.Context, r *Reader, m *Move, pdbs *pdb.Limits, sources []*Candidate, moving sets.Set[types.UID],
	planned []*pscheduling.NodeClaim) (pscheduling.Results, sets.Set[string], string) {
	record := m.placementRecord()
	switch {
	case record == nil:
		return pscheduling.Results{}, nil, "no record"
	case record.Unreplayable != "":
		return pscheduling.Results{}, nil, "unreplayable: " + record.Unreplayable
	}
	sim := simulation{settings: m.simulationSettings(), static: m.staticTemplates(), replay: &replayInput{record: record, destinationsOnly: true}}
	results, err := r.simulate(ctx, pdbs, sim, sources...)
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

// reasonKind is the first part of a fallback reason, before ":", for counting.
func reasonKind(why string) string {
	kind, _, _ := strings.Cut(why, ":")
	return kind
}

// cheapestCost is the least the NodeClaims can launch at together, per hour.
func cheapestCost(ncs []*pscheduling.NodeClaim) float64 {
	return lo.SumBy(ncs, CheapestLaunchPrice)
}

// claimedSinceError says another move claimed some of the nodes after the check that would claim them began.
type claimedSinceError struct{ nodes []string }

func (e *claimedSinceError) Error() string {
	return fmt.Sprintf("nodes %v were claimed since the check began", e.nodes)
}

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
	// The simulation's static NodeClaims are the move's own, opened from their templates (Move.staticTemplates), so only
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
	case len(got) > 0 && cheapestCost(got) > cheapestCost(planned)+1e-9:
		return nil, nil, fmt.Errorf("the pods need new nodes costing %.4f/h, the move launches %.4f/h", cheapestCost(got), cheapestCost(planned))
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
