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
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// CheckDestinations names the destinations rule's check.
const CheckDestinations = "destinations"

// destinationsRule: the move's pods still have somewhere to go. It runs the scheduling simulation planning ran, with the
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
var destinationsRule = moveRule{name: CheckDestinations, applies: func(m *Move) bool { return len(m.Of(UnbindPod)) > 0 }, steps: []Step{Step1, Step2},
	late: true, check: destinationsCheck}

func destinationsCheck(ctx context.Context, r *Reader, m *Move) error {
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
}

// destinationClaims are, in one executor, the claims destinations checks made on existing nodes: count is how many
// were made, and at is the count at which each node was last claimed into an executing move's footprint. at is
// cleared when no move is executing, since only executing moves check. The executor's lock guards both.
type destinationClaims struct {
	e     *Executor
	count uint64
	at    map[string]uint64
}

func newDestinationClaims(e *Executor) any { return &destinationClaims{e: e, at: map[string]uint64{}} }

// ended forgets the claims once no move is executing step 1.
func (c *destinationClaims) ended(_ *Move, s Step) {
	if s == Step1 && len(c.e.inflight) == 0 {
		c.at = map[string]uint64{}
	}
}

// claimCount is how many claims have been made through the reader's executor; 0 outside one.
func (r *Reader) claimCount() uint64 {
	c := stateOf[*destinationClaims](r.exec)
	if c == nil {
		return 0
	}
	var n uint64
	c.e.withLock(func() { n = c.count })
	return n
}

// claim is the optimistic claim a destinations check makes: under the executor's lock, it refuses nodes another
// executing move uses (the move stops) and nodes claimed after the check's simulation began, when the claim count was
// at (a *claimedSinceError: the check runs again), and otherwise claims the nodes into the move's footprint. Outside
// an executor nothing else executes, so the move just takes them; a dry reader claims nothing.
func (r *Reader) claim(m *Move, used sets.Set[string], at uint64) error {
	if r.dry {
		return nil
	}
	c := stateOf[*destinationClaims](r.exec)
	if c == nil {
		m.claim(used)
		return nil
	}
	e := c.e
	e.mu.Lock()
	defer e.mu.Unlock()
	taken := sets.New[string]()
	for id, other := range e.inflight {
		if id != m.ID {
			taken = taken.Union(other.Footprint().nodes().Intersection(used))
		}
	}
	if taken.Len() > 0 {
		return &Failure{msg: fmt.Sprintf("the move's pods were placed on nodes another executing move is using: %v", sets.List(taken)), claim: true}
	}
	if since := lo.Filter(sets.List(used), func(n string, _ int) bool { return c.at[n] > at }); len(since) > 0 {
		return &claimedSinceError{nodes: since}
	}
	c.count++
	for n := range used {
		c.at[n] = c.count
	}
	m.claim(used)
	return nil
}

// claim adds existing nodes a destinations check placed the move's pods on to its footprint.
func (m *Move) claim(nodes sets.Set[string]) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.claimed == nil {
		m.claimed = sets.New[string]()
	}
	m.claimed = m.claimed.Union(nodes)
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
	planned := m.newNodes()
	_, used, why := replay(ctx, r, m, sources, moving, planned)
	if why == "" {
		count("destinations/kept")
		shadowReplayKept(ctx, r, m, sources, moving, planned)
		return used, nil
	}
	countf("destinations/fallback/%s", reasonKind(why))
	count("destinations/simulations")
	var launchOf map[string]int
	results, err := r.simulate(ctx, simulation{settings: m.simulationSettings(), record: true, static: m.staticTemplates()}, sources...)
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
	// The launches are nodes now and within their consolidateAfter, so the simulation doesn't leave them out as a
	// consolidation simulation would; a terminate-first move's reservation is credited back as at step 1.
	set := m.simulationSettings()
	set.consolidation = false
	sim := simulation{settings: set, static: m.staticTemplates(), sourceNodes: sourceNodes}
	if record, why := m.placementRecord().onNodes(m, r); why == "" {
		replaying := sim
		replaying.replay = &replayInput{record: record, destinationsOnly: true}
		results, err := r.simulate(ctx, replaying)
		if err == nil && replayFailure(results, record) == "" {
			if used, err := judgeDestinations(results, moving, m.Refills); err == nil {
				return r.claim(m, used, r.claimCount())
			}
		}
	}
	results, err := r.simulate(ctx, sim)
	if err != nil {
		return Fail("%s", err)
	}
	used, err := judgeDestinations(results, moving, m.Refills)
	if err != nil {
		taken, ok := launchesTaken(ctx, r, m, sim, moving)
		if !ok {
			return Fail("%s", err)
		}
		count("destinations/launches-taken")
		log.FromContext(ctx).WithValues("reason", err.Error()).Info("draining though pods that aren't the move's took room on its replacements; provisioning launches for the pods left over")
		used = taken
	}
	return r.claim(m, used, r.claimCount())
}

// launchesTaken is the one exception to the check before step 2: the move's pods no longer fit only because pods that
// aren't the move's took room on the nodes its launches became. kube-scheduler binds pods to a replacement as soon as
// it is ready. Mainline doesn't check again before draining: it drains, and provisioning launches for the pods left
// over. The move does the same, and launchesTaken returns the existing nodes, besides its launches, its pods would use.
// It holds when:
//   - the drain hasn't started, so no pod has left the sources yet and every pod on the launches but the pending pods
//     the move binds is another's;
//   - another's pod is on one of the launches;
//   - simulated as before step 2, but with the launches' nodes left out and the move's launches offered again as the
//     NodeClaims it planned, the move's pods fit as at step 1 (judgeDestinations against all of its new nodes). So the
//     room the move launched was enough for its pods, and only the other pods took it.
//
// In any other case where the move's pods have nowhere to go, the check still stops the move.
func launchesTaken(ctx context.Context, r *Reader, m *Move, sim simulation, moving sets.Set[types.UID]) (sets.Set[string], bool) {
	if !m.progress.drainStart.IsZero() || len(m.Launches()) == 0 {
		return nil, false
	}
	pending := m.pendingPods()
	others := false
	for _, l := range m.Launches() {
		n := r.Cluster.NodeByNodeClaim(l.Name)
		if n == nil || n.Node == nil {
			return nil, false
		}
		pods, err := n.SharedPods(ctx, r.KubeClient)
		if err != nil {
			return nil, false
		}
		for _, p := range pods {
			switch {
			case !podutils.IsReschedulable(p):
			case pending.Has(p.UID):
				// The move's own pending pod, bound where the move placed it: placed again with the move's pods.
				sim.placed = append(sim.placed, p)
			default:
				others = true
			}
		}
		sim.without = append(sim.without, n.Name())
		sim.withoutIDs = append(sim.withoutIDs, n.ProviderID())
	}
	if !others {
		return nil, false
	}
	results, err := r.simulate(ctx, sim)
	if err != nil {
		return nil, false
	}
	judged := moving.Union(sets.New(lo.Map(sim.placed, func(p *corev1.Pod, _ int) types.UID { return p.UID })...))
	used, err := judgeDestinations(results, judged, m.newNodes())
	if err != nil {
		return nil, false
	}
	return used, true
}

// replay replays the move's record and judges it as a simulation is judged. It returns the replay's results and the
// existing nodes they place the move's pods on, or why the record doesn't keep, and the check must simulate.
func replay(ctx context.Context, r *Reader, m *Move, sources []*Candidate, moving sets.Set[types.UID],
	planned []*pscheduling.NodeClaim) (pscheduling.Results, sets.Set[string], string) {
	record := m.placementRecord()
	switch {
	case record == nil:
		return pscheduling.Results{}, nil, "no record"
	case record.Unreplayable != "":
		return pscheduling.Results{}, nil, "unreplayable: " + record.Unreplayable
	}
	sim := simulation{settings: m.simulationSettings(), static: m.staticTemplates(), replay: &replayInput{record: record, destinationsOnly: true}}
	results, err := r.simulate(ctx, sim, sources...)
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

// placementRecord is the move's record of where the last simulation for it placed its pods.
func (m *Move) placementRecord() *placementRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.record
}

// setRecord keeps a simulation's record for the next destinations check.
func (m *Move) setRecord(r *placementRecord) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.record = r
}

// ForgetPlacementRecord drops the move's record, so that its next destinations check simulates afresh. Tests call it.
func (m *Move) ForgetPlacementRecord() { m.setRecord(nil) }

// placementRecord is where a simulation for a move placed the move's pods, kept so that the next destinations check
// can replay it rather than simulate (pscheduling.Record).
//
// A replay tries again, against the cluster as it is then, every recorded pod on an existing node, and the recorded
// pods on the new NodeClaims that hold a move's pod. The other pods the simulation would place now (new pending pods,
// pods from newly deleting nodes, and recorded pods left unplaced or on other new NodeClaims) aren't replayed: they
// compete, and each counts against the room of every destination it could go to (pscheduling.ReplayPlacements).
// Replaying the pending pods the record placed elsewhere, rather than counting them against every destination,
// keeps a record whose every placement still holds: with a few hundred pending pods, counting each against every
// destination made every replay fail. A replay that places
// every replayed pod where it was recorded passes the destinations check without a simulation. One that doesn't, or
// can't decide, never fails the move: the check then simulates, as it would have without a record.
type placementRecord struct {
	*pscheduling.Record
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
func newPlacementRecord(results pscheduling.Results, moving sets.Set[types.UID]) *placementRecord {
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
func (r *placementRecord) replayed(p pscheduling.Placement) bool {
	return r.nodes.Has(p.Node) || r.claims.Has(p.NodeClaim)
}

// replayInput is what a replay simulates (Reader.simulate with simulation.replay): the replayed pods, as they
// are now, where they were recorded, and the pods that compete with them. destinationsOnly is false for shadow mode's
// check, which places the competing pods as any simulation does, against every node.
type replayInput struct {
	record           *placementRecord
	destinationsOnly bool
	// With destinationsOnly, Reader.simulate sets destination, which returns the record of a destination by name, or
	// nil if it is gone, marked for deletion or a source (pscheduling.ReplayOnDestinations).
	destination func(name string) *state.StateNode
}

// prepare returns the pods to simulate and the scheduler option that replays them, from the pods a simulation would
// place now and the sources' pods among them, or why the record can't be replayed.
//
// The pods now on the sources must be a subset of the ones the record replays: a recorded pod that left isn't
// replayed, and a pod on a source that the record doesn't replay (it wasn't simulated, or the record left it unplaced
// or placed it where it doesn't replay, as for a pending pod that bound to a source during the wait) forces a full
// simulation, which places it or fails the move.
func (in *replayInput) prepare(pods, sourcePods []*corev1.Pod) ([]*corev1.Pod, pscheduling.Options, string) {
	r := in.record
	if r.Unreplayable != "" {
		return nil, nil, "unreplayable: " + r.Unreplayable
	}
	now := lo.SliceToMap(pods, func(p *corev1.Pod) (types.UID, *corev1.Pod) { return p.UID, p })
	var placements []pscheduling.Placement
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
		return pods, pscheduling.ReplayPlacements(placements), ""
	}
	competing := lo.Reject(pods, func(p *corev1.Pod, _ int) bool { return replayed.Has(p.UID) })
	pods = lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return replayed.Has(p.UID) })
	var destinations []*state.StateNode
	for name := range sets.New(lo.FilterMap(placements, func(p pscheduling.Placement, _ int) (string, bool) { return p.Node, p.Node != "" })...) {
		if n := in.destination(name); n != nil {
			destinations = append(destinations, n)
		}
	}
	return pods, pscheduling.ReplayOnDestinations(placements, destinations, competing), ""
}

// replayFailure says why a replay's results don't keep the record, or is "": it couldn't decide, or a replayed pod no
// longer fits where it was recorded.
func replayFailure(results pscheduling.Results, record *placementRecord) string {
	if results.Undecided != "" {
		return results.Undecided
	}
	replayed := sets.New(lo.FilterMap(record.Placements, func(p pscheduling.Placement, _ int) (types.UID, bool) { return p.Pod.UID, record.replayed(p) })...)
	for p, err := range results.PodErrors {
		if replayed.Has(p.UID) {
			return fmt.Sprintf("pod no longer fits: %s, %s", klog.KObj(p), err)
		}
	}
	return ""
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
	out := &placementRecord{Record: &pscheduling.Record{}, pods: r.pods, nodes: sets.New[string](), claims: sets.New[string]()}
	for _, p := range r.Placements {
		if p.Node == "" && r.claims.Has(p.NodeClaim) {
			i, ok := r.launchOf[p.NodeClaim]
			if !ok || i >= len(launches) {
				return nil, fmt.Sprintf("unpaired: pod %s is on a new NodeClaim the move doesn't launch", klog.KObj(p.Pod))
			}
			n := s.Cluster.NodeByNodeClaim(launches[i].Name)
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
