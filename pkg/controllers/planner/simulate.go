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
	"math/rand/v2"
	"strings"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	operatorlogging "sigs.k8s.io/karpenter/pkg/operator/logging"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// This file is the simulation of a move: which pods it plans room for and how, by the facts of its method (settings),
// the one simulation entry point (Reader.simulate), and what a method gets back (Simulation). Planning and every
// destinations check simulate the same way, from the settings the move keeps.

// settings are how a move's pods are simulated, decided once, at planning, from its method's facts and the
// simulation's terminate-first verdict, and kept in the move for its destinations checks.
type settings struct {
	// consolidation: a move under the Underutilized budget doesn't place pods on nodes within their consolidateAfter.
	consolidation bool
	// allBlocked: a repair move plans room for every pod on its sources, even those whose eviction is blocked now.
	allBlocked bool
	// recreatedBlocked: an eventual move plans room for its sources' pods whose eviction is blocked now that a
	// controller recreates: its drain deletes them at its deadline, and they need a home then.
	recreatedBlocked bool
	// credited are the reservations whose slot a terminate-first move's sources free, credited back in strict mode.
	credited []string
	// tieSeed orders the topology domains tied for a topology spread (pscheduling.TieOrder). Each move has its own,
	// chosen at random, so its planning simulation and every later check of it break ties the same way, and different
	// moves' choices still vary.
	tieSeed uint64
}

// settingsFor are the settings of a method's moves before any terminate-first verdict, with tieSeed.
func settingsFor(f Facts, tieSeed uint64) settings {
	return settings{consolidation: f.Budget() == v1.DisruptionReasonUnderutilized, allBlocked: f.Class == Repair, recreatedBlocked: f.Class == Eventual,
		tieSeed: tieSeed}
}

// schedulerOptions are the settings' scheduler options.
func (s settings) schedulerOptions() []pscheduling.Options {
	opts := []pscheduling.Options{pscheduling.TieOrder(s.tieSeed)}
	if s.consolidation {
		opts = append(opts, pscheduling.IsConsolidationSimulation)
	}
	for _, id := range s.credited {
		opts = append(opts, pscheduling.DisableReservedCapacityFallback, pscheduling.CreditReservationCapacity(id, 1))
	}
	return opts
}

// recreatingControllers are the controllers that recreate a pod once it is deleted.
var recreatingControllers = []schema.GroupVersionKind{
	{Group: "apps", Version: "v1", Kind: "ReplicaSet"},
	{Group: "apps", Version: "v1", Kind: "StatefulSet"},
	{Version: "v1", Kind: "ReplicationController"},
}

// includesBlocked reports whether the settings plan room for a source's reschedulable pod whose eviction is blocked
// now, by a PDB that allows no disruptions or by do-not-disrupt. A Job's pod finishes on its own and a pod with no
// owner isn't recreated, so an eventual move plans no room for either. It is the one rule for which of those pods a
// move plans room for, at planning and at each destinations check.
func (s settings) includesBlocked(p *corev1.Pod) bool {
	return s.allBlocked || (s.recreatedBlocked && podutils.IsControlledBy(p, recreatingControllers))
}

// simulation is one run of the scheduler for a move.
type simulation struct {
	settings settings
	// record records where the simulation places each pod (Results.Recorded).
	record bool
	// replay replays a record instead of simulating afresh.
	replay *replayInput
	// static are the templates of static NodeClaims opened before scheduling: a static NodePool isn't reactively
	// scheduled, so pods go to its NodeClaims only through these.
	static []*pscheduling.NodeClaimTemplate
	// sourceNodes are the names of a move's sources that are already deleting (before step 2): a replay judges their
	// pods as the sources' pods, and their pods whose eviction is blocked are included as a source's are.
	sourceNodes sets.Set[string]
}

var errCandidateDeleting = errors.New("candidate is deleting")

// simulate simulates rescheduling the sources' pods, with the pending pods and the pods of deleting nodes, onto the
// cluster as it is now without the sources, against pdbs (read now if nil). Through a planning reader it publishes
// what the scheduler finds; through a reader for checks, nothing.
func (r *Reader) simulate(ctx context.Context, pdbs *pdb.Limits, sim simulation, sources ...*Candidate) (pscheduling.Results, error) {
	pending, err := r.Provisioner.GetPendingPods(ctx)
	if err != nil {
		return pscheduling.Results{}, fmt.Errorf("determining pending pods, %w", err)
	}
	nodes := r.Cluster.ListNodes()
	shadowSimulationPoolUsage(ctx, r)
	if sim.replay != nil && sim.replay.destinationsOnly {
		sim.replay = r.onDestinations(sim.replay, sources)
	}
	names := sets.New(lo.Map(sources, func(c *Candidate, _ int) string { return c.Name() })...)
	deleting := nodes.Deleting()
	existing := lo.Filter(nodes.Active(), func(n *state.StateNode, _ int) bool { return !names.Has(n.Name()) })
	// A source another controller started deleting since it was listed is no longer the move's.
	if lo.ContainsBy(deleting, func(n *state.StateNode) bool { return names.Has(n.Name()) }) {
		return pscheduling.Results{}, errCandidateDeleting
	}
	pods := append([]*corev1.Pod(nil), pending...)
	// Pods whose eviction a PDB fully blocks aren't planned for unless the settings include them: Karpenter doesn't know
	// when they will be evicted, and capacity for them until then is waste.
	if pdbs == nil && !sim.settings.allBlocked {
		limits, err := r.PDBs(ctx)
		if err != nil {
			return pscheduling.Results{}, err
		}
		pdbs = &limits
	}
	sourcePods := lo.FlatMap(sources, func(c *Candidate, _ int) []*corev1.Pod {
		if sim.settings.allBlocked {
			return c.reschedulablePods
		}
		return lo.Filter(c.reschedulablePods, func(p *corev1.Pod, _ int) bool {
			return pdbs.IsCurrentlyReschedulable(p, r.Clock, r.recorder) || sim.settings.includesBlocked(p)
		})
	})
	// Sources' pods are shared with the informer cache; the scheduler changes pods only to add default spread
	// constraints, so they are copied only then.
	if pscheduling.InjectsDefaultConstraints(ctx) {
		sourcePods = lo.Map(sourcePods, func(p *corev1.Pod, _ int) *corev1.Pod { return p.DeepCopy() })
	}
	pods = append(pods, sourcePods...)
	deletingPods, err := deleting.CurrentlyReschedulablePods(ctx, r.KubeClient, r.Clock, r.recorder)
	if err != nil {
		return pscheduling.Results{}, fmt.Errorf("failed to get pods from deleting nodes, %w", err)
	}
	blocked, err := r.blockedOnSourceNodes(ctx, sim, deletingPods)
	if err != nil {
		return pscheduling.Results{}, err
	}
	deletingPods = append(deletingPods, blocked...)
	pods = append(pods, deletingPods...)

	var opts []pscheduling.Options
	if options.FromContext(ctx).PreferencePolicy == options.PreferencePolicyIgnore {
		opts = append(opts, pscheduling.IgnorePreferences)
	}
	opts = append(opts, pscheduling.MinValuesPolicy(options.FromContext(ctx).MinValuesPolicy))
	// The sources don't count against their NodePools' limits.
	opts = append(opts, pscheduling.LeavingOut(lo.Map(sources, func(c *Candidate, _ int) string { return c.ProviderID() })...))
	opts = append(opts, sim.settings.schedulerOptions()...)
	if sim.record {
		opts = append(opts, pscheduling.RecordPlacements)
	}
	if len(sim.static) > 0 {
		opts = append(opts, pscheduling.OpenStaticNodeClaims(sim.static...))
	}
	if sim.replay != nil {
		onSources := append(sourcePods[:len(sourcePods):len(sourcePods)], lo.Filter(deletingPods, func(p *corev1.Pod, _ int) bool {
			return sim.sourceNodes.Has(p.Spec.NodeName)
		})...)
		replayed, replay, why := sim.replay.prepare(pods, onSources)
		if why != "" {
			return pscheduling.Results{PodErrors: map[*corev1.Pod]error{}, Undecided: why}, nil
		}
		pods = replayed
		opts = append(opts, replay)
	}
	// The sources' pods and the deleting nodes' pods are all leaving their nodes, so the DRA allocator treats the
	// devices they hold as free to allocate again.
	leaving := sets.New(lo.Map(append(sourcePods, deletingPods...), func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	scheduler, err := r.Provisioner.NewScheduler(log.IntoContext(ctx, operatorlogging.NopLogger), pods, existing, leaving, opts...)
	if err != nil {
		return pscheduling.Results{}, fmt.Errorf("creating scheduler, %w", err)
	}
	results, err := scheduler.Solve(log.IntoContext(ctx, operatorlogging.NopLogger), pods)
	if err != nil {
		return pscheduling.Results{}, fmt.Errorf("scheduling pods, %w", err)
	}
	results = results.TruncateInstanceTypes(ctx, pscheduling.MaxInstanceTypes)
	onDeleting := sets.New(lo.Map(deletingPods, func(p *corev1.Pod, _ int) client.ObjectKey { return client.ObjectKeyFromObject(p) })...)
	for _, n := range results.ExistingNodes {
		// A managed node still initializing takes pods in the simulation, but a move mustn't rely on a node that may
		// never be ready. Pods of deleting nodes are exempt: provisioning, or the move that deletes their node, is
		// already counting on that node.
		if n.Initialized() {
			continue
		}
		for _, p := range n.Pods {
			if !onDeleting.Has(client.ObjectKeyFromObject(p)) {
				results.PodErrors[p] = &uninitializedNodeError{ExistingNode: n}
			}
		}
	}
	return results, nil
}

// blockedOnSourceNodes are the reschedulable pods on the deleting sourceNodes that the settings include
// (includesBlocked) and deletingPods, the deleting nodes' pods that can be evicted now, leave out.
func (r *Reader) blockedOnSourceNodes(ctx context.Context, sim simulation, deletingPods []*corev1.Pod) ([]*corev1.Pod, error) {
	if sim.sourceNodes.Len() == 0 || (!sim.settings.allBlocked && !sim.settings.recreatedBlocked) {
		return nil, nil
	}
	pods, err := nodeutils.GetPods(ctx, r.KubeClient, sets.List(sim.sourceNodes)...)
	if err != nil {
		return nil, fmt.Errorf("failed to get pods from deleting sources, %w", err)
	}
	evictable := sets.New(lo.Map(deletingPods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	return lo.Filter(pods, func(p *corev1.Pod, _ int) bool {
		return !evictable.Has(p.UID) && podutils.IsReschedulable(p) && sim.settings.includesBlocked(p)
	}), nil
}

// onDestinations is the replay with how it reads its destinations, by name.
func (r *Reader) onDestinations(in *replayInput, sources []*Candidate) *replayInput {
	names := sets.New(lo.Map(sources, func(c *Candidate, _ int) string { return c.Name() })...)
	out := *in
	out.destination = func(name string) *state.StateNode {
		n := r.Cluster.NodeByName(name)
		if n == nil || n.MarkedForDeletion() || names.Has(name) {
			return nil
		}
		return n
	}
	return &out
}

// uninitializedNodeError says a simulation placed a pod on a node that hasn't initialized, so a move can't rely on it.
type uninitializedNodeError struct {
	*pscheduling.ExistingNode
}

func (u *uninitializedNodeError) Error() string {
	var info []string
	if u.NodeClaim != nil {
		info = append(info, fmt.Sprintf("nodeclaim/%s", u.NodeClaim.Name))
	}
	if u.Node != nil {
		info = append(info, fmt.Sprintf("node/%s", u.Node.Name))
	}
	return fmt.Sprintf("would schedule against uninitialized %s", strings.Join(info, ", "))
}

// SimulateOption changes how Plan.Simulate simulates.
type SimulateOption func(*simulateOptions)

type simulateOptions struct{ terminateFirst bool }

// TerminateFirstIf lets the simulation of one source that holds a full capacity reservation say the source must go
// before its replacement, when gate is set (TerminateFirstDrift, TerminateFirstRepair).
func TerminateFirstIf(gate bool) SimulateOption {
	return func(o *simulateOptions) { o.terminateFirst = o.terminateFirst || gate }
}

// Simulation is what a planning simulation found for a move's sources.
type Simulation struct {
	sources        []*Candidate
	results        pscheduling.Results
	settings       settings
	terminateFirst TerminateFirstReason
	// skipped says the simulation didn't run to an answer: a source started deleting, or the time budget ran out.
	skipped bool
}

// Simulate simulates removing sources, if the plan allows removing them (Allows): if it doesn't, the simulation places
// nothing and runs no scheduling. When one source's pods can't all be placed, it publishes why (Blocked). It simulates
// with the settings the method's facts require: a move under the Underutilized
// budget doesn't use nodes within their consolidateAfter as destinations; an eventual move plans room for blocked pods
// a controller recreates; a repair move for every pod. It records the placements; the move made from it keeps them and
// the settings, so its destinations check reruns what planning ran.
//
// With TerminateFirstIf, if the pods of one source that holds a full reservation can't all be placed, it simulates
// again in strict mode with the source's slot credited back; if every pod places then, the move removes the source
// first and lets provisioning refill the slot (RFC kubernetes-sigs/karpenter#3203). It doesn't when a non-reserved
// offering the pods could use is only transiently unavailable: the move waits for it instead.
func (p *Plan) Simulate(ctx context.Context, sources []*Candidate, opts ...SimulateOption) (*Simulation, error) {
	if !p.Allows(ctx, sources...) {
		return &Simulation{sources: sources, skipped: true}, nil
	}
	s, err := p.simulate(ctx, sources, opts...)
	if err == nil && len(sources) == 1 && !s.AllPlaced() {
		p.Blocked(sources[0], s.Errors())
	}
	return s, err
}

// simulate is Simulate's simulation.
func (p *Plan) simulate(ctx context.Context, sources []*Candidate, opts ...SimulateOption) (*Simulation, error) {
	o := simulateOptions{}
	for _, opt := range opts {
		opt(&o)
	}
	ctx, cancel := p.simulationContext(ctx)
	defer cancel()
	s := &Simulation{sources: sources, settings: settingsFor(p.facts, rand.Uint64())}
	results, err := p.pass.planning.simulate(ctx, nil, simulation{settings: s.settings, record: true}, sources...)
	if done, err := p.skipped(ctx, s, err); done {
		return s, err
	}
	s.results = results
	if results.AllNonPendingPodsScheduled() || !o.terminateFirst || len(sources) != 1 {
		return s, nil
	}
	c := sources[0]
	id := c.Labels()[cloudprovider.ReservationIDLabel]
	if c.CapacityType() != v1.CapacityTypeReserved || id == "" || awaitsTransientCapacity(ctx, p.pass.reader.CloudProvider, c) {
		return s, nil
	}
	credited := s.settings
	credited.credited = []string{id}
	tf, err := p.pass.planning.simulate(ctx, nil, simulation{settings: credited, record: true}, sources...)
	if done, err := p.skipped(ctx, s, err); done {
		return s, err
	}
	if tf.AllNonPendingPodsScheduled() {
		s.results, s.settings, s.terminateFirst = tf, credited, TerminateFirstNoReservedCapacity
	}
	return s, nil
}

// skipped reports whether a simulation's error ends it without an answer, and the error to return: a source that
// started deleting, or the time budget running out mid-simulation, which stops the method's loop (Each) before the
// item it was simulating.
func (p *Plan) skipped(ctx context.Context, s *Simulation, err error) (bool, error) {
	switch {
	case err == nil:
		return false, nil
	case errors.Is(err, errCandidateDeleting):
		s.skipped = true
		return true, nil
	case errors.Is(err, context.DeadlineExceeded) && p.facts.Search && p.pass.outOfTime():
		s.skipped, p.interrupted = true, true
		return true, nil
	default:
		return true, err
	}
}

// simulationContext is ctx with the time budget's deadline when it runs on the real clock, so that a simulation in
// progress stops when the budget runs out. On any other clock (tests) a simulation runs to its end, and Each checks
// the budget between items.
func (p *Plan) simulationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline := p.pass.timeBudgetDeadline()
	if _, real := p.pass.reader.Clock.(clock.RealClock); real && p.facts.Search && !deadline.IsZero() {
		return context.WithDeadline(ctx, deadline)
	}
	return ctx, func() {}
}

// AllPlaced reports whether every pod of the sources, and every pending pod, has somewhere to go.
func (s *Simulation) AllPlaced() bool { return !s.skipped && s.results.AllNonPendingPodsScheduled() }

// Errors says why pods have nowhere to go, as the sentence Simulate publishes for one source: "" if every pod has
// somewhere, or the simulation didn't run to an answer.
func (s *Simulation) Errors() string {
	if s.skipped {
		return ""
	}
	if why := s.results.NonPendingPodSchedulingErrors(); why != "" {
		return pretty.Sentence(why)
	}
	return ""
}

// NewNodeClaims are the new NodeClaims the simulation needs, in order.
func (s *Simulation) NewNodeClaims() []*pscheduling.NodeClaim { return s.results.NewNodeClaims }

// MoveOption changes the move a simulation makes.
type MoveOption func(*moveOptions)

type moveOptions struct {
	launches    []*pscheduling.NodeClaim
	launching   bool
	removeFirst TerminateFirstReason
	launchCap   *float64
}

// Launching launches these NodeClaims, narrowed from the simulation's, instead of the simulation's.
func Launching(ncs ...*pscheduling.NodeClaim) MoveOption {
	return func(o *moveOptions) { o.launches, o.launching = ncs, true }
}

// RemoveFirst removes the sources before anything launches, for reason: the simulation's NodeClaims are the move's
// refills, which provisioning launches once the sources are gone (legacy repair).
func RemoveFirst(reason TerminateFirstReason) MoveOption {
	return func(o *moveOptions) { o.removeFirst = reason }
}

// Move is the move the simulation planned: it removes the sources, adds the NodeClaims the simulation needs, unbinds
// the sources' pods and binds them where the simulation placed them. A terminate-first move adds nothing: the
// simulation's NodeClaims are its refills, which provisioning launches once the sources are gone.
func (s *Simulation) Move(opts ...MoveOption) *Move {
	o := moveOptions{}
	for _, opt := range opts {
		opt(&o)
	}
	launches := s.results.NewNodeClaims
	if o.launching {
		launches = o.launches
	}
	m := Delete(s.sources...)
	m.TerminateFirst, m.settings = s.terminateFirst, &s.settings
	if o.removeFirst != "" && m.TerminateFirst == "" {
		m.TerminateFirst = o.removeFirst
	}
	if m.TerminateFirst != "" {
		m.Refills, launches = s.results.NewNodeClaims, nil
	}
	if o.launchCap != nil {
		m.launchCap = &launchCap{max: *o.launchCap, refills: len(m.Refills) > 0}
		if !m.launchCap.refills && len(launches) > 0 {
			m.launchCap.unfit = capLaunches(*o.launchCap, launches)
		}
	}
	for _, nc := range launches {
		m.Actions = append(m.Actions, Action{Kind: AddNode, Launch: &Launch{NodeClaim: nc}})
	}
	moving := sets.New(lo.Map(m.Of(UnbindPod), func(a Action, _ int) types.UID { return a.Pod.UID })...)
	m.Actions = append(m.Actions, bindActions(s.results, moving)...)
	// The simulation's new NodeClaims are the move's launches, in order, when it launches as many.
	launchOf := map[string]int{}
	if len(launches) == len(s.results.NewNodeClaims) {
		for i, nc := range s.results.NewNodeClaims {
			launchOf[nc.Hostname()] = i
		}
	}
	m.setRecord(newPlacementRecord(s.results, moving.Union(m.pendingPods())).withLaunches(launchOf))
	return m
}

// bindActions are a bind-pod action for each of the moving pods the simulation placed, in order.
func bindActions(results pscheduling.Results, moving sets.Set[types.UID]) []Action {
	var out []Action
	for _, en := range results.ExistingNodes {
		for _, p := range en.Pods {
			if moving.Has(p.UID) {
				out = append(out, Action{Kind: BindPod, Pod: p, Node: NodeKey(en.StateNode), Dest: en.StateNode, Pending: p.Spec.NodeName == ""})
			}
		}
	}
	for i, nc := range results.NewNodeClaims {
		for _, p := range nc.Pods {
			if moving.Has(p.UID) {
				out = append(out, Action{Kind: BindPod, Pod: p, Node: newNodeName(i), Pending: p.Spec.NodeName == ""})
			}
		}
	}
	return out
}

// awaitsTransientCapacity reports whether the candidate's NodePool has a non-reserved offering that is only
// transiently unavailable (Compatible but not Available) and that every pod that would move could use.
func awaitsTransientCapacity(ctx context.Context, cp cloudprovider.CloudProvider, c *Candidate) bool {
	// The simulation drops instance types with no Available offering, so look them up.
	its, err := cp.GetInstanceTypes(ctx, c.NodePool)
	if err != nil {
		// A fallback that may come back can't be ruled out, so wait.
		log.FromContext(ctx).Error(serrors.Wrap(fmt.Errorf("getting instance types, %w", err), "NodePool", klog.KObj(c.NodePool)), "waiting instead of terminating first")
		return true
	}
	nct := pscheduling.NewNodeClaimTemplate(c.NodePool)
	reqs := lo.Map(c.reschedulablePods, func(p *corev1.Pod, _ int) scheduling.Requirements { return scheduling.NewStrictPodRequirements(p) })
	for _, it := range its {
		if !nct.Requirements.IsCompatible(it.Requirements, scheduling.AllowUndefined(v1.WellKnownLabels)) {
			continue
		}
		for _, o := range it.Offerings {
			if o.Available || !o.Compatible || o.CapacityType() == v1.CapacityTypeReserved || !it.Requirements.Get(corev1.LabelTopologyZone).Has(o.Zone()) ||
				!nct.Requirements.IsCompatible(o.Requirements, scheduling.AllowUndefined(v1.WellKnownLabels)) {
				continue
			}
			if lo.EveryBy(reqs, func(r scheduling.Requirements) bool {
				return r.IsCompatible(it.Requirements, scheduling.AllowUndefined(v1.WellKnownLabels)) && r.IsCompatible(o.Requirements, scheduling.AllowUndefined(v1.WellKnownLabels))
			}) {
				return true
			}
		}
	}
	return false
}
