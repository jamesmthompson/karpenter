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
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// ActionKind is one of the changes a move makes to the cluster.
type ActionKind string

const (
	// AddNode: Karpenter creates a NodeClaim.
	AddNode ActionKind = "add-node"
	// CloseNode: Karpenter taints a node so kube-scheduler binds nothing new to it.
	CloseNode ActionKind = "close-node"
	// UnbindPod: Karpenter evicts a pod from a closed node through the termination controller's drain.
	UnbindPod ActionKind = "unbind-pod"
	// BindPod: kube-scheduler binds a pod; Karpenter only proposes the node.
	BindPod ActionKind = "bind-pod"
	// RemoveNode: Karpenter deletes an empty node's NodeClaim.
	RemoveNode ActionKind = "remove-node"
	// RebootNode: repair hands a node to the reboot controller, which reboots it in place.
	RebootNode ActionKind = "reboot-node"
)

// Action is one change a move makes.
type Action struct {
	Kind ActionKind
	// Source is the node a close-node, remove-node or reboot-node action acts on.
	Source *Candidate
	// Launch is the NodeClaim an add-node action creates.
	Launch *Launch
	// Pod is the pod a bind-pod or unbind-pod action moves.
	Pod *corev1.Pod
	// Node is the destination of a bind-pod action (NodeKey of an existing node, or NewNodeName(i) for the move's i-th
	// new node) or the source of an unbind-pod action.
	Node string
	// Dest is the existing node a bind-pod action binds its pod to, or nil when the pod goes to a new node.
	Dest *state.StateNode
	// Pending marks a bind-pod action for a pending pod.
	Pending bool
}

const newNodePrefix = "new-node/"

// newNodeName is the placeholder for the i-th node a move's pods are planned onto: its launches, then its refills.
func newNodeName(i int) string { return newNodePrefix + strconv.Itoa(i) }

// IsNewNode reports whether an action's node is a placeholder for a new node.
func IsNewNode(name string) bool { return strings.HasPrefix(name, newNodePrefix) }

// newNodeIndex is i for NewNodeName(i).
func newNodeIndex(name string) (int, bool) {
	i, err := strconv.Atoi(strings.TrimPrefix(name, newNodePrefix))
	return i, IsNewNode(name) && err == nil
}

// Launch is a NodeClaim a move creates, as the simulation planned it.
type Launch struct {
	*pscheduling.NodeClaim
	// Name is the created NodeClaim's name, once step 1 created it.
	Name string
	// Initialized: step 2 saw the NodeClaim initialized.
	Initialized bool
}

// TerminateFirstReason is why a move removes its sources before what replaces them launches.
type TerminateFirstReason string

const (
	// TerminateFirstNoReservedCapacity: the replacement has no reserved capacity to launch into except the slot the
	// node holds in a full capacity reservation.
	TerminateFirstNoReservedCapacity TerminateFirstReason = disruptionmetrics.TerminateFirstNoReservedCapacity
	// TerminateFirstStaticAtLimit: a static NodePool at its node limit can't launch the replacement beside the node.
	TerminateFirstStaticAtLimit TerminateFirstReason = disruptionmetrics.TerminateFirstStaticAtLimit
	// TerminateFirstLegacyRepair: legacy node repair deletes the node and lets provisioning replace it.
	TerminateFirstLegacyRepair TerminateFirstReason = disruptionmetrics.TerminateFirstLegacyRepair
)

// explanation says in plain words why the node goes before its replacement, and is empty when it doesn't.
func (r TerminateFirstReason) explanation() string {
	switch r {
	case TerminateFirstNoReservedCapacity:
		return "its capacity reservation is full"
	case TerminateFirstStaticAtLimit:
		return "its NodePool is at its node limit"
	case TerminateFirstLegacyRepair:
		return "legacy node repair deletes it before it is replaced"
	default:
		return string(r)
	}
}

// Decision is what a move does to its sources.
type Decision string

const (
	NoOpDecision           Decision = disruptionmetrics.NoOpDecision
	ReplaceDecision        Decision = disruptionmetrics.ReplaceDecision
	DeleteDecision         Decision = disruptionmetrics.DeleteDecision
	TerminateFirstDecision Decision = disruptionmetrics.TerminateFirstDecision
	RebootDecision         Decision = disruptionmetrics.RebootDecision
	// ApprovedDecision and RejectedDecision label the Balanced score's verdict on a move.
	ApprovedDecision Decision = disruptionmetrics.ApprovedDecision
	RejectedDecision Decision = disruptionmetrics.RejectedDecision
)

// Move is an ordered list of actions, with the facts of the method that made it. The framework derives everything
// else from them: its checks, footprint, savings, steps and undo. A method builds one with Simulation.Move, Delete,
// Reboot or ReplaceFromTemplate and may set DrainWithin; its checks and Finisher read Sources, Launches, CreatedAt,
// RemovedAny, IsReboot and DrainBound. The rest is for the framework and its tests.
type Move struct {
	ID        uuid.UUID
	CreatedAt time.Time
	// Facts are the facts of the method that made the move.
	Facts   Facts
	Actions []Action
	// TerminateFirst is why the move removes its sources before anything launches, or "".
	TerminateFirst TerminateFirstReason
	// Refills are the NodeClaims provisioning launches after a terminate-first move removes its sources (reactive
	// provisioning, or static provisioning refilling a static NodePool). The move doesn't launch them, but its pods
	// are planned onto them, after its launches (NewNodeName).
	Refills []*pscheduling.NodeClaim
	// DrainWithin bounds the drain of each source: its deadline is the drain's start plus this. nil leaves the bound
	// to the class (the NodeClaim's terminationGracePeriod for an eventual move; none for a graceful one).
	DrainWithin *time.Duration
	// Score breaks ranking ties: the lowest Balanced score of the move at generation, 0 for a move no Balanced score
	// judged.
	Score float64

	// settings are how the move's pods are simulated, kept from the simulation that planned it; nil for a move no
	// simulation planned, which is simulated with its method's settings (settingsFor) and a tie order from its ID.
	settings *settings

	// method is the method that made the move; its ShouldDisrupt is the sources check's filter. Plan.Add sets it.
	method Method

	mu sync.Mutex
	// claimed are existing nodes a passing destinations check placed the move's pods on.
	claimed sets.Set[string]
	// pdbs are the PodDisruptionBudgets of the pods the move evicts, by namespace/name, read when the executor admitted
	// its drain (Executor.admitDrain), and not changed after.
	pdbs sets.Set[string]
	// progress is how far steps 2 and 3 have got (steps.go).
	progress progress
	// record is where the last simulation for the move placed its pods, for the next destinations check to replay.
	record *placementRecord
}

// simulationSettings are the settings the move's pods are simulated with.
func (m *Move) simulationSettings() settings {
	if m.settings != nil {
		return *m.settings
	}
	// The ID is random, so it gives the move a random tie order of its own that every check of the move shares.
	return settingsFor(m.Facts, binary.BigEndian.Uint64(m.ID[:8]))
}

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

// Delete is a move that removes sources: it closes and removes each, and unbinds the pods that would move, with no
// destination planned. It is the move for sources with no pods to move; for sources with pods, a simulation's move
// plans their destinations (Simulation.Move).
func Delete(sources ...*Candidate) *Move {
	pods := lo.SumBy(sources, func(c *Candidate) int { return len(c.reschedulablePods) })
	m := &Move{ID: uuid.New(), Actions: make([]Action, 0, 2*len(sources)+pods)}
	for _, c := range sources {
		m.Actions = append(m.Actions, Action{Kind: CloseNode, Source: c})
	}
	for _, c := range sources {
		m.Actions = append(m.Actions, Action{Kind: RemoveNode, Source: c})
	}
	for _, c := range sources {
		for _, p := range c.reschedulablePods {
			m.Actions = append(m.Actions, Action{Kind: UnbindPod, Pod: p, Node: c.Key()})
		}
	}
	return m
}

// ReplaceFromTemplate is a move that replaces c with a NodeClaim of its NodePool's template, which no simulation
// planned (a static NodePool's replacement). With a terminate-first reason it removes c first and nc is its refill,
// which static provisioning launches once c is gone. Its pods' destinations are simulated by its destinations check.
func ReplaceFromTemplate(c *Candidate, nc *pscheduling.NodeClaim, tf TerminateFirstReason) *Move {
	m := Delete(c)
	m.TerminateFirst = tf
	if tf != "" {
		m.Refills = []*pscheduling.NodeClaim{nc}
		return m
	}
	m.Actions = append(m.Actions, Action{Kind: AddNode, Launch: &Launch{NodeClaim: nc}})
	return m
}

// Reboot is a move that hands a node to the reboot controller.
func Reboot(c *Candidate) *Move {
	return &Move{ID: uuid.New(), Actions: []Action{{Kind: RebootNode, Source: c}}}
}

// sourceState is how far a move has got with one of its sources.
type sourceState int

const (
	// sourceActive: the move still owns the source, and hasn't removed it.
	sourceActive sourceState = iota
	// sourceRemoved: the move deleted the source's NodeClaim.
	sourceRemoved
	// sourceTakenOver: another controller deleted the source's NodeClaim first, and owns its drain.
	sourceTakenOver
	// sourceReopened: the move gave the source back (it wasn't empty at step 3, and the move unbinds nothing).
	sourceReopened
)

// progress is how far steps 2 and 3 have got with a move: when step 1 closed the sources, when the drain started,
// each source's state and drain deadline. Only the move's reconcile writes it, one at a time.
type progress struct {
	closedAt   time.Time
	drainStart time.Time
	sources    map[string]sourceState
	// deadlines are the drain deadlines stamped on the sources' NodeClaims when step 2 started, by key; a source
	// without one has no deadline.
	deadlines map[string]*time.Time
	// resumed: the move resumes a drain a restart interrupted, and its checks before step 2 haven't run again.
	resumed bool
	// stopped: the move stopped, and its sources are being given back.
	stopped bool
}

func (m *Move) sourceState(c *Candidate) sourceState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.progress.sources[c.Key()]
}

func (m *Move) setSourceState(c *Candidate, s sourceState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.progress.sources == nil {
		m.progress.sources = map[string]sourceState{}
	}
	m.progress.sources[c.Key()] = s
}

// deadline is the drain deadline of a source, or nil.
func (m *Move) deadline(c *Candidate) *time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.progress.deadlines[c.Key()]
}

// ActiveSources are the sources the move still owns: not removed, taken over or given back.
func (m *Move) ActiveSources() []*Candidate {
	return lo.Filter(m.Sources(), func(c *Candidate, _ int) bool { return m.sourceState(c) == sourceActive })
}

// RemovedAny reports whether the move removed any of its sources.
func (m *Move) RemovedAny() bool {
	return lo.SomeBy(m.Sources(), func(c *Candidate) bool { return m.sourceState(c) == sourceRemoved })
}

// keepSources drops the sources not in keep, with the pods they would unbind and bind: step 1 goes on with the sources
// it closed. Other moves read the footprint under the executor's lock, so it is called under that lock.
func (m *Move) keepSources(keep []*Candidate) {
	kept := sets.New(lo.Map(keep, func(c *Candidate, _ int) string { return c.Key() })...)
	dropped := sets.New[types.UID]()
	for _, a := range m.Of(UnbindPod) {
		if !kept.Has(a.Node) {
			dropped.Insert(a.Pod.UID)
		}
	}
	m.Actions = lo.Reject(m.Actions, func(a Action, _ int) bool {
		return ((a.Kind == RemoveNode || a.Kind == CloseNode) && !kept.Has(a.Source.Key())) || ((a.Kind == UnbindPod || a.Kind == BindPod) && dropped.Has(a.Pod.UID))
	})
}

// Results are the move's add-node and bind-pod actions in the form the provisioner records: the existing nodes the
// move binds pods to, with those pods, and the NodeClaims it adds, with the pods it binds to each. Step 1 records and
// nominates from them.
func (m *Move) results() pscheduling.Results {
	launches := m.Launches()
	out := pscheduling.Results{PodErrors: map[*corev1.Pod]error{}}
	existing := map[string]*pscheduling.ExistingNode{}
	newPods := make([][]*corev1.Pod, len(launches))
	for _, a := range m.Of(BindPod) {
		if i, ok := newNodeIndex(a.Node); ok {
			if i < len(launches) {
				newPods[i] = append(newPods[i], a.Pod)
			}
			continue
		}
		if a.Dest == nil {
			continue
		}
		en, ok := existing[a.Node]
		if !ok {
			en = &pscheduling.ExistingNode{StateNode: a.Dest}
			existing[a.Node] = en
			out.ExistingNodes = append(out.ExistingNodes, en)
		}
		en.Pods = append(en.Pods, a.Pod)
	}
	for i, l := range launches {
		nc := *l.NodeClaim
		nc.Pods = newPods[i]
		out.NewNodeClaims = append(out.NewNodeClaims, &nc)
	}
	return out
}

// logValues are the move's key-value pairs for a log line.
func (m *Move) logValues() []any {
	sources, launches := m.Sources(), m.Launches()
	return []any{
		"decision", m.Decision(),
		"disrupted-node-count", len(sources),
		"replacement-node-count", len(launches),
		"pod-count", lo.SumBy(sources, func(c *Candidate) int { return len(c.reschedulablePods) }),
		"disrupted-nodes", lo.Map(sources, func(c *Candidate, _ int) any {
			return map[string]any{"Node": klog.KObj(c.Node), "NodeClaim": klog.KObj(c.NodeClaim),
				"instance-type": c.Labels()[corev1.LabelInstanceTypeStable], "capacity-type": c.Labels()[v1.CapacityTypeLabelKey]}
		}),
		"replacement-nodes", lo.Map(launches, func(l *Launch, _ int) any {
			out := map[string]any{"capacity-type": launchCapacityType(l.Requirements.Get(v1.CapacityTypeLabelKey))}
			if len(launches) == 1 {
				out["instance-types"] = pscheduling.InstanceTypeList(l.InstanceTypeOptions)
			}
			return out
		}),
	}
}

// DrainBound is how long the drain of a source may take before what it couldn't evict is deleted, or nil for no
// deadline. A graceful move has none: it gives up after the drain timeout instead. An eventual move is bounded by the
// NodeClaim's terminationGracePeriod, and any move by DrainWithin, whichever is shorter.
func (m *Move) DrainBound(src *Candidate) *time.Duration {
	if m.Facts.Class == Graceful {
		return nil
	}
	var bound *time.Duration
	if tgp := src.NodeClaim.Spec.TerminationGracePeriod; tgp != nil {
		bound = lo.ToPtr(tgp.Duration)
	}
	if b := m.DrainWithin; b != nil && (bound == nil || *b < *bound) {
		bound = b
	}
	return bound
}

// Of returns the move's actions of a kind.
func (m *Move) Of(kind ActionKind) []Action {
	return lo.Filter(m.Actions, func(a Action, _ int) bool { return a.Kind == kind })
}

// Sources are the nodes the move closes, in order.
func (m *Move) Sources() []*Candidate {
	seen := map[*Candidate]bool{}
	var out []*Candidate
	for _, a := range m.Actions {
		if (a.Kind == CloseNode || a.Kind == RemoveNode || a.Kind == RebootNode) && !seen[a.Source] {
			seen[a.Source] = true
			out = append(out, a.Source)
		}
	}
	return out
}

// Launches are the NodeClaims the move adds, in order.
func (m *Move) Launches() []*Launch {
	return lo.FilterMap(m.Actions, func(a Action, _ int) (*Launch, bool) { return a.Launch, a.Kind == AddNode })
}

// newNodes are the NodeClaims the move's pods are planned onto: its launches, then its refills.
func (m *Move) newNodes() []*pscheduling.NodeClaim {
	return append(lo.Map(m.Launches(), func(l *Launch, _ int) *pscheduling.NodeClaim { return l.NodeClaim }), m.Refills...)
}

// IsReboot reports whether the move reboots its source instead of removing it.
func (m *Move) IsReboot() bool { return len(m.Of(RebootNode)) > 0 }

// pendingPods are the UIDs of the pending pods the move binds.
func (m *Move) pendingPods() sets.Set[types.UID] {
	out := sets.New[types.UID]()
	for _, a := range m.Of(BindPod) {
		if a.Pending {
			out.Insert(a.Pod.UID)
		}
	}
	return out
}

// placesPendingPods reports whether the move binds at least one pending pod.
func (m *Move) placesPendingPods() bool {
	return lo.ContainsBy(m.Actions, func(a Action) bool { return a.Kind == BindPod && a.Pending })
}

// Decision is what the move does to its sources.
func (m *Move) Decision() Decision {
	sources, launches := len(m.Sources()), len(m.Launches())
	switch {
	case sources > 0 && m.IsReboot():
		return RebootDecision
	case sources > 0 && launches > 0:
		return ReplaceDecision
	case sources > 0 && m.TerminateFirst != "":
		return TerminateFirstDecision
	case sources > 0:
		return DeleteDecision
	default:
		return NoOpDecision
	}
}

// Savings is the move's expected hourly saving: its sources' prices minus the least its launches can cost. A reboot
// keeps its instance, so it saves nothing. It is the one savings definition: ranking, the Balanced score and reports
// use it.
func (m *Move) Savings() float64 {
	if m.IsReboot() {
		return 0
	}
	return SumPrice(m.Sources()) - lo.SumBy(m.Launches(), func(l *Launch) float64 { return CheapestLaunchPrice(l.NodeClaim) })
}

// disruptionCost sums the sources' RescheduleDisruptionCost.
func (m *Move) disruptionCost() float64 {
	return lo.SumBy(m.Sources(), func(c *Candidate) float64 { return c.RescheduleDisruptionCost })
}

// SumPrice sums the hourly price of candidates.
func SumPrice(candidates []*Candidate) float64 {
	return lo.SumBy(candidates, func(c *Candidate) float64 { return c.Price })
}

// String names the move in logs and events.
func (m *Move) String() string {
	sources := strings.Join(lo.Map(m.Sources(), func(c *Candidate, _ int) string { return c.Name() }), ", ")
	launches := len(m.Launches())
	plural := lo.Ternary(launches == 1, "replacement", "replacements")
	if m.Facts.Reason == "" {
		if launches > 0 {
			return fmt.Sprintf("%s: [%s] -> [%d %s]", m.Decision(), sources, launches, plural)
		}
		return fmt.Sprintf("%s: [%s]", m.Decision(), sources)
	}
	nodePools := strings.Join(lo.Uniq(lo.FilterMap(m.Sources(), func(c *Candidate, _ int) (string, bool) {
		return lo.TernaryF(c.NodePool == nil, func() string { return "" }, func() string { return c.NodePool.Name }), c.NodePool != nil
	})), ",")
	if launches > 0 {
		return fmt.Sprintf("%s/%s: %s: nodepools=[%s]: [%s] -> [%d %s] (savings: $%.2f)", m.Facts.Reason, m.ID, m.Decision(), nodePools, sources, launches, plural, m.Savings())
	}
	return fmt.Sprintf("%s/%s: %s: nodepools=[%s]: [%s] (savings: $%.2f)", m.Facts.Reason, m.ID, m.Decision(), nodePools, sources, m.Savings())
}

// stringForNode names the move as one of its sources sees it: the move, or for a move with several sources, the
// node and how many there are.
func (m *Move) stringForNode(c *Candidate) string {
	if n := len(m.Sources()); n != 1 {
		return fmt.Sprintf("%s: [%s] (part of %d-node consolidation)", m.Decision(), c.Name(), n)
	}
	return m.String()
}

// SameAs reports whether o makes the same changes as m, whichever method made each: the same sources, the same
// launches (NodePool, requirements and instance types) and refills, terminate-first or not, and the same pods bound
// and unbound to the same nodes.
func (m *Move) SameAs(o *Move) bool {
	return m.changes() == o.changes()
}

// changes describes the changes a move makes, for SameAs: its sources and pod actions sorted, its launches in order
// (a pod's new node is its launch's index).
func (m *Move) changes() string {
	sources := lo.Map(m.Sources(), func(c *Candidate, _ int) string { return c.Key() })
	launches := lo.Map(m.Launches(), func(l *Launch, _ int) string {
		its := lo.Map(l.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
		slices.Sort(its)
		return l.NodePoolName + "{" + l.Requirements.String() + "}" + strings.Join(its, ",")
	})
	var pods []string
	for _, a := range m.Actions {
		if a.Pod != nil {
			pods = append(pods, string(a.Kind)+":"+string(a.Pod.UID)+">"+a.Node)
		}
	}
	slices.Sort(sources)
	slices.Sort(pods)
	return fmt.Sprintf("%v|%v|%d|%s|%v", sources, launches, len(m.Refills), m.TerminateFirst, pods)
}

// Footprint is everything a move touches that another move could also touch, derived from its actions.
type Footprint struct {
	// Sources are the keys of the nodes the move closes.
	Sources sets.Set[string]
	// Destinations are the keys of existing nodes the move binds pods to, planned or claimed by its destinations
	// check. Their free capacity is shared.
	Destinations sets.Set[string]
	// Pods are the UIDs of the pods the move binds or unbinds.
	Pods sets.Set[types.UID]
	// Limits are the NodePools the move adds nodes to and whose limits it rechecks: a move with sources and launches.
	Limits sets.Set[string]
	// PDBs are the PodDisruptionBudgets of the pods the move evicts, by namespace/name. They are read when the move's
	// drain is admitted, so they are empty until then.
	PDBs sets.Set[string]
}

// Footprint is the move's footprint.
func (m *Move) Footprint() Footprint {
	f := Footprint{Sources: sets.New[string](), Destinations: sets.New[string](), Pods: sets.New[types.UID](), Limits: sets.New[string]()}
	rechecksLimits := len(m.Sources()) > 0
	for _, a := range m.Actions {
		switch a.Kind {
		case CloseNode, RemoveNode, RebootNode:
			f.Sources.Insert(a.Source.Key())
		case AddNode:
			if rechecksLimits {
				f.Limits.Insert(a.Launch.NodePoolName)
			}
		case BindPod:
			f.Pods.Insert(a.Pod.UID)
			if !IsNewNode(a.Node) {
				f.Destinations.Insert(a.Node)
			}
		case UnbindPod:
			f.Pods.Insert(a.Pod.UID)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	f.Destinations = f.Destinations.Union(m.claimed)
	f.PDBs = m.pdbs // set once, never changed
	return f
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

// nodes is every existing node the footprint touches.
func (f Footprint) nodes() sets.Set[string] { return f.Sources.Union(f.Destinations) }

// sharesNodesOrPods reports whether two moves touch the same node or pod. Only one such move can start in a pass.
func (f Footprint) sharesNodesOrPods(o Footprint) bool {
	return f.nodes().Intersection(o.nodes()).Len() > 0 || f.Pods.Intersection(o.Pods).Len() > 0
}

// sharesLimits reports whether two moves add nodes under the same NodePool's limits and recheck them: they can both
// run, but not at the same time.
func (f Footprint) sharesLimits(o Footprint) bool { return f.Limits.Intersection(o.Limits).Len() > 0 }

// overlaps reports whether two moves must not run step 1 in parallel. Budgets are counted, not part of it.
func (f Footprint) overlaps(o Footprint) bool { return f.sharesNodesOrPods(o) || f.sharesLimits(o) }

// A planned launch has two prices. MaxLaunchPrice is the most it can cost: the cloud provider may launch any
// launchable offering its requirements allow, so any cap on what a move launches uses it. CheapestLaunchPrice is the
// least it can cost: what the move is expected to save, used only by savings, ranking and the Balanced score. To make
// launches fit a cap, narrow them with CapLaunchPrice.

// MaxLaunchPrice is the most a NodeClaim can launch at, per hour, or +Inf if it has no launchable offering.
func MaxLaunchPrice(nc *pscheduling.NodeClaim) float64 {
	offerings := launchableOfferings(nc.InstanceTypeOptions, nc.Requirements)
	if len(offerings) == 0 {
		return math.Inf(1)
	}
	return offerings.MostExpensive().Price
}

// CheapestLaunchPrice is the least a NodeClaim can launch at, per hour, or 0 if it has no launchable offering.
func CheapestLaunchPrice(nc *pscheduling.NodeClaim) float64 {
	return cheapestPrice(nc.InstanceTypeOptions, nc.Requirements)
}

// cheapestPrice is the least a launch of its with reqs can cost, per hour, or 0 if it has no launchable offering.
func cheapestPrice(its []*cloudprovider.InstanceType, reqs scheduling.Requirements) float64 {
	offerings := launchableOfferings(its, reqs)
	if len(offerings) == 0 {
		return 0
	}
	return offerings.Cheapest().Price
}

// launchableOfferings are the offerings of its that a launch with reqs can launch on.
func launchableOfferings(its []*cloudprovider.InstanceType, reqs scheduling.Requirements) cloudprovider.Offerings {
	return lo.FlatMap(its, func(it *cloudprovider.InstanceType, _ int) []*cloudprovider.Offering {
		return it.Offerings.Launchable().Compatible(reqs)
	})
}

// CapLaunchPrice narrows NodeClaims so that together the most they can launch at is at most max, per hour. Each gets
// its cheapest launch price plus an equal share of what max leaves over all their cheapest prices; one NodeClaim gets
// max. A NodeClaim drops the instance types whose launchable offerings cost more than its share (keeping minValues),
// and is then pinned to spot if it allows spot and on-demand and has a spot offering, so a spot shortage fails the
// launch instead of falling back to dearer on-demand. It returns an error if one has nothing left. Launch the result
// with Launching.
func CapLaunchPrice(max float64, ncs ...*pscheduling.NodeClaim) ([]*pscheduling.NodeClaim, error) {
	cheapest := lo.Map(ncs, func(nc *pscheduling.NodeClaim, _ int) float64 { return CheapestLaunchPrice(nc) })
	share := (max - lo.Sum(cheapest)) / float64(len(ncs))
	return lo.MapErr(ncs, func(nc *pscheduling.NodeClaim, i int) (*pscheduling.NodeClaim, error) {
		bound := lo.Ternary(len(ncs) == 1, max, cheapest[i]+share)
		// The filter keeps prices under its bound: the next float up keeps a price equal to it.
		capped, err := nc.RemoveInstanceTypeOptionsByPriceAndMinValues(nc.Requirements, math.Nextafter(bound, math.Inf(1)))
		if err != nil {
			return nil, err
		}
		pinToSpot(capped)
		return capped, nil
	})
}

// pinToSpot requires spot for a launch that allows spot and on-demand and has a launchable spot offering.
func pinToSpot(nc *pscheduling.NodeClaim) {
	ct := nc.Requirements.Get(v1.CapacityTypeLabelKey)
	if cloudprovider.HasCapacityTypeClass(ct, cloudprovider.CapacityTypeClassSpot) &&
		cloudprovider.HasCapacityTypeClass(ct, cloudprovider.CapacityTypeClassOnDemand) && hasSpotOffering(nc) {
		nc.Requirements.Add(scheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeSpot))
	}
}

func hasSpotOffering(nc *pscheduling.NodeClaim) bool {
	return lo.ContainsBy(nc.InstanceTypeOptions, func(it *cloudprovider.InstanceType) bool {
		return it.Offerings.Launchable().Compatible(nc.Requirements).HasCompatible(cloudprovider.CapacityTypeClassRequirements(cloudprovider.CapacityTypeClassSpot))
	})
}

// launchCapacityType names a launch's capacity type in logs: the one type it allows, or the class of the types it
// allows, in precedence order.
func launchCapacityType(requirement *scheduling.Requirement) string {
	for _, class := range cloudprovider.CapacityTypeClassPrecedence {
		allowed := lo.Filter(cloudprovider.CapacityTypesOf(class), func(ct string, _ int) bool { return requirement.Has(ct) })
		if len(allowed) == 1 {
			return allowed[0]
		}
		if len(allowed) > 1 {
			return string(class)
		}
	}
	return v1.CapacityTypeOnDemand
}
