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
	"math"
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
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// ActionKind is one of the changes a move makes to the cluster.
type ActionKind string

const (
	// AddNode: Karpenter creates a NodeClaim, and the NodeClaim lifecycle controller launches an instance for it.
	AddNode ActionKind = "add-node"
	// CloseNode: Karpenter taints the node with the disruption taint, so that kube-scheduler binds no new pods to it,
	// before the move's add-node actions.
	CloseNode ActionKind = "close-node"
	// RemoveNode: Karpenter deletes the node's NodeClaim once the node is empty, for a move that drains its sources
	// itself (drainsFirst), or once the move's new nodes are initialized, for one that leaves the drain to the
	// termination controller. The termination controller then terminates the node.
	RemoveNode ActionKind = "remove-node"
	// BindPod: kube-scheduler binds a pod to a node. Karpenter only proposes the destination.
	BindPod ActionKind = "bind-pod"
	// UnbindPod: the termination controller evicts a pod from a node it is draining.
	UnbindPod ActionKind = "unbind-pod"
	// RebootNode: Karpenter hands the node to the reboot controller, which reboots it in place. Repair uses it.
	RebootNode ActionKind = "reboot-node"
)

// Action is one change a move makes. The queue executes the add-node, remove-node and reboot-node actions; the move's
// footprint and predicate read all of them.
type Action struct {
	Kind ActionKind
	// Source is the node a remove-node or reboot-node action acts on.
	Source *Candidate
	// Launch is the NodeClaim an add-node action creates.
	Launch *Replacement
	// Pod is the pod a bind-pod or unbind-pod action moves.
	Pod *corev1.Pod
	// Node is the destination of a bind-pod action (NodeKey of an existing node, or NewNodeName(i) for the move's i-th
	// add-node action) or the source of an unbind-pod action.
	Node string
	// Dest is the existing node a bind-pod action binds its pod to, or nil when the pod goes to a new node. The queue
	// nominates it.
	Dest *state.StateNode
	// Pending marks a bind-pod action for a pending pod.
	Pending bool
}

// NewNodeName is the placeholder for the i-th node a move adds.
func NewNodeName(i int) string { return fmt.Sprintf("%s%d", newNodePrefix, i) }

// IsNewNode reports whether an action's node is a placeholder for a node the move adds.
func IsNewNode(name string) bool { return strings.HasPrefix(name, newNodePrefix) }

// newNodeIndex is i for NewNodeName(i).
func newNodeIndex(name string) (int, bool) {
	i, err := strconv.Atoi(strings.TrimPrefix(name, newNodePrefix))
	return i, IsNewNode(name) && err == nil
}

const newNodePrefix = "new-node/"

// NodeKey names an existing node in actions and footprints: its provider ID, or its NodeClaim if it hasn't launched.
func NodeKey(n *state.StateNode) string {
	if id := n.ProviderID(); id != "" {
		return id
	}
	if n.NodeClaim != nil {
		return "nodeclaim/" + n.NodeClaim.Name
	}
	return "node/" + n.Name()
}

// Generator is what made a move: a disruption method or the provisioning copy. A move keeps a
// reference to it and asks it for the facts every move it makes shares.
type Generator interface {
	// Reason is the reason the moves are reported under: their events, metrics, log lines and the DisruptionReason
	// condition on their NodeClaims. Behavior a reason has of its own keys on it too, such as drift's back-off. Provisioning
	// moves have none.
	Reason() v1.DisruptionReason
	// BudgetReason is the reason whose NodePool disruption budgets the moves count against. It is usually Reason, but a
	// method may share another reason's budget without sharing anything else of it. Provisioning moves have none.
	BudgetReason() v1.DisruptionReason
	// Class is the disruption class the moves' sources are checked with (graceful, eventual or repair).
	Class() string
	// ConsolidationType labels consolidation moves' metrics: "empty", "single" or "multi"; "" for other moves.
	ConsolidationType() string
	// Priority is the bits the moves set in their priority vector (order.go).
	Priority() Priority
	// Delay is how long the moves wait, after they are generated, before they are first checked.
	Delay() time.Duration
}

// MoveKind classifies a move by what it changes.
type MoveKind string

const (
	// ProvisioningMove adds nodes for pending pods or binds them to existing nodes. It deletes nothing.
	ProvisioningMove MoveKind = "provisioning"
	// ConsolidationMove deletes or replaces nodes to save cost.
	ConsolidationMove MoveKind = "consolidation"
	// DisruptionMove deletes, replaces or reboots nodes for a reason other than cost (drift, repair).
	DisruptionMove MoveKind = "disruption"
)

// Move is an ordered list of actions with everything needed to rank, check, execute, label and report it. The
// generator that builds a move sets its actions and predicate; the move asks its generator for everything else. The
// queue executes the move from its actions alone.
type Move struct {
	ID        uuid.UUID
	CreatedAt time.Time
	// Generator made the move. Reason, BudgetReason, Class, ConsolidationType, Priority and Delay come from it.
	Generator Generator

	Actions              []Action
	TerminateFirstReason TerminateFirstReason
	// Refills are the NodeClaims provisioning launches after a terminate-first move deletes its sources: reactive
	// provisioning for the pods its simulation placed on new nodes, or static provisioning refilling a static NodePool.
	// The move doesn't launch them, but its pods are planned onto them: its bind-pod actions name them after its
	// launches (NewNodeName), and the destinations check judges against them as it does against launches.
	Refills []*pscheduling.NodeClaim

	// Score breaks ties in ExecutionOrder: the lowest score BalancedVerdict gave the move when its generator approved
	// it, in the NodePools the generator's scope judges. A move no Balanced score judged (emptiness, drift, repair,
	// provisioning, consolidation in other NodePools) scores 0.
	Score float64

	// Predicate is checked before each of the move's steps. A failing check stops the move, and the queue cleans up
	// its earlier writes. It holds every check the move's actions require (requiredChecks), which the constructors
	// add, and the checks its generator adds for its reason. Every move has at least one check; a move that is
	// deliberately not rechecked says so with NotRechecked.
	Predicate []Check

	// savings is cached once computed (savingsKnown); keepSources forgets it.
	savings      float64
	savingsKnown bool

	succeeded bool
	mu        sync.Mutex
	// claimed are existing nodes a passing destinations check placed the move's pods on. They are part of the
	// footprint from then on.
	claimed sets.Set[string]
	// placed are source pods the move didn't plan for that a destinations check found a place for.
	// Before step 3 they are evicted with the rest.
	placed sets.Set[types.UID]
	// record is where the last simulation for the move placed its pods, which the next destinations check replays
	// (placementRecord), or nil.
	record *placementRecord
	// progress is how far the queue has got with the move's steps 2 and 3 (drain.go).
	progress progress
}

// Reason is the reason the move is reported under, and that behavior of its own keys on (its generator's).
func (m *Move) Reason() v1.DisruptionReason { return m.Generator.Reason() }

// BudgetReason is the reason whose disruption budgets the move's sources count against (its generator's).
func (m *Move) BudgetReason() v1.DisruptionReason { return m.Generator.BudgetReason() }

// Class is the disruption class the move's sources are checked with (its generator's).
func (m *Move) Class() string { return m.Generator.Class() }

// ConsolidationType labels consolidation moves' metrics (its generator's).
func (m *Move) ConsolidationType() string { return m.Generator.ConsolidationType() }

// Priority is the move's priority vector (its generator's).
func (m *Move) Priority() Priority { return m.Generator.Priority() }

// Delay is how long the move waits before it is first checked (its generator's).
func (m *Move) Delay() time.Duration { return m.Generator.Delay() }

// NewMove builds a move that gen made: it removes sources, adds launches, unbinds the sources' reschedulable pods, and
// binds them where results placed them. A terminateFirst reason makes it a terminate-first move: it deletes its
// sources before anything replaces them, and results' new NodeClaims are its refills.
//
// Its predicate is the checks its actions require (requiredChecks), with filter as the sources check's filter, and
// own, the checks gen adds for its reason. own can't leave out or replace a check the actions require: naming one is a
// programming error, so NewMove panics.
func (ch Checks) NewMove(gen Generator, filter CandidateFilter, own []Check, sources []*Candidate, launches []*Replacement,
	results pscheduling.Results, terminateFirst TerminateFirstReason) *Move {
	m := withTerminateFirst(newMove(gen, sources, launches, results), terminateFirst, results)
	m.Predicate = ch.predicate(m, filter, own)
	return m
}

// NewRebootMove builds a move that gen made that reboots one node in place. Its predicate is the checks its action
// requires and own, as NewMove's.
func (ch Checks) NewRebootMove(gen Generator, filter CandidateFilter, own []Check, source *Candidate) *Move {
	m := &Move{ID: uuid.New(), Generator: gen, Actions: []Action{{Kind: RebootNode, Source: source}}}
	m.Predicate = ch.predicate(m, filter, own)
	return m
}

// NewProvisioningMove builds a move that deletes nothing: it adds launches and binds every pod results placed. Its
// actions require no check: with no source there is no earlier step whose writes a failure would undo, and
// Provisioner.Create checks the NodePools' limits before it creates each NodeClaim. own are its checks; a move with
// none must say so with NotRechecked.
func NewProvisioningMove(gen Generator, own []Check, launches []*Replacement, results pscheduling.Results) *Move {
	m := newMove(gen, nil, launches, results)
	m.Actions = append(m.Actions, BindActions(results, func(*corev1.Pod) bool { return true })...)
	m.Predicate = requireChecks(own)
	return m
}

// newMove builds the actions of a move that gen made, with no predicate.
func newMove(gen Generator, sources []*Candidate, launches []*Replacement, results pscheduling.Results) *Move {
	m := &Move{ID: uuid.New(), Generator: gen}
	evicted := sets.New[types.UID]()
	for _, c := range sources {
		m.Actions = append(m.Actions, Action{Kind: CloseNode, Source: c})
	}
	for _, c := range sources {
		m.Actions = append(m.Actions, Action{Kind: RemoveNode, Source: c})
	}
	for _, r := range launches {
		m.Actions = append(m.Actions, Action{Kind: AddNode, Launch: r})
	}
	for _, c := range sources {
		for _, p := range c.ReschedulablePods() {
			evicted.Insert(p.UID)
			m.Actions = append(m.Actions, Action{Kind: UnbindPod, Pod: p, Node: NodeKey(c.StateNode)})
		}
	}
	m.Actions = append(m.Actions, BindActions(results, func(p *corev1.Pod) bool { return evicted.Has(p.UID) })...)
	return m
}

// withTerminateFirst makes m a terminate-first move for reason, if reason isn't "": it deletes its sources before
// anything replaces them, and the new NodeClaims of the simulation that planned it are its refills.
func withTerminateFirst(m *Move, reason TerminateFirstReason, results pscheduling.Results) *Move {
	m.TerminateFirstReason = reason
	if reason != "" {
		m.Refills = results.NewNodeClaims
	}
	return m
}

func requireChecks(predicate []Check) []Check {
	if len(predicate) == 0 {
		panic("a move must have at least one check; use NotRechecked for a move that is deliberately not rechecked")
	}
	return predicate
}

// BindActions returns a bind-pod action for each pod the simulation placed that include accepts. Pods without a node
// are marked pending.
func BindActions(results pscheduling.Results, include func(*corev1.Pod) bool) []Action {
	var out []Action
	for _, en := range results.ExistingNodes {
		for _, p := range en.Pods {
			if include(p) {
				out = append(out, Action{Kind: BindPod, Pod: p, Node: NodeKey(en.StateNode), Dest: en.StateNode, Pending: p.Spec.NodeName == ""})
			}
		}
	}
	for i, nc := range results.NewNodeClaims {
		for _, p := range nc.Pods {
			if include(p) {
				out = append(out, Action{Kind: BindPod, Pod: p, Node: NewNodeName(i), Pending: p.Spec.NodeName == ""})
			}
		}
	}
	return out
}

// Sources are the nodes the move removes or reboots, in order.
func (m *Move) Sources() []*Candidate {
	return lo.FilterMap(m.Actions, func(a Action, _ int) (*Candidate, bool) {
		return a.Source, a.Kind == RemoveNode || a.Kind == RebootNode
	})
}

// Launches are the NodeClaims the move adds, in order.
func (m *Move) Launches() []*Replacement {
	return lo.FilterMap(m.Actions, func(a Action, _ int) (*Replacement, bool) { return a.Launch, a.Kind == AddNode })
}

// newNodes are the NodeClaims the move's pods are planned onto: its launches, then its refills.
func (m *Move) newNodes() []*pscheduling.NodeClaim {
	return append(lo.Map(m.Launches(), func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim }), m.Refills...)
}

// Of returns the move's actions of a kind.
func (m *Move) Of(kind ActionKind) []Action {
	return lo.Filter(m.Actions, func(a Action, _ int) bool { return a.Kind == kind })
}

// IsReboot reports whether the move reboots its source instead of removing it.
func (m *Move) IsReboot() bool { return len(m.Of(RebootNode)) > 0 }

// PendingPods are the UIDs of the pending pods the move binds.
func (m *Move) PendingPods() sets.Set[types.UID] {
	out := sets.New[types.UID]()
	for _, a := range m.Of(BindPod) {
		if a.Pending {
			out.Insert(a.Pod.UID)
		}
	}
	return out
}

// PlacesPendingPods reports whether the move binds at least one pending pod.
func (m *Move) PlacesPendingPods() bool { return m.PendingPods().Len() > 0 }

// Kind is what the move changes, from its actions and its priority's cost bit.
func (m *Move) Kind() MoveKind {
	switch {
	case len(m.Sources()) == 0:
		return ProvisioningMove
	case m.Priority()&PriorityCost != 0:
		return ConsolidationMove
	default:
		return DisruptionMove
	}
}

// Results are the move's add-node and bind-pod actions in the form the provisioner records: the existing nodes the
// move binds pods to, with those pods, and the NodeClaims it adds, with the pods it binds to each. The queue records
// and nominates from them.
func (m *Move) Results() pscheduling.Results {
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

// A planned launch has two prices, and a rule must pick the one that matches what it promises.
//
//   - MaxLaunchPrice is the most the launch can cost: its dearest launchable offering compatible with its
//     requirements, across all its instance types and every capacity type its requirements allow. The cloud provider
//     may launch any of them: a launch that allows spot and on-demand falls back to on-demand when spot runs out. Any
//     rule that caps what a move may launch ("a replacement costs at most X") must use it.
//   - CheapestLaunchPrice is the least the launch can cost. It is what the move is expected to save, and only savings,
//     ranking and the balanced check use it. A cap checked against it holds only when the cheapest offering launches.
//
// To make a launch fit a cap, narrow it until its MaxLaunchPrice fits: drop its instance types over the cap
// (pscheduling.NodeClaim.RemoveInstanceTypeOptionsByPriceAndMinValues) and pin it to spot (PinToSpot), as
// consolidation does. Then the price the rule checked is the most the launch can cost.

// MaxLaunchPrice is the most a new NodeClaim can launch at, per hour: its dearest launchable offering compatible with
// its requirements, across all its instance types and capacity types. A NodeClaim with no such offering has no known
// bound, so it is +Inf, and every cap refuses it.
func MaxLaunchPrice(nc *pscheduling.NodeClaim) float64 {
	offerings := launchableOfferings(nc.InstanceTypeOptions, nc.Requirements)
	if len(offerings) == 0 {
		return math.Inf(1)
	}
	return offerings.MostExpensive().Price
}

// MaxLaunchCost sums MaxLaunchPrice over NodeClaims: the most they can cost together.
func MaxLaunchCost(ncs []*pscheduling.NodeClaim) float64 {
	return lo.SumBy(ncs, MaxLaunchPrice)
}

// CheapestLaunchPrice is the least a new NodeClaim can launch at, per hour: its cheapest launchable offering
// compatible with its requirements, across all its instance types. A NodeClaim with no such offering contributes 0.
// It is the price savings, ranking and the balanced check use. It is not a bound on what the launch costs: a limit
// uses MaxLaunchPrice.
func CheapestLaunchPrice(nc *pscheduling.NodeClaim) float64 {
	return cheapestLaunch(nc.InstanceTypeOptions, nc.Requirements)
}

// CheapestLaunchCost sums CheapestLaunchPrice over NodeClaims.
func CheapestLaunchCost(ncs []*pscheduling.NodeClaim) float64 {
	return lo.SumBy(ncs, CheapestLaunchPrice)
}

func cheapestLaunch(its []*cloudprovider.InstanceType, reqs scheduling.Requirements) float64 {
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

// PinToSpot requires spot for a launch that allows spot and on-demand and has a launchable spot offering, so that a
// spot shortage fails the launch instead of falling back to a dearer on-demand one. It leaves other launches alone:
// with no spot offering, the launch is on-demand anyway. Consolidation pins its replacements this way after filtering
// their instance types by their spot price.
func PinToSpot(nc *pscheduling.NodeClaim) {
	ct := nc.Requirements.Get(v1.CapacityTypeLabelKey)
	if cloudprovider.HasCapacityTypeClass(ct, cloudprovider.CapacityTypeClassSpot) &&
		cloudprovider.HasCapacityTypeClass(ct, cloudprovider.CapacityTypeClassOnDemand) && hasSpotOffering(nc) {
		nc.Requirements.Add(scheduling.NewRequirement(v1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, v1.CapacityTypeSpot))
	}
}

// DisruptionCost is the disruption cost of the move's deletions (SumDisruptionCost of its sources).
func (m *Move) DisruptionCost() float64 { return SumDisruptionCost(m.Sources()) }

// SumPrice sums the hourly price of candidates.
func SumPrice(candidates []*Candidate) float64 {
	return lo.SumBy(candidates, func(c *Candidate) float64 { return c.Price })
}

// SumDisruptionCost sums the disruption cost of deleting candidates: for each node, 1.0 plus its pods' eviction costs.
func SumDisruptionCost(candidates []*Candidate) float64 {
	return lo.SumBy(candidates, func(c *Candidate) float64 { return c.RescheduleDisruptionCost })
}

// keepSources drops the remove-node actions of sources not in keep, and the unbind-pod and bind-pod actions of their
// pods. While the move executes, the queue calls it under the executor's lock (Executor.withLock), the lock under
// which other moves read its footprint.
func (m *Move) keepSources(keep []*Candidate) {
	kept := sets.New(lo.Map(keep, func(c *Candidate, _ int) string { return NodeKey(c.StateNode) })...)
	dropped := sets.New[types.UID]()
	for _, a := range m.Of(UnbindPod) {
		if !kept.Has(a.Node) {
			dropped.Insert(a.Pod.UID)
		}
	}
	m.Actions = lo.Reject(m.Actions, func(a Action, _ int) bool {
		return ((a.Kind == RemoveNode || a.Kind == CloseNode) && !kept.Has(NodeKey(a.Source.StateNode))) || ((a.Kind == UnbindPod || a.Kind == BindPod) && dropped.Has(a.Pod.UID))
	})
	m.mu.Lock()
	m.savingsKnown = false
	m.mu.Unlock()
}

// Footprint is everything the move touches that another move could also touch, from its actions: the nodes it
// removes or reboots, the existing nodes it binds pods to (planned, or claimed by a check), the pods it binds and
// unbinds, and, if it rechecks limits, the limits of the NodePools it adds nodes to. A move that doesn't recheck limits
// (provisioning) gains nothing from waiting for another move's launches, so it holds no limits. Disruption budgets are
// counted, not held: see Executor.
func (m *Move) Footprint() Footprint {
	f := NewFootprint()
	checksLimits := lo.ContainsBy(m.Predicate, func(c Check) bool { return c.Name == CheckLimits })
	for _, a := range m.Actions {
		switch a.Kind {
		case RemoveNode, RebootNode, CloseNode:
			f.Sources.Insert(NodeKey(a.Source.StateNode))
		case AddNode:
			if checksLimits {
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
	return f
}

// Claim adds existing nodes a check placed the move's pods on to its footprint.
func (m *Move) Claim(nodes sets.Set[string]) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.claimed == nil {
		m.claimed = sets.New[string]()
	}
	m.claimed = m.claimed.Union(nodes)
}

func (m *Move) markPlaced(uids sets.Set[types.UID]) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.placed == nil {
		m.placed = sets.New[types.UID]()
	}
	m.placed = m.placed.Union(uids)
}

// placementRecord returns the move's record, or nil.
func (m *Move) placementRecord() *placementRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.record
}

// setPlacementRecord keeps a simulation's record for the next destinations check.
func (m *Move) setPlacementRecord(r *placementRecord) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.record = r
}

func (m *Move) wasPlaced(uid types.UID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.placed.Has(uid)
}

// Decision is what the move does to its sources: reboot, replace, delete, or terminate first.
func (m *Move) Decision() Decision {
	sources, launches := len(m.Sources()), len(m.Launches())
	switch {
	case sources > 0 && m.IsReboot():
		return RebootDecision
	case sources > 0 && launches > 0:
		return ReplaceDecision
	case sources > 0 && m.TerminateFirstReason != "":
		return TerminateFirstDecision
	case sources > 0:
		return DeleteDecision
	default:
		return NoOpDecision
	}
}

// SourceNodeNames returns the names of the move's sources.
func (m *Move) SourceNodeNames() []string {
	return lo.Map(m.Sources(), func(c *Candidate, _ int) string { return c.Name() })
}

// SourceCost sums Price across the move's sources.
func (m *Move) SourceCost() float64 { return SumPrice(m.Sources()) }

// Savings is the expected hourly saving of the move's actions: its sources' price minus its launches' price
// (CheapestLaunchCost). A reboot keeps the instance, so it saves nothing. It is computed once, from the prices at
// generation, the first time it is asked for, and again after keepSources drops sources; a generator must not change
// the move's launches after that. It orders and reports moves; the balanced check computes the savings it judges from
// current prices.
// Unknown prices degrade silently: an unpriceable source node carries Price 0
// (see disruptionutils.ResolveOfferingPrice) and deflates savings, while a
// replacement with no launchable compatible offering contributes 0 to
// destination cost and inflates them.
func (m *Move) Savings() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.savingsKnown {
		m.savings, m.savingsKnown = 0, true
		if !m.IsReboot() {
			m.savings = m.SourceCost() - CheapestLaunchCost(lo.Map(m.Launches(), func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim }))
		}
	}
	return m.savings
}

// String returns a human-readable representation of the move.
func (m *Move) String() string {
	sources := strings.Join(m.SourceNodeNames(), ", ")
	nodePools := strings.Join(lo.Uniq(lo.FilterMap(m.Sources(), func(c *Candidate, _ int) (string, bool) {
		if c.NodePool == nil {
			return "", false
		}
		return c.NodePool.Name, true
	})), ",")
	launches := len(m.Launches())
	plural := lo.Ternary(launches == 1, "replacement", "replacements")
	// Moves with no reason (provisioning, and moves built by hand in tests) use the short format.
	if m.Reason() == "" {
		if launches > 0 {
			return fmt.Sprintf("%s: [%s] -> [%d %s]", m.Decision(), sources, launches, plural)
		}
		return fmt.Sprintf("%s: [%s]", m.Decision(), sources)
	}
	if launches > 0 {
		return fmt.Sprintf("%s/%s: %s: nodepools=[%s]: [%s] -> [%d %s] (savings: $%.2f)", m.Reason(), m.ID, m.Decision(), nodePools, sources, launches, plural, m.Savings())
	}
	return fmt.Sprintf("%s/%s: %s: nodepools=[%s]: [%s] (savings: $%.2f)", m.Reason(), m.ID, m.Decision(), nodePools, sources, m.Savings())
}

// StringForNode returns the move from the perspective of one source. For a move with one source it is the full
// string; otherwise it shows only this node with context.
func (m *Move) StringForNode(candidate *Candidate) string {
	if n := len(m.Sources()); n != 1 {
		return fmt.Sprintf("%s: [%s] (part of %d-node consolidation)", m.Decision(), candidate.Name(), n)
	}
	return m.String()
}

// EmitCandidateEvents emits ConsolidationCandidate events for the move's sources.
func (m *Move) EmitCandidateEvents(recorder events.Recorder) {
	for _, c := range m.Sources() {
		recorder.Publish(disruptionevents.ConsolidationCandidate(c.Node, c.NodeClaim, m.StringForNode(c), m.Savings())...)
	}
}

// EmitRejectedEvents emits ConsolidationRejected events for the move's sources.
func (m *Move) EmitRejectedEvents(recorder events.Recorder, reason string) {
	for _, c := range m.Sources() {
		recorder.Publish(disruptionevents.ConsolidationRejected(c.Node, c.NodeClaim, m.StringForNode(c), reason, m.Savings())...)
	}
}

// LogValues are the move's key-value pairs for a log line.
func (m *Move) LogValues() []any {
	sources, launches := m.Sources(), m.Launches()
	podCount := lo.SumBy(sources, func(c *Candidate) int { return len(c.reschedulablePods) })
	candidateNodes := lo.Map(sources, func(candidate *Candidate, _ int) any {
		out := map[string]any{
			"Node":          klog.KObj(candidate.Node),
			"NodeClaim":     klog.KObj(candidate.NodeClaim),
			"instance-type": candidate.Labels()[corev1.LabelInstanceTypeStable],
			"capacity-type": candidate.Labels()[v1.CapacityTypeLabelKey],
		}
		// Logged with the move rather than at resolution, so it appears once when the escalated replacement runs.
		if candidate.RebootEscalated {
			out["reboot-escalated"] = true
		}
		return out
	})
	replacementNodes := lo.Map(launches, func(replacement *Replacement, _ int) any {
		ct := replacement.Requirements.Get(v1.CapacityTypeLabelKey)
		out := map[string]any{"capacity-type": launchCapacityType(ct)}
		if len(launches) == 1 {
			out["instance-types"] = pscheduling.InstanceTypeList(replacement.InstanceTypeOptions)
		}
		return out
	})
	return []any{
		"decision", m.Decision(),
		"disrupted-node-count", len(candidateNodes),
		"replacement-node-count", len(replacementNodes),
		"pod-count", podCount,
		"disrupted-nodes", candidateNodes,
		"replacement-nodes", replacementNodes,
	}
}

// Footprint is everything a move reads or writes that another move could also touch. It is derived from the move's
// actions. Two moves whose footprints don't overlap can be executed in either order, or in parallel, without one
// invalidating the other.
type Footprint struct {
	// Sources are the provider IDs of the nodes the move removes or reboots.
	Sources sets.Set[string]
	// Destinations are the provider IDs of existing nodes the move binds pods to. Their free capacity is shared.
	Destinations sets.Set[string]
	// Pods are the UIDs of the pods the move binds or unbinds.
	Pods sets.Set[types.UID]
	// Limits are the NodePools whose limits the move consumes by adding nodes, and rechecks.
	Limits sets.Set[string]
}

func NewFootprint() Footprint {
	return Footprint{Sources: sets.New[string](), Destinations: sets.New[string](), Pods: sets.New[types.UID](),
		Limits: sets.New[string]()}
}

// Nodes is every existing node the footprint touches.
func (f Footprint) Nodes() sets.Set[string] { return f.Sources.Union(f.Destinations) }

// SharesNodesOrPods reports whether two moves touch the same node or the same pod. Only one such move can start in a
// pass: once the first starts, the second was planned against a cluster that no longer exists.
func (f Footprint) SharesNodesOrPods(o Footprint) bool {
	return f.Nodes().Intersection(o.Nodes()).Len() > 0 || f.Pods.Intersection(o.Pods).Len() > 0
}

// SharesLimits reports whether two moves both add nodes under the same NodePool's limits and recheck them. Such moves
// can both run, but not at the same time: the second must check the limits after the first has used them.
func (f Footprint) SharesLimits(o Footprint) bool { return f.Limits.Intersection(o.Limits).Len() > 0 }

// Overlaps reports whether two moves must not run in parallel. Disruption budgets are not part of it: the executor
// counts them.
func (f Footprint) Overlaps(o Footprint) bool { return f.SharesNodesOrPods(o) || f.SharesLimits(o) }

// Step is a point in a move's execution at which its predicate is evaluated.
type Step string

const (
	// StepLaunch is before step 1: Karpenter closes the sources (the disruption taint), creates the new NodeClaims and
	// marks the sources as deleting.
	StepLaunch Step = "launch"
	// StepDelete is before step 3: the new nodes are initialized and Karpenter deletes the sources' NodeClaims.
	StepDelete Step = "delete"
	// StepUnbind is before step 2 of a move that drains its sources itself (drainsFirst): the new nodes are
	// initialized, and Karpenter drains the sources.
	StepUnbind Step = "unbind"
	// StepRemove is before step 3 of such a move, for each source: it is drained, and Karpenter deletes its NodeClaim.
	StepRemove Step = "remove"
)

// PredicateError says which check of a move's predicate failed, at which step.
type PredicateError struct {
	// Check is the name of the failing check, e.g. "budget" or "destinations". It is a metric label value.
	Check string
	Step  Step
	Err   error
}

func (e *PredicateError) Error() string {
	return fmt.Sprintf("predicate %q failed before step %q, %s", e.Check, e.Step, e.Err)
}
func (e *PredicateError) Unwrap() error { return e.Err }

// IsPredicateError reports whether err came from a predicate.
func IsPredicateError(err error) bool {
	_, ok := lo.ErrorsAs[*PredicateError](err)
	return ok
}

// PredicateCheck returns the name of the failing check, or "" if err is not a predicate error.
func PredicateCheck(err error) string {
	if pe, ok := lo.ErrorsAs[*PredicateError](err); ok {
		return pe.Check
	}
	return ""
}

// predicateStep returns the step at which a predicate failed, or "" if err is not a predicate error.
func predicateStep(err error) Step {
	if pe, ok := lo.ErrorsAs[*PredicateError](err); ok {
		return pe.Step
	}
	return ""
}
