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

package scheduling

import (
	"context"
	"fmt"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Recording a placement and replaying it.
//
// A simulation run with RecordPlacements returns, in Results.Recorded, where it placed each pod (an existing node, or a
// new NodeClaim of a NodePool), in the order it placed them. A simulation run later with ReplayPlacements tries each
// recorded pod only where it was recorded, through the same code as any simulation (Scheduler.add, ExistingNode.CanAdd,
// NodeClaim.CanAdd), against the cluster as it is then. If every recorded pod still fits where it was, the recorded
// placement is still valid, and the caller needn't search for another. Replaying doesn't promise that a fresh
// simulation would place the pods the same way, only that the recorded placement still holds.
//
// A replay re-evaluates each check a placement passed by running the check again on the current state of the pod and
// its destination. Each step of a placement check (existingNodeSteps, nodeClaimSteps) says whether that re-evaluates
// what the step depended on (Replayed), or not (NotReplayed, with why). A record with a placement that a step can't
// re-evaluate can't be replayed (Record.Unreplayable), and the caller simulates instead. The zero Replay says the step
// recorded nothing, and counts as not replayed: a step added without saying how it is re-evaluated makes its placements
// simulate again rather than pass unchecked.

// Replay is how a step of a placement check is re-evaluated when the placement is replayed.
type Replay struct {
	ok  bool
	why string
}

// Replayed says that running the step again in a replay re-evaluates everything it depended on.
func Replayed() Replay { return Replay{ok: true} }

// NotReplayed says that running the step again in a replay wouldn't re-evaluate what it depended on, and why.
func NotReplayed(why string) Replay { return Replay{why: why} }

// placed is what a step's replay function is asked about: a pod placed on an existing node or a new NodeClaim, with
// the scheduler's data for it, and the simulation's topology.
type placed struct {
	pod      *corev1.Pod
	podData  *PodData
	volumes  scheduling.Volumes
	topology *Topology
}

// replayed is the replay function of a step that a replay always re-evaluates.
func replayed(placed) Replay { return Replayed() }

// replayAlternatives is how a replay re-evaluates a pod's volume topology alternatives, its topology, and its DRA
// allocation, which the alternatives step checks together; on a new NodeClaim also its instance types, offerings and
// reservations, which the replay reads again from the cloud provider, and NodePool limits, which it computes again from
// every node.
func replayAlternatives(p placed) Replay {
	switch {
	case p.podData.HasResourceClaimRequests:
		return NotReplayed("dynamic resource allocation searches devices shared across pods and nodes, so it always simulates")
	}
	return Replayed()
}

// notYetReplayed is a step's replay function until replaying the step is implemented.
func notYetReplayed(placed) Replay { return NotReplayed("replaying it isn't implemented yet") }

// unreplayable is why a step's placement can't be replayed, or "".
func (r Replay) unreplayable(step string) string {
	switch {
	case r.ok:
		return ""
	case r.why == "":
		return fmt.Sprintf("step %q says nothing about replaying it", step)
	default:
		return fmt.Sprintf("step %q: %s", step, r.why)
	}
}

// Placement is where a simulation placed a pod: on an existing node, or on a new NodeClaim of a NodePool.
type Placement struct {
	Pod *corev1.Pod
	// Node is the existing node's name, or "" for a new NodeClaim.
	Node string
	// NodeClaim is the new NodeClaim's hostname placeholder (NodeClaim.Hostname), and NodePool its NodePool, or "" for an
	// existing node.
	NodeClaim string
	NodePool  string
}

// Record is where a simulation run with RecordPlacements placed each pod, in the order it placed them.
type Record struct {
	Placements []Placement
	// Unreplayable says why the record can't be replayed, or is "".
	Unreplayable string
}

func (r *Record) place(p Placement, unreplayable string) {
	r.Placements = append(r.Placements, p)
	if unreplayable != "" {
		r.unreplayable(fmt.Sprintf("pod %s: %s", klog.KObj(p.Pod), unreplayable))
	}
}

func (r *Record) unreplayable(why string) {
	if r.Unreplayable == "" {
		r.Unreplayable = why
	}
}

// RecordPlacements makes the scheduler record where it places each pod (Results.Recorded).
var RecordPlacements = func(opts *options) { opts.record = true }

// ReplayPlacements makes the scheduler try each pod of placements only where it was placed. Pods the placements don't
// name are scheduled as usual.
func ReplayPlacements(placements []Placement) Options {
	return func(opts *options) {
		opts.replay = &replay{at: map[types.UID]Placement{}}
		for _, p := range placements {
			opts.replay.at[p.Pod.UID] = p
		}
	}
}

// ReplayOnDestinations is ReplayPlacements where the only existing nodes are the destinations: the records, looked up
// by name, of the existing nodes the placements name. The other nodes the scheduler is given count for topology domains
// only, and poolUsage is the capacity the nodes it is given use of each NodePool, for its limits. Competing are the pods
// that could take the destinations' room but aren't replayed: each counts against the room, host ports and volume
// limits of every destination it tolerates and whose labels its required node affinity accepts, whatever the order they
// would bind in. A competing pod that a replayed pod's topology counts, or whose required anti-affinity selects a
// replayed pod, makes the replay undecided (Results.Undecided), since where it would go is unknown.
func ReplayOnDestinations(placements []Placement, destinations []*state.StateNode, poolUsage func(nodePool string) corev1.ResourceList, competing []*corev1.Pod) Options {
	return func(opts *options) {
		ReplayPlacements(placements)(opts)
		opts.replay.destinationsOnly, opts.replay.nodes, opts.replay.poolUsage, opts.replay.competing = true, destinations, poolUsage, competing
	}
}

type replay struct {
	at               map[types.UID]Placement
	destinationsOnly bool
	nodes            []*state.StateNode
	poolUsage        func(nodePool string) corev1.ResourceList
	competing        []*corev1.Pod
	// undecided says why the replay can't decide, or is "" (Results.Undecided).
	undecided string
}

// replayedAt is where a replay tries the pod, if it replays it.
func (s *Scheduler) replayedAt(p *corev1.Pod) (Placement, bool) {
	if s.replay == nil {
		return Placement{}, false
	}
	at, ok := s.replay.at[p.UID]
	return at, ok
}

// existingNodesFor are the existing nodes the pod may be tried on: all of them, or the one a replay names.
func (s *Scheduler) existingNodesFor(p *corev1.Pod) []*ExistingNode {
	at, ok := s.replayedAt(p)
	if !ok {
		return s.existingNodes
	}
	if n, ok := s.replayNodes[at.Node]; ok && at.Node != "" {
		return []*ExistingNode{n}
	}
	return nil
}

// newNodeClaimsFor are the NodeClaims of this simulation the pod may be tried on: all of them, or the one replaying
// the NodeClaim a replay names.
func (s *Scheduler) newNodeClaimsFor(p *corev1.Pod) []*NodeClaim {
	at, ok := s.replayedAt(p)
	if !ok {
		return s.newNodeClaims
	}
	if nc, ok := s.replayClaims[at.NodeClaim]; ok && at.NodeClaim != "" {
		return []*NodeClaim{nc}
	}
	return nil
}

// nodeClaimTemplatesFor are the templates the pod may start a new NodeClaim from: all of them, or, in a replay, the
// template of the NodePool of the NodeClaim the replay names, until a NodeClaim replays it.
func (s *Scheduler) nodeClaimTemplatesFor(p *corev1.Pod) []*NodeClaimTemplate {
	at, ok := s.replayedAt(p)
	if !ok {
		return s.nodeClaimTemplates
	}
	if _, started := s.replayClaims[at.NodeClaim]; at.NodeClaim == "" || started {
		return nil
	}
	return lo.Filter(s.nodeClaimTemplates, func(t *NodeClaimTemplate, _ int) bool { return t.NodePoolName == at.NodePool })
}

// recordPlacement records where the pod was placed, with why its placement can't be replayed ("" if it can).
func (s *Scheduler) recordPlacement(p Placement, unreplayable string) {
	if s.record != nil {
		s.record.place(p, unreplayable)
	}
}

// finishRecord returns the record of a finished simulation. A simulation that ran out of time, or a pod placed by a path
// that records nothing, makes it unreplayable.
func (s *Scheduler) finishRecord(ctx context.Context) *Record {
	if s.record == nil {
		return nil
	}
	if ctx.Err() != nil {
		s.record.unreplayable(fmt.Sprintf("the simulation didn't finish, %s", ctx.Err()))
	}
	placed := lo.SumBy(s.existingNodes, func(n *ExistingNode) int { return len(n.Pods) }) +
		lo.SumBy(s.newNodeClaims, func(n *NodeClaim) int { return len(n.Pods) })
	if placed != len(s.record.Placements) {
		s.record.unreplayable(fmt.Sprintf("%d pods were placed and %d placements recorded", placed, len(s.record.Placements)))
	}
	return s.record
}

// reserveFor counts the pods against the node's room, host ports and volumes, each pod that tolerates the node's taints
// and whose required node affinity accepts its labels, as though they were all placed on it. It returns why it
// couldn't, or "".
func (n *ExistingNode) reserveFor(ctx context.Context, kubeClient client.Client, pods []*corev1.Pod) string {
	for _, p := range pods {
		if scheduling.Taints(n.cachedTaints).ToleratesPod(p) != nil || n.requirements.Compatible(scheduling.NewStrictPodRequirements(p)) != nil {
			continue
		}
		volumes, err := scheduling.GetVolumes(ctx, kubeClient, p)
		if err != nil {
			return fmt.Sprintf("competing pod: the volumes of pod %s, which isn't replayed, can't be read, %s", klog.KObj(p), err)
		}
		resources.SubtractFrom(n.remainingResources, resources.RequestsForPods(p))
		n.added.add(p, volumes)
	}
	return ""
}

// claimCompetition says how a pod left out of a replay could take what a replayed new NodeClaim needs, or is "": it
// tolerates the template's taints and its required node affinity accepts the template, so a simulation could put it on
// the NodeClaim, or on another of the NodePool's, which takes from the NodePool's limits and reservations.
func (s *Scheduler) claimCompetition() string {
	pools := sets.New[string]()
	for _, at := range s.replay.at {
		if at.NodeClaim != "" {
			pools.Insert(at.NodePool)
		}
	}
	for _, t := range s.nodeClaimTemplates {
		if !pools.Has(t.NodePoolName) {
			continue
		}
		for _, q := range s.replay.competing {
			if scheduling.Taints(t.Spec.Taints).ToleratesPod(q) == nil && t.Requirements.Compatible(scheduling.NewStrictPodRequirements(q), scheduling.AllowUndefinedWellKnownLabels) == nil {
				return fmt.Sprintf("competing pod: pod %s, which isn't replayed, could go on a new NodeClaim of NodePool %s", klog.KObj(q), t.NodePoolName)
			}
		}
	}
	return ""
}

// affectedBy says how one of the pods left out of a replay (out) could change where the replayed pods (in) may go, or is
// "": a topology the replayed pods own or are counted by counts it, or its required anti-affinity selects one of them.
func (t *Topology) affectedBy(out []*corev1.Pod, in []*corev1.Pod) string {
	for _, q := range out {
		for _, tg := range t.topologyGroups {
			if tg.selects(q) {
				return fmt.Sprintf("competing pod: pod %s, which isn't replayed, is counted by a %s topology on %s", klog.KObj(q), tg.Type, tg.Key)
			}
		}
		if !pod.HasRequiredPodAntiAffinity(q) {
			continue
		}
		for _, term := range q.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
			namespaces, err := t.buildNamespaceList(context.Background(), q.Namespace, term.Namespaces, term.NamespaceSelector)
			if err != nil {
				return fmt.Sprintf("competing pod: pod %s, which isn't replayed, has anti-affinity whose namespaces can't be read, %s", klog.KObj(q), err)
			}
			tg := NewTopologyGroup(TopologyTypePodAntiAffinity, term.TopologyKey, q, namespaces, term.LabelSelector, 0, nil, nil, nil, t.domainGroups[term.TopologyKey])
			if p, ok := lo.Find(in, tg.selects); ok {
				return fmt.Sprintf("competing pod: pod %s, which isn't replayed, has anti-affinity to replayed pod %s", klog.KObj(q), klog.KObj(p))
			}
		}
	}
	return ""
}

// Hostname is the NodeClaim's hostname placeholder, which names it in a Record.
func (n *NodeClaim) Hostname() string { return n.hostname }
