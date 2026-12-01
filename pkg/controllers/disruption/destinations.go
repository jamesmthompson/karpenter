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
	"sort"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Destinations: the move's pods still have somewhere to go. It runs the scheduling simulation every method plans
// with, against the view's nodes, pending pods and PDBs, for the move's current sources: their pods compete for
// capacity with pending pods and with pods on other deleting nodes, and topology spread, affinity, PDBs and DRA are
// handled as everywhere else. But it judges only the move's own pods (the sources' pods and the pending pods it
// binds). They must all be placed, on initialized nodes or on no more new nodes than the move launches. New nodes that
// hold only other pods are another move's business, so an unrelated pending pod that needs its own node doesn't stop
// the move. As today's validation, it also fails if the pods now fit with no new node, and a single replacement's
// instance types must still fit.
//
// A pass returns the conditions its simulation relied on (destinationsPass). Before each later step they are
// evaluated again against the cluster as it is then, always; while they hold, the pass stands and the simulation
// doesn't run again. A condition that fails, or that the pass can't state as a comparison, runs the simulation again.
// Whether the pods now fit with no new node is re-judged only when the simulation runs again.
//
// Before step 1, the existing nodes it placed the move's pods on are claimed into the move's footprint. The claim
// refuses nodes another executing move uses, which stops the move, and nodes another move claimed since the
// simulation began, which re-runs the check once (Executor.claim). Destinations checks run in parallel; only the
// claim is serialized.
func (ch Checks) Destinations() Check {
	return ch.check(CheckDestinations, beforeSteps1And2, func(ctx context.Context, s *Snapshot, m *Move, step Step) error {
		if pass := m.destinationsPass(); pass != nil && !s.dry {
			reason := pass.holds(ctx, s, m)
			if reason == "" {
				if step != StepTaint || s.claim(m, pass.nodeIDs(), pass.at) == nil {
					count("check-kept/" + CheckDestinations)
					if shadowEnabled() {
						ch.shadowDestinations(ctx, s, m, step)
					}
					return nil
				}
				reason = "claimed"
			}
			countf("destinations-rerun/%s", reason)
		}
		for attempt := 0; ; attempt++ {
			at := ch.cluster.Version()
			if !s.dry {
				count("check-runs/" + CheckDestinations)
			}
			pass, err := ch.destinations(ctx, s, m, at)
			if err != nil {
				m.setDestinationsPass(nil)
				return err
			}
			if s.dry {
				return nil
			}
			m.setDestinationsPass(pass)
			if step != StepTaint {
				return nil
			}
			err = s.claim(m, pass.nodeIDs(), at)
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

// destinationsPass is what a passing destinations simulation relied on, stated as conditions over the cluster as it
// is now (holds):
//
//   - each existing node the simulation placed the move's pods on still exists, isn't marked for deletion, has the
//     labels and taints it had, and still has free allocatable (every resource, pods included) at least what the
//     simulation placed there: the move's pods, and the pending pods and other deleting nodes' pods placed with them;
//   - each source's reschedulable pods are among the pods the simulation placed (pods only left);
//   - no pending pod that could be placed on one of those nodes (taints, tolerations, node selector and required node
//     affinity, never capacity) appeared or changed;
//   - each NodePool the move launches in has the generation it had, and each launch still has an instance type with
//     an available offering;
//   - for pods with host ports or volumes, no pod was added to those nodes;
//   - for pods with topology spread or pod (anti-)affinity, which depend on pods anywhere in their namespaces, no pod
//     in those namespaces changed since the simulation read the cluster (at), by the namespaces' change versions.
//     This is the one condition read from change versions, and only to skip a simulation: a change it doesn't see
//     can't keep a pass the other conditions break;
//   - pods with ResourceClaims never keep a pass: ResourceSlices aren't cluster state.
type destinationsPass struct {
	// at is the cluster state version read before the simulation.
	at    uint64
	nodes map[string]*destination
	// placed are the source pods the simulation placed, by source.
	placed map[string]sets.Set[types.UID]
	// competitors are the pending pods, other than the move's own, that could be placed on one of nodes, each with
	// its resource version.
	competitors map[types.UID]string
	launches    []launchCondition
	// topologyNamespaces are the namespaces of the moved pods with topology spread or pod (anti-)affinity.
	topologyNamespaces []string
	// hostPortsOrVolumes is whether a moved pod uses host ports or volumes, which room on a node doesn't account for.
	hostPortsOrVolumes bool
	dra                bool
}

// destination is one existing node a destinations simulation placed the move's pods on, as it was then.
type destination struct {
	need   corev1.ResourceList
	labels map[string]string
	taints []corev1.Taint
	pods   sets.Set[types.UID]
}

// launchCondition is one NodePool the move launches in, with its generation, and the instance types of each launch
// in it.
type launchCondition struct {
	nodePool      string
	generation    int64
	instanceTypes [][]string
}

func (p *destinationsPass) nodeIDs() sets.Set[string] { return sets.KeySet(p.nodes) }

// holds evaluates the pass's conditions against the cluster as s reads it now. It returns "" if they hold, and
// otherwise which one failed.
func (p *destinationsPass) holds(ctx context.Context, s *Snapshot, m *Move) string {
	if p.dra {
		return "resource-claims"
	}
	for _, src := range m.Sources() {
		if src.InFlight() {
			continue
		}
		id := NodeKey(src.StateNode)
		cur, err := s.Source(ctx, src, m.Class())
		if err != nil {
			return "source"
		}
		if lo.SomeBy(cur.ReschedulablePods(), func(pod *corev1.Pod) bool { return !p.placed[id].Has(pod.UID) }) {
			return "source-pods"
		}
	}
	nodes := map[string]*state.StateNode{}
	for id, d := range p.nodes {
		sn, ok := s.node(id)
		if !ok || sn.MarkedForDeletion() {
			return "destination-gone"
		}
		if !equality.Semantic.DeepEqual(sn.Labels(), d.labels) || !equality.Semantic.DeepEqual(sortedTaints(sn.Taints()), d.taints) {
			return "destination-changed"
		}
		pods, err := s.NodePods(ctx, sn)
		if err != nil {
			return "destination-pods"
		}
		if p.hostPortsOrVolumes && lo.SomeBy(pods, func(pod *corev1.Pod) bool { return !d.pods.Has(pod.UID) }) {
			return "destination-pods"
		}
		if !fits(d.need, sn, len(pods)) {
			return "destination-capacity"
		}
		nodes[id] = sn
	}
	if len(p.topologyNamespaces) > 0 {
		keys := lo.Map(p.topologyNamespaces, func(ns string, _ int) state.Key { return state.NamespaceKey(ns) })
		if _, changed := s.ch.cluster.ChangedSince(p.at, keys...); changed {
			return "topology"
		}
	}
	pending, err := s.PendingPods(ctx)
	if err != nil {
		return "pending-pods"
	}
	own := m.PendingPods()
	for _, pod := range pending {
		if own.Has(pod.UID) {
			continue
		}
		if rv, ok := p.competitors[pod.UID]; ok && rv == pod.ResourceVersion {
			continue
		}
		if lo.SomeBy(lo.Values(nodes), func(sn *state.StateNode) bool { return competes(pod, sn) }) {
			return "pending-pod"
		}
	}
	if len(p.launches) > 0 {
		pools, err := s.nodePools(ctx)
		if err != nil {
			return "launch-nodepool"
		}
		for _, l := range p.launches {
			np := pools.byName[l.nodePool]
			if np == nil || np.Generation != l.generation {
				return "launch-nodepool"
			}
			for _, names := range l.instanceTypes {
				if !lo.SomeBy(names, func(name string) bool {
					it := pools.instanceTypes[l.nodePool][name]
					return it != nil && len(it.Offerings.Available()) > 0
				}) {
					return "launch-offerings"
				}
			}
		}
	}
	return ""
}

// fits reports whether a node's free allocatable (allocatable less the requests of its pods; pods counted as pods)
// still covers need, in every resource: one the pods don't request needs zero, so an overcommitted node, which the
// scheduler places nothing on, doesn't fit.
func fits(need corev1.ResourceList, sn *state.StateNode, pods int) bool {
	allocatable := sn.Allocatable()
	free := resources.Subtract(allocatable, sn.PodRequests())
	free[corev1.ResourcePods] = *resource.NewQuantity(allocatable.Pods().Value()-int64(pods), resource.DecimalSI)
	for name, have := range free {
		if want := need[name]; have.Cmp(want) < 0 {
			return false
		}
	}
	for name, q := range need {
		if _, ok := free[name]; !ok && !q.IsZero() {
			return false
		}
	}
	return true
}

// shadowDestinations runs the simulation again for a pass the conditions kept, against the same snapshot with nothing
// written, and records a mismatch if it fails. A failure that says only that the pods now fit with no new node is not
// a mismatch: that is re-judged only when the simulation runs again.
func (ch Checks) shadowDestinations(ctx context.Context, s *Snapshot, m *Move, step Step) {
	dry := *s
	dry.dry = true
	_, err := ch.destinations(ctx, &dry, m, ch.cluster.Version())
	shadowCompared.Add(1)
	f, failedCheck := lo.ErrorsAs[*checkFailure](err)
	if !failedCheck {
		return
	}
	var opt *optimalityError
	if errors.As(f.err, &opt) {
		return
	}
	shadowMismatch("destinations of move %s before step %s: its conditions kept the pass, a fresh simulation fails: %v", m.ID, step, f.err)
}

// destinations runs the simulation for the move's pods, judges it, and returns the conditions it relied on.
func (ch Checks) destinations(ctx context.Context, s *Snapshot, m *Move, at uint64) (*destinationsPass, error) {
	sources := make([]*Candidate, 0, len(m.Sources()))
	for _, src := range m.Sources() {
		cand, err := s.Source(ctx, src, m.Class())
		if err != nil {
			return nil, err
		}
		sources = append(sources, cand)
	}
	pass := &destinationsPass{at: at, nodes: map[string]*destination{}, placed: map[string]sets.Set[types.UID]{}, competitors: map[types.UID]string{}}
	sourcePods := sets.New[types.UID]()
	var moved []*corev1.Pod
	for _, c := range sources {
		pass.placed[NodeKey(c.StateNode)] = sets.New(lo.Map(c.ReschedulablePods(), func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
		for _, p := range c.ReschedulablePods() {
			sourcePods.Insert(p.UID)
			moved = append(moved, p)
		}
	}
	moving := sourcePods.Union(m.PendingPods())
	if moving.Len() == 0 {
		return pass, nil
	}
	pending, err := s.PendingPods(ctx)
	if err != nil {
		return nil, err
	}
	pdbs, err := s.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	nodes, err := s.allNodes()
	if err != nil {
		return nil, err
	}
	results, err := simulateScheduling(ctx, ch.kubeClient, ch.provisioner, ch.clock, s.recorder, nodes, pending, pdbs,
		[]pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{}, sources...)
	if err != nil {
		return nil, failed(err)
	}
	planned := lo.Map(m.Launches(), func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim })
	used, err := judgeDestinations(results, moving, planned)
	if err != nil {
		return nil, failed(err)
	}
	if s.dry {
		return pass, nil
	}
	moved = append(moved, lo.Filter(pending, func(p *corev1.Pod, _ int) bool { return m.PendingPods().Has(p.UID) })...)
	placed := sets.New[types.UID]()
	for _, en := range results.ExistingNodes {
		for _, p := range en.Pods {
			if sourcePods.Has(p.UID) {
				placed.Insert(p.UID)
			}
		}
		id := NodeKey(en.StateNode)
		if !used.Has(id) {
			continue
		}
		// The room the simulation relied on is for every pod it placed there: the move's pods, and the pending pods
		// and other deleting nodes' pods that compete with them for it.
		need := resources.RequestsForPods(en.Pods...)
		need[corev1.ResourcePods] = *resource.NewQuantity(int64(len(en.Pods)), resource.DecimalSI)
		sn, ok := s.node(id)
		if !ok {
			return nil, fail("node %s no longer exists", id)
		}
		bound, err := s.NodePods(ctx, sn)
		if err != nil {
			return nil, err
		}
		pass.nodes[id] = &destination{need: need, labels: sn.Labels(), taints: sortedTaints(sn.Taints()),
			pods: sets.New(lo.Map(bound, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)}
	}
	for _, nc := range results.NewNodeClaims {
		for _, p := range nc.Pods {
			if sourcePods.Has(p.UID) {
				placed.Insert(p.UID)
			}
		}
	}
	m.markPlaced(placed)
	for _, p := range pending {
		if !m.PendingPods().Has(p.UID) && lo.SomeBy(lo.Keys(pass.nodes), func(id string) bool { n, ok := s.node(id); return ok && competes(p, n) }) {
			pass.competitors[p.UID] = p.ResourceVersion
		}
	}
	for pool, launches := range lo.GroupBy(m.Launches(), func(r *Replacement) string { return r.NodePoolName }) {
		np, err := s.NodePool(ctx, pool)
		if err != nil {
			return nil, err
		}
		l := launchCondition{nodePool: pool, generation: lo.FromPtr(np).Generation}
		for _, r := range launches {
			l.instanceTypes = append(l.instanceTypes, lo.Map(r.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name }))
		}
		pass.launches = append(pass.launches, l)
	}
	pass.topologyNamespaces = lo.Uniq(lo.FilterMap(moved, func(p *corev1.Pod, _ int) (string, bool) { return p.Namespace, hasTopology(p) }))
	sort.Strings(pass.topologyNamespaces)
	pass.hostPortsOrVolumes = lo.SomeBy(moved, usesHostPortsOrVolumes)
	pass.dra = lo.SomeBy(moved, func(p *corev1.Pod) bool { return len(p.Spec.ResourceClaims) > 0 })
	return pass, nil
}

// hasTopology reports whether where a pod may go depends on other pods: topology spread or pod (anti-)affinity.
func hasTopology(p *corev1.Pod) bool {
	a := p.Spec.Affinity
	return len(p.Spec.TopologySpreadConstraints) > 0 || (a != nil && (a.PodAffinity != nil || a.PodAntiAffinity != nil))
}

// usesHostPortsOrVolumes reports whether a pod uses node resources free allocatable doesn't account for: host ports or
// persistent volumes.
func usesHostPortsOrVolumes(p *corev1.Pod) bool {
	if lo.SomeBy(p.Spec.Volumes, func(v corev1.Volume) bool { return v.PersistentVolumeClaim != nil }) {
		return true
	}
	return lo.SomeBy(p.Spec.Containers, func(c corev1.Container) bool {
		return lo.SomeBy(c.Ports, func(port corev1.ContainerPort) bool { return port.HostPort != 0 })
	})
}

func sortedTaints(ts []corev1.Taint) []corev1.Taint {
	out := append([]corev1.Taint(nil), ts...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key != out[j].Key {
			return out[i].Key < out[j].Key
		}
		return out[i].Effect < out[j].Effect
	})
	return out
}

// competes reports whether a pending pod could be placed on a node ahead of a move's pods. The test is conservative: it
// looks at taints and tolerations, the node selector and required node affinity, never capacity, so an unclear case
// competes.
func competes(p *corev1.Pod, n *state.StateNode) bool {
	if n == nil {
		return false
	}
	if scheduling.Taints(n.Taints()).ToleratesPod(p) != nil {
		return false
	}
	if a := p.Spec.Affinity; a != nil && a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil &&
		len(a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms) > 1 {
		return true
	}
	return scheduling.NewLabelRequirements(n.Labels()).Compatible(scheduling.NewStrictPodRequirements(p), scheduling.AllowUndefinedWellKnownLabels) == nil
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

// optimalityError marks a destinations failure that says a better move exists, not that this one is unsafe.
type optimalityError struct{ err error }

func (e *optimalityError) Error() string { return e.err.Error() }
func (e *optimalityError) Unwrap() error { return e.err }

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
		return nil, &optimalityError{err: fmt.Errorf("the pods fit on existing nodes, the move launches %d", len(planned))}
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
