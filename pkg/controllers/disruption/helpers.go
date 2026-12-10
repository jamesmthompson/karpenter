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
	"fmt"
	"strings"
	"time"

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

	"sigs.k8s.io/karpenter/pkg/operator/options"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	operatorlogging "sigs.k8s.io/karpenter/pkg/operator/logging"
	pkgscheduling "sigs.k8s.io/karpenter/pkg/scheduling"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

var errCandidateDeleting = fmt.Errorf("candidate is deleting")

// SimulationOptions configures disruption-specific scheduling behavior.
type SimulationOptions struct {
	// IncludeBlockedCandidatePods includes candidate pods even when they cannot currently be evicted.
	IncludeBlockedCandidatePods bool
	// IncludeRecreatedBlockedPods includes the candidates' pods that cannot currently be evicted, and those on
	// SourceNodes, if a controller recreates them (recreatedByController). An eventual move's drain deletes them at
	// its deadline, and they need a home then.
	IncludeRecreatedBlockedPods bool
	// Record records where the simulation places each pod (Results.Recorded, placementRecord).
	Record bool
	// Replay replays a record instead of simulating afresh (placementRecord, replayInput).
	Replay *replayInput
	// Static are the templates of static NodeClaims to open before scheduling (scheduling.OpenStaticNodeClaims): a
	// static NodePool isn't reactively scheduled, so a simulation places pods on its NodeClaims only through these.
	Static []*scheduling.NodeClaimTemplate
	// SourceNodes are the names of a move's sources that are already deleting (before its step 2): a replay judges the
	// pods on them as the sources' pods, as it does a candidate's, and the pods whose eviction is blocked on them are
	// included as a candidate's are (includesBlocked).
	SourceNodes sets.Set[string]
}

// Simulate simulates rescheduling the candidates' pods, with the pending pods, onto the cluster as it is now without
// the candidates: every node's record, the pending pods, and the PDBs (pdbs, or read now if nil). It is the one
// simulation entry point: planning simulates through a planning reader, which publishes the provisioner's events, and
// the destinations check through a check's reader, which publishes none.
func (s *Reader) Simulate(ctx context.Context, pdbs *pdb.Limits, schedulerOpts []scheduling.Options, simulationOpts SimulationOptions, candidates ...*Candidate) (scheduling.Results, error) {
	caller := lo.Ternary(s.recorder == events.Recorder(discardEvents{}), "check", "planning")
	defer timed("simulate/" + caller)()
	done := timed("simulate/" + caller + "/pending")
	pending, err := s.PendingPods(ctx)
	done()
	if err != nil {
		return scheduling.Results{}, err
	}
	nodes := s.ch.cluster.ListNodes()
	shadowSimulationPoolUsage(ctx, s)
	if r := simulationOpts.Replay; r != nil && r.destinationsOnly {
		simulationOpts.Replay = s.onDestinations(r, candidates)
	}
	return simulateScheduling(ctx, s.ch.kubeClient, s.ch.provisioner, s.ch.clock, s.recorder, nodes, pending, pdbs, schedulerOpts, simulationOpts, candidates...)
}

// onDestinations is the replay with how it reads its destinations, by name.
func (s *Reader) onDestinations(r *replayInput, candidates []*Candidate) *replayInput {
	sources := sets.New(lo.Map(candidates, func(c *Candidate, _ int) string { return c.Name() })...)
	in := *r
	in.destination = func(name string) *state.StateNode {
		n := s.ch.cluster.NodeByName(name)
		if n == nil || n.MarkedForDeletion() || sources.Has(name) {
			return nil
		}
		return n
	}
	return &in
}

// recreatingControllers are the controllers that recreate a pod once it is deleted (recreatedByController).
var recreatingControllers = []schema.GroupVersionKind{
	{Group: "apps", Version: "v1", Kind: "ReplicaSet"},
	{Group: "apps", Version: "v1", Kind: "StatefulSet"},
	{Version: "v1", Kind: "ReplicationController"},
}

// recreatedByController reports whether a controller recreates the pod once it is deleted: its controller is a
// ReplicaSet (a Deployment's), a StatefulSet or a ReplicationController. A Job's pod finishes on its own and a pod with
// no owner isn't recreated, so neither needs a new home; a DaemonSet's pod is never moved.
func recreatedByController(p *corev1.Pod) bool {
	return podutils.IsControlledBy(p, recreatingControllers)
}

// includesBlocked reports whether a simulation with these options includes a source's reschedulable pod whose eviction
// is blocked now, by a PDB that allows no disruptions or by do-not-disrupt. It is the one rule for which of those pods a
// move plans room for, at planning and at each destinations check.
func (o SimulationOptions) includesBlocked(p *corev1.Pod) bool {
	return o.IncludeBlockedCandidatePods || (o.IncludeRecreatedBlockedPods && recreatedByController(p))
}

// blockedSourceNodePods are the reschedulable pods on the deleting SourceNodes that the simulation includes
// (includesBlocked) and deletingNodePods, the deleting nodes' pods that can be evicted now, leave out.
func blockedSourceNodePods(ctx context.Context, kubeClient client.Client, simulationOpts SimulationOptions, deletingNodePods []*corev1.Pod) ([]*corev1.Pod, error) {
	if simulationOpts.SourceNodes.Len() == 0 || (!simulationOpts.IncludeBlockedCandidatePods && !simulationOpts.IncludeRecreatedBlockedPods) {
		return nil, nil
	}
	pods, err := nodeutils.GetPods(ctx, kubeClient, sets.List(simulationOpts.SourceNodes)...)
	if err != nil {
		return nil, fmt.Errorf("failed to get pods from deleting sources, %w", err)
	}
	evictable := sets.New(lo.Map(deletingNodePods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	return lo.Filter(pods, func(p *corev1.Pod, _ int) bool {
		return !evictable.Has(p.UID) && podutils.IsReschedulable(p) && simulationOpts.includesBlocked(p)
	}), nil
}

// simulateScheduling is Simulate against given nodes, pending pods and PDBs (read now if nil).
func simulateScheduling(ctx context.Context, kubeClient client.Client, provisioner *provisioning.Provisioner, clk clock.Clock, recorder events.Recorder,
	nodes state.StateNodes, pendingPods []*corev1.Pod, pdbs *pdb.Limits, schedulerOpts []scheduling.Options, simulationOpts SimulationOptions, candidates ...*Candidate,
) (scheduling.Results, error) {
	candidateNames := sets.New[string](lo.Map(candidates, func(t *Candidate, i int) string { return t.Name() })...)
	deletingNodes := nodes.Deleting()
	stateNodes := lo.Filter(nodes.Active(), func(n *state.StateNode, _ int) bool {
		return !candidateNames.Has(n.Name())
	})

	// We do one final check to ensure that the node that we are attempting to consolidate isn't
	// already handled for deletion by some other controller. This could happen if the node was markedForDeletion
	// between returning the candidates and getting the stateNodes above
	if _, ok := lo.Find(deletingNodes, func(n *state.StateNode) bool {
		return candidateNames.Has(n.Name())
	}); ok {
		return scheduling.Results{}, errCandidateDeleting
	}

	pods := append([]*corev1.Pod(nil), pendingPods...)

	// candidatePods are the pods on consolidation candidate nodes that we will reschedule. Their UIDs feed
	// deletingPodUIDs below so the DRA allocator frees the devices they hold and re-allocates their claims onto the
	// replacement capacity, mirroring how pods on already-deleting nodes are treated.
	var candidatePods []*corev1.Pod
	if simulationOpts.IncludeBlockedCandidatePods {
		candidatePods = lo.FlatMap(candidates, func(candidate *Candidate, _ int) []*corev1.Pod {
			return candidate.reschedulablePods
		})
	} else {
		// Don't provision capacity for pods which will not get evicted due to fully blocking PDBs, unless the
		// simulation includes them (includesBlocked). Since Karpenter doesn't know when these pods will be successfully
		// evicted, spinning up capacity until these pods are evicted is wasteful. Repair opts out because its bounded
		// drain owns when those pods leave, while replacement planning must still account for their demand.
		if pdbs == nil {
			limits, err := pdb.NewLimits(ctx, kubeClient)
			if err != nil {
				return scheduling.Results{}, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
			}
			pdbs = &limits
		}
		candidatePods = lo.FlatMap(candidates, func(candidate *Candidate, _ int) []*corev1.Pod {
			return lo.Filter(candidate.reschedulablePods, func(p *corev1.Pod, _ int) bool {
				return pdbs.IsCurrentlyReschedulable(p, clk, recorder) || simulationOpts.includesBlocked(p)
			})
		})
	}
	// Candidates' pods are shared with the informer cache; the scheduler changes pods only to add default spread
	// constraints, so they are copied only then.
	if scheduling.InjectsDefaultConstraints(ctx) {
		candidatePods = lo.Map(candidatePods, func(p *corev1.Pod, _ int) *corev1.Pod { return p.DeepCopy() })
	}
	pods = append(pods, candidatePods...)

	deletingNodePods, err := deletingNodes.CurrentlyReschedulablePods(ctx, kubeClient, clk, recorder)
	if err != nil {
		return scheduling.Results{}, fmt.Errorf("failed to get pods from deleting nodes, %w", err)
	}
	blockedOnSources, err := blockedSourceNodePods(ctx, kubeClient, simulationOpts, deletingNodePods)
	if err != nil {
		return scheduling.Results{}, err
	}
	deletingNodePods = append(deletingNodePods, blockedOnSources...)
	pods = append(pods, deletingNodePods...)

	var opts []scheduling.Options
	if options.FromContext(ctx).PreferencePolicy == options.PreferencePolicyIgnore {
		opts = append(opts, scheduling.IgnorePreferences)
	}
	opts = append(opts, scheduling.MinValuesPolicy(options.FromContext(ctx).MinValuesPolicy))
	// The candidates don't count against their NodePools' limits.
	opts = append(opts, scheduling.LeavingOut(lo.Map(candidates, func(c *Candidate, _ int) string { return c.ProviderID() })...))
	opts = append(opts, schedulerOpts...)
	if simulationOpts.Record {
		opts = append(opts, scheduling.RecordPlacements)
	}
	if len(simulationOpts.Static) > 0 {
		opts = append(opts, scheduling.OpenStaticNodeClaims(simulationOpts.Static...))
	}
	if simulationOpts.Replay != nil {
		sourcePods := append(candidatePods[:len(candidatePods):len(candidatePods)], lo.Filter(deletingNodePods, func(p *corev1.Pod, _ int) bool {
			return simulationOpts.SourceNodes.Has(p.Spec.NodeName)
		})...)
		replayed, replay, why := simulationOpts.Replay.prepare(pods, sourcePods)
		if why != "" {
			return scheduling.Results{PodErrors: map[*corev1.Pod]error{}, Undecided: why}, nil
		}
		pods = replayed
		opts = append(opts, replay)
	}
	// Both consolidation candidate pods and pods on already-deleting nodes are migrating off their current nodes, so
	// the DRA allocator should treat the devices they hold as available for reallocation (and re-allocate their claims).
	deletingPodUIDs := sets.New(lo.Map(append(candidatePods, deletingNodePods...), func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	done := timed("simulate/new-scheduler")
	scheduler, err := provisioner.NewScheduler(
		log.IntoContext(ctx, operatorlogging.NopLogger),
		pods,
		stateNodes,
		deletingPodUIDs,
		opts...,
	)
	done()
	if err != nil {
		return scheduling.Results{}, fmt.Errorf("creating scheduler, %w", err)
	}

	done = timed("simulate/solve")
	results, err := scheduler.Solve(log.IntoContext(ctx, operatorlogging.NopLogger), pods)
	done()
	if err != nil {
		return scheduling.Results{}, fmt.Errorf("scheduling pods, %w", err)
	}
	results = results.TruncateInstanceTypes(ctx, scheduling.MaxInstanceTypes)
	deletingNodePodKeys := lo.SliceToMap(deletingNodePods, func(p *corev1.Pod) (client.ObjectKey, any) {
		return client.ObjectKeyFromObject(p), nil
	})
	for _, n := range results.ExistingNodes {
		// We consider existing nodes for scheduling. When these nodes are unmanaged, their taint logic should
		// tell us if we can schedule to them or not; however, if these nodes are managed, we will still schedule to them
		// even if they are still in the middle of their initialization loop. In the case of disruption, we don't want
		// to proceed disrupting if our scheduling decision relies on nodes that haven't entered a terminal state.
		if !n.Initialized() {
			for _, p := range n.Pods {
				// Only add a pod scheduling error if it isn't on an already deleting node.
				// If the pod is on a deleting node, we assume one of two things has already happened:
				// 1. The node was manually terminated, at which the provisioning controller has scheduled or is scheduling a node
				//    for the pod.
				// 2. The node was chosen for a previous disruption command, we assume that the uninitialized node will come up
				//    for this command, and we assume it will be successful. If it is not successful, the node will become
				//    not terminating, and we will no longer need to consider these pods.
				if _, ok := deletingNodePodKeys[client.ObjectKeyFromObject(p)]; !ok {
					results.PodErrors[p] = NewUninitializedNodeError(n)
				}
			}
		}
	}
	return results, nil
}

// SimulateSchedulingWithReservedFallback runs the candidate-gone scheduling simulation for a single voluntary-disruption
// candidate and reports whether the candidate must be terminated before a replacement can be provisioned
// (Terminate-First Disruption, RFC kubernetes-sigs/karpenter#3203). When terminateFirst is true the caller should issue
// a delete-only command and let reactive provisioning refill the freed reservation slot instead of staging a
// replacement; the returned Results are the credit-back (pass 2) simulation so it can nominate the existing nodes that
// absorb the freed pods. When terminateFirst is false the Results are the pass-1 (replace-first / Blocked) simulation.
//
// It simulates up to twice:
//
//  1. The normal fallback simulation. In fallback mode a full reservation (Available=true, ReservationCapacity=0) does
//     not satisfy a pod, so the scheduler falls through to a lower-weight NodePool (e.g. on-demand) or a different
//     reservation that still has capacity. If every reschedulable pod places, terminateFirst is false and the caller
//     replaces-first with these Results (as it always has).
//
//  2. Only if pass 1 leaves pods pending AND terminateFirstEnabled is set by the caller AND the candidate itself holds a
//     reservation: if the NodePool's non-reserved fallback is only transiently unavailable (e.g. ICE), wait for it.
//     Otherwise, re-simulate in strict mode with the candidate's reservation slot credited back (modeling the slot it
//     will free on termination). If every pod then places, terminateFirst is true — deleting the candidate is exactly
//     what unblocks the reschedule. Strict mode makes surplus pods that wouldn't fit the freed slot fail rather than
//     fall back, and a reservation that is unavailable for another reason stays unschedulable, so we don't terminate
//     uselessly.
//
// A false terminateFirst with pods still pending in the returned Results is the caller's Blocked signal, unchanged.
func SimulateSchedulingWithReservedFallback(
	ctx context.Context,
	r *Reader,
	candidate *Candidate,
	terminateFirstEnabled bool,
	simulationOpts SimulationOptions,
) (results scheduling.Results, terminateFirst bool, err error) {
	// Pass 1: replace-first feasibility.
	results, err = r.Simulate(ctx, nil, nil, simulationOpts, candidate)
	if err != nil || results.AllNonPendingPodsScheduled() {
		return results, false, err
	}

	// The gate is caller-supplied so each method controls terminate-first independently (drift: TerminateFirstDrift,
	// repair: TerminateFirstRepair). Only a reserved candidate is eligible: its slot is finite and exclusive, so a
	// replacement can't be staged until the old node frees it — on-demand/spot can just add a node (replace-first).
	reservationID := candidate.Labels()[cloudprovider.ReservationIDLabel]
	if !terminateFirstEnabled || candidate.capacityType != v1.CapacityTypeReserved || reservationID == "" {
		return results, false, nil
	}
	if awaitsTransientCapacity(ctx, r.ch.provisioner.CloudProvider(), candidate) {
		return results, false, nil
	}

	// Pass 2: terminate-first feasibility — credit the candidate's reservation slot back and require every pod to place
	// under strict mode.
	tfResults, err := r.Simulate(ctx, nil,
		[]scheduling.Options{scheduling.DisableReservedCapacityFallback, scheduling.CreditReservationCapacity(reservationID, 1)}, simulationOpts, candidate)
	if err != nil {
		return results, false, err
	}
	if tfResults.AllNonPendingPodsScheduled() {
		// Return the credit-back Results, not pass 1's: this is the accurate post-termination picture (reactive
		// provisioning runs strict with the freed slot available), so the caller nominates the existing nodes that
		// absorb the freed pods without spuriously reporting the reserved-bound pods as unschedulable.
		return tfResults, true, nil
	}
	return results, false, nil
}

// UninitializedNodeError tracks a special pod error for disruption where pods schedule to a node
// that hasn't been initialized yet, meaning that we can't be confident to make a disruption decision based off of it
type UninitializedNodeError struct {
	*scheduling.ExistingNode
}

func NewUninitializedNodeError(node *scheduling.ExistingNode) *UninitializedNodeError {
	return &UninitializedNodeError{ExistingNode: node}
}

func (u *UninitializedNodeError) Error() string {
	var info []string
	if u.NodeClaim != nil {
		info = append(info, fmt.Sprintf("nodeclaim/%s", u.NodeClaim.Name))
	}
	if u.Node != nil {
		info = append(info, fmt.Sprintf("node/%s", u.Node.Name))
	}
	return fmt.Sprintf("would schedule against uninitialized %s", strings.Join(info, ", "))
}

// fixedNowClock is a clock that has a fixed value for now.
type fixedNowClock struct {
	clock.Clock
	now time.Time
}

func (c fixedNowClock) Now() time.Time                  { return c.now }
func (c fixedNowClock) Since(t time.Time) time.Duration { return c.now.Sub(t) }

// BuildNodePoolMap builds a provName -> nodePool map and a provName -> instanceName -> instance type map
func BuildNodePoolMap(ctx context.Context, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider) (map[string]*v1.NodePool, map[string]map[string]*cloudprovider.InstanceType, error) {
	nodePoolMap := map[string]*v1.NodePool{}
	nodePools, err := nodepoolutils.ListManaged(ctx, kubeClient, cloudProvider)
	if err != nil {
		return nil, nil, fmt.Errorf("listing node pools, %w", err)
	}

	nodePoolToInstanceTypesMap := map[string]map[string]*cloudprovider.InstanceType{}
	for _, np := range nodePools {
		nodePoolMap[np.Name] = np

		nodePoolInstanceTypes, err := cloudProvider.GetInstanceTypes(ctx, np)
		if err != nil {
			if cloudprovider.IsUnevaluatedNodePoolError(err) {
				log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).Error(err, "skipping, node overlays are not applied")
				continue
			}
			// don't error out on building the node pool, we just won't be able to handle any nodes that
			// were created by it
			log.FromContext(ctx).Error(err, "failed listing instance types", "nodepool", np.Name)
			continue
		}
		if len(nodePoolInstanceTypes) == 0 {
			continue
		}
		nodePoolToInstanceTypesMap[np.Name] = map[string]*cloudprovider.InstanceType{}
		for _, it := range nodePoolInstanceTypes {
			nodePoolToInstanceTypesMap[np.Name][it.Name] = it
		}
	}
	return nodePoolMap, nodePoolToInstanceTypesMap, nil
}

// NodePoolBudgetMap is the disruption budget left for reason in each NodePool, given its nodes as its budgets count
// them (state.CountBudgets), by the formula Reader.Budgets uses (newPoolBudget). Pod deletion cost ranking uses it.
func NodePoolBudgetMap(clk clock.Clock, nodePools map[string]*v1.NodePool, counts map[string]state.BudgetCount, reason v1.DisruptionReason) map[string]int {
	return lo.MapValues(nodePools, func(np *v1.NodePool, name string) int { return newPoolBudget(np, clk, counts[name], reason).left() })
}

// templateCompatible reports whether the NodePool template could launch into the offering. An offering outside its
// instance type's zones can never launch.
func templateCompatible(nct *scheduling.NodeClaimTemplate, it *cloudprovider.InstanceType, o *cloudprovider.Offering) bool {
	return templateCompatibleInstanceType(nct, it) && templateCompatibleOffering(nct, it, o)
}

// templateCompatibleInstanceType is templateCompatible's instance-type half.
func templateCompatibleInstanceType(nct *scheduling.NodeClaimTemplate, it *cloudprovider.InstanceType) bool {
	return nct.Requirements.IsCompatible(it.Requirements, pkgscheduling.AllowUndefined(v1.WellKnownLabels))
}

// templateCompatibleOffering is templateCompatible's offering half.
func templateCompatibleOffering(nct *scheduling.NodeClaimTemplate, it *cloudprovider.InstanceType, o *cloudprovider.Offering) bool {
	return it.Requirements.Get(corev1.LabelTopologyZone).Has(o.Zone()) &&
		nct.Requirements.IsCompatible(o.Requirements, pkgscheduling.AllowUndefined(v1.WellKnownLabels))
}

// staticReservations reports whether a static NodePool's replacement can only land in full capacity reservations, so
// pre-spinning it would fail to launch until a reserved node frees its slot, and which compatible reservations are still
// offered (Available, even if full). A compatible non-reserved offering, even a transiently unavailable one, means the
// replacement doesn't depend on a reservation slot, so the NodePool waits for that capacity rather than terminating
// first. A non-reserved offering that isn't Compatible can never launch, so it doesn't count. A static
// replacement is the bare NodePool template, so this is an offering lookup rather than a scheduling simulation.
func staticReservations(ctx context.Context, cloudProvider cloudprovider.CloudProvider, np *v1.NodePool, nct *scheduling.NodeClaimTemplate) (bool, sets.Set[string], error) {
	its, err := cloudProvider.GetInstanceTypes(ctx, np)
	if err != nil {
		return false, nil, serrors.Wrap(fmt.Errorf("getting instance types, %w", err), "NodePool", klog.KObj(np))
	}
	offered := sets.New[string]()
	for _, it := range its {
		// Check the instance type once: nearly every offering passes the field check below.
		if !templateCompatibleInstanceType(nct, it) {
			continue
		}
		for _, o := range it.Offerings {
			reserved := o.CapacityType() == v1.CapacityTypeReserved
			if (!reserved && !o.Compatible) || !templateCompatibleOffering(nct, it, o) {
				continue
			}
			if !reserved || o.Launchable() {
				return false, nil, nil
			}
			if o.Available {
				offered.Insert(o.ReservationID())
			}
		}
	}
	return true, offered, nil
}

// awaitsTransientCapacity reports whether the candidate's NodePool has a non-reserved offering that's only transiently
// unavailable (Compatible but not Available) and that every reschedulable pod could use.
func awaitsTransientCapacity(ctx context.Context, cloudProvider cloudprovider.CloudProvider, c *Candidate) bool {
	// The simulation drops instance types with no Available offering, so look them up.
	its, err := cloudProvider.GetInstanceTypes(ctx, c.NodePool)
	if err != nil {
		// We can't rule out a fallback that may come back, so wait.
		log.FromContext(ctx).Error(serrors.Wrap(fmt.Errorf("getting instance types, %w", err), "NodePool", klog.KObj(c.NodePool)), "waiting instead of terminating first")
		return true
	}
	nct := scheduling.NewNodeClaimTemplate(c.NodePool)
	podReqs := lo.Map(c.reschedulablePods, func(p *corev1.Pod, _ int) pkgscheduling.Requirements {
		return pkgscheduling.NewStrictPodRequirements(p)
	})
	for _, it := range its {
		for _, o := range it.Offerings {
			if o.Available || !o.Compatible || o.CapacityType() == v1.CapacityTypeReserved || !templateCompatible(nct, it, o) {
				continue
			}
			if lo.EveryBy(podReqs, func(r pkgscheduling.Requirements) bool {
				return r.IsCompatible(it.Requirements, pkgscheduling.AllowUndefined(v1.WellKnownLabels)) && r.IsCompatible(o.Requirements, pkgscheduling.AllowUndefined(v1.WellKnownLabels))
			}) {
				return true
			}
		}
	}
	return false
}

// holdsOfferedReservation reports whether the candidate holds a slot in a reservation that's still offered, so
// terminating it frees a slot its refill can launch into.
func holdsOfferedReservation(c *Candidate, offered sets.Set[string]) bool {
	return c.capacityType == v1.CapacityTypeReserved && offered.Has(c.Labels()[cloudprovider.ReservationIDLabel])
}
