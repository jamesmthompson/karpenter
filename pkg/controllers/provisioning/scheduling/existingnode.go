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

	v1 "k8s.io/api/core/v1"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/scheduling/dynamicresources"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// ExistingNode is an existing node in a simulation. It never changes the node's record (state.StateNode), which cluster
// state shares with every other reader; what the simulation adds to the node it keeps beside it: the room left
// (remainingResources, the record's free room less the requests of the pods the simulation added) and the added pods'
// host ports and volumes (added). The checks read the record and the additions together.
type ExistingNode struct {
	*state.StateNode
	cachedAvailable v1.ResourceList // Cache so we don't have to re-subtract resources on the StateNode every time
	cachedTaints    []v1.Taint      // Cache so we don't hae to re-construct the taints each time we attempt to schedule a pod

	Pods                    []*v1.Pod
	topology                *Topology
	remainingResources      v1.ResourceList
	requirements            scheduling.Requirements
	isUnderConsolidateAfter bool
	// instanceType is the resolved cloud provider instance type backing the node, used to source DRA template devices
	// for uninitialized nodes. It is nil for unmanaged nodes or when the node's instance type is not in the current set.
	instanceType *cloudprovider.InstanceType
	added        nodeAdditions
}

// nodeAdditions is what a simulation added to an existing node beyond its record: the host ports and volumes of the
// pods it placed there or counted against the node (reserveFor), and the volume limits of the node's instance type, for
// the drivers the node doesn't publish.
type nodeAdditions struct {
	hostPorts    *scheduling.HostPortUsage
	volumes      scheduling.Volumes
	volumeLimits map[string]int
}

// add adds a pod's host ports and volumes.
func (a nodeAdditions) add(pod *v1.Pod, volumes scheduling.Volumes) {
	a.hostPorts.Add(pod, scheduling.GetHostPorts(pod))
	a.volumes.Insert(volumes)
}

func NewExistingNode(n *state.StateNode, topology *Topology, taints []v1.Taint, daemonResources v1.ResourceList, instanceType *cloudprovider.InstanceType, isUnderConsolidateAfter bool) *ExistingNode {
	// the remaining daemonResources to schedule are the total daemonResources minus what has already scheduled
	resources.SubtractFrom(daemonResources, n.DaemonSetRequests())
	// If unexpected daemonset pods schedule to the node due to labels appearing on the node which cause the
	// DS to be able to schedule, we need to ensure that we don't let our remainingDaemonResources go negative as
	// it will cause us to mis-calculate the amount of remaining resources
	for k, v := range daemonResources {
		if v.AsApproximateFloat64() < 0 {
			v.Set(0)
			daemonResources[k] = v
		}
	}
	available := n.Available()
	node := &ExistingNode{
		StateNode:               n,
		cachedAvailable:         available,
		cachedTaints:            taints,
		topology:                topology,
		remainingResources:      resources.Subtract(available, daemonResources),
		requirements:            scheduling.NewLabelRequirements(n.Labels()),
		isUnderConsolidateAfter: isUnderConsolidateAfter,
		instanceType:            instanceType,
		added:                   nodeAdditions{hostPorts: scheduling.NewHostPortUsage(), volumes: scheduling.Volumes{}},
	}
	if instanceType != nil {
		node.added.volumeLimits = instanceType.VolumeAttachmentLimits
	}
	node.requirements.Add(scheduling.NewRequirement(v1.LabelHostname, v1.NodeSelectorOpIn, n.HostName()))
	topology.Register(v1.LabelHostname, n.HostName())
	return node
}

// existingNodeInput is what a placement check on an existing node is given: CanAdd's arguments.
type existingNodeInput struct {
	ctx       context.Context
	pod       *v1.Pod
	podData   *PodData
	volumes   scheduling.Volumes
	allocator *dynamicresources.Allocator
}

// existingNodeFit is what the steps of a placement check have found so far: the node's requirements with the pod
// placed, and the pod's DRA allocation.
type existingNodeFit struct {
	requirements scheduling.Requirements
	allocation   *dynamicresources.AllocationResult
}

// existingNodeStep is one step of the check whether a pod fits on an existing node. check fails if the pod doesn't
// fit, or adds to what the steps before found. replay says how a replay re-evaluates the step (Replay).
type existingNodeStep struct {
	name   string
	check  func(*ExistingNode, existingNodeInput, existingNodeFit) (existingNodeFit, error)
	replay func(placed) Replay
}

// existingNodeSteps are the steps of ExistingNode.CanAdd, in order. A new constraint is a new step here, with its
// replay; TestPlacementSteps lists the steps and says what else adding one takes.
var existingNodeSteps = []existingNodeStep{
	{name: "consolidate-after", check: (*ExistingNode).checkConsolidateAfter, replay: replayed},
	{name: "taints", check: (*ExistingNode).checkTaints, replay: replayed},
	{name: "volume-limits", check: (*ExistingNode).checkVolumeLimits, replay: replayed},
	{name: "host-ports", check: (*ExistingNode).checkHostPorts, replay: replayed},
	{name: "resources", check: (*ExistingNode).checkResources, replay: replayed},
	{name: "requirements", check: (*ExistingNode).checkRequirements, replay: replayed},
	{name: "volume-topology-and-topology", check: (*ExistingNode).checkAlternatives, replay: replayAlternatives},
}

// CanAdd returns whether the pod can be added to the ExistingNode: whether it passes every step of existingNodeSteps.
// It returns the node's requirements with the pod placed, and the pod's DRA allocation.
func (n *ExistingNode) CanAdd(ctx context.Context, pod *v1.Pod, podData *PodData, volumes scheduling.Volumes, allocator *dynamicresources.Allocator) (updatedRequirements scheduling.Requirements, allocationResult *dynamicresources.AllocationResult, err error) {
	in := existingNodeInput{ctx: ctx, pod: pod, podData: podData, volumes: volumes, allocator: allocator}
	var fit existingNodeFit
	for _, step := range existingNodeSteps {
		if fit, err = step.check(n, in, fit); err != nil {
			return nil, nil, err
		}
	}
	return fit.requirements, fit.allocation, nil
}

// unreplayable says why a replay can't re-evaluate the pod's placement on the node, or is "" (existingNodeSteps).
func (n *ExistingNode) unreplayable(_ context.Context, pod *v1.Pod, podData *PodData, volumes scheduling.Volumes) string {
	p := placed{pod: pod, podData: podData, volumes: volumes, topology: n.topology}
	for _, step := range existingNodeSteps {
		if why := step.replay(p).unreplayable(step.name); why != "" {
			return why
		}
	}
	return ""
}

// checkConsolidateAfter: a pod moving off a consolidation candidate doesn't go to a node under consolidateAfter.
// Pending pods and pods from deleting nodes may.
func (n *ExistingNode) checkConsolidateAfter(in existingNodeInput, fit existingNodeFit) (existingNodeFit, error) {
	if n.isUnderConsolidateAfter && !in.podData.ConsolidateAfterExempt {
		return fit, fmt.Errorf("node is under consolidateAfter")
	}
	return fit, nil
}

func (n *ExistingNode) checkTaints(in existingNodeInput, fit existingNodeFit) (existingNodeFit, error) {
	return fit, scheduling.Taints(n.cachedTaints).ToleratesPod(in.pod)
}

func (n *ExistingNode) checkVolumeLimits(in existingNodeInput, fit existingNodeFit) (existingNodeFit, error) {
	if err := n.VolumeUsage().ExceedsLimitsWith(n.added.volumeLimits, n.added.volumes, in.volumes); err != nil {
		return fit, fmt.Errorf("checking volume usage, %w", err)
	}
	return fit, nil
}

func (n *ExistingNode) checkHostPorts(in existingNodeInput, fit existingNodeFit) (existingNodeFit, error) {
	ports := scheduling.GetHostPorts(in.pod)
	for _, usage := range []*scheduling.HostPortUsage{n.HostPortUsage(), n.added.hostPorts} {
		if err := usage.Conflicts(in.pod, ports); err != nil {
			return fit, fmt.Errorf("checking host port usage, %w", err)
		}
	}
	return fit, nil
}

// checkResources comes before the requirements since it's a likely reason a pod won't schedule on an in-flight node,
// which at this point can't be increased in size.
func (n *ExistingNode) checkResources(in existingNodeInput, fit existingNodeFit) (existingNodeFit, error) {
	if !resources.Fits(in.podData.Requests, n.remainingResources) {
		return fit, fmt.Errorf("exceeds node resources")
	}
	return fit, nil
}

func (n *ExistingNode) checkRequirements(in existingNodeInput, fit existingNodeFit) (existingNodeFit, error) {
	return fit, n.requirements.Compatible(in.podData.Requirements)
}

// checkAlternatives tries each of the pod's volume topology alternatives, and takes the first that the topology and
// DRA accept. The selected constraints affect topology checks.
func (n *ExistingNode) checkAlternatives(in existingNodeInput, fit existingNodeFit) (existingNodeFit, error) {
	// avoid creating our temp set of requirements until after we've ensured that at least
	// the pod is compatible
	baseRequirements := scheduling.NewRequirements(n.requirements.Values()...)
	baseRequirements.Add(in.podData.Requirements.Values()...)

	volumeAlternatives := in.podData.VolumeRequirements
	if len(volumeAlternatives) == 0 {
		volumeAlternatives = []scheduling.Requirements{nil}
	}
	var lastErr error
	for _, volReqs := range volumeAlternatives {
		reqs, err := n.tryVolumeAlternative(in.pod, in.podData, baseRequirements, volReqs)
		if err != nil {
			lastErr = err
			continue
		}
		// Simulate DRA device allocation against this existing node. The node's requirements are immutable, so we don't
		// merge the result's requirements back in (the allocator validates topology compatibility internally); we only
		// need to confirm the claims can be satisfied and carry the allocation handle to commit on Add.
		if in.podData.HasResourceClaimRequests && in.allocator != nil {
			if in.podData.ResourceClaimErr != nil {
				return fit, in.podData.ResourceClaimErr
			}
			result, err := in.allocator.Allocate(in.ctx, &draExistingNode{en: n, instanceType: n.instanceType}, in.podData.ResourceClaims)
			if err != nil {
				lastErr = fmt.Errorf("allocating dynamic resources, %w", err)
				continue
			}
			return existingNodeFit{requirements: reqs, allocation: result}, nil
		}
		return existingNodeFit{requirements: reqs}, nil
	}
	return fit, lastErr
}

// tryVolumeAlternative attempts to add a pod with a specific set of volume requirements,
// checking topology compatibility against the existing node.
func (n *ExistingNode) tryVolumeAlternative(pod *v1.Pod, podData *PodData, baseRequirements scheduling.Requirements, volReqs scheduling.Requirements) (scheduling.Requirements, error) {
	nodeRequirements := scheduling.NewRequirements(baseRequirements.Values()...)

	// Add volume requirements to nodeRequirements ONLY (not to pod's affinity).
	// This ensures the existing node satisfies the selected volume topology constraints,
	// while TSC counting uses pod's original affinity.
	if volReqs != nil {
		if err := nodeRequirements.Compatible(volReqs); err != nil {
			return nil, fmt.Errorf("incompatible volume requirements, %w", err)
		}
		nodeRequirements.Add(volReqs.Values()...)
	}

	// Check Topology Requirements
	// NOTE: podData.StrictRequirements does NOT include volume requirements,
	// ensuring TSC counting uses pod's original affinity.
	topologyRequirements, err := n.topology.AddRequirements(pod, n.cachedTaints, podData.StrictRequirements, nodeRequirements)
	if err != nil {
		return nil, err
	}
	if err = nodeRequirements.Compatible(topologyRequirements); err != nil {
		return nil, err
	}
	nodeRequirements.Add(topologyRequirements.Values()...)
	return nodeRequirements, nil
}

// Add updates the ExistingNode to schedule the pod to this ExistingNode, updating
// the ExistingNode with new requirements and volumes based on the pod scheduling
func (n *ExistingNode) Add(ctx context.Context, pod *v1.Pod, podData *PodData, nodeRequirements scheduling.Requirements, volumes scheduling.Volumes, allocationResult *dynamicresources.AllocationResult) {
	// Update node
	n.Pods = append(n.Pods, pod)
	resources.SubtractFrom(n.remainingResources, podData.Requests)
	n.requirements = nodeRequirements
	n.topology.Record(pod, n.cachedTaints, nodeRequirements)
	n.added.add(pod, volumes)
	// Commit the DRA device allocation now that the placement decision is finalized. The Allocation handle is nil when
	// there were no new device allocations to commit (e.g. every claim was already allocated in-cluster).
	if allocationResult != nil && allocationResult.Allocation != nil {
		allocationResult.Allocation.Commit(ctx)
	}
}
