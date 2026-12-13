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
	"fmt"
	"sort"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Candidate is a node a method may disrupt, read at one moment: its NodePool, price, disruption cost and the pods that
// would move. Its record and pods are shared with cluster state and the informer cache: read them only.
type Candidate struct {
	*state.StateNode
	NodePool *v1.NodePool
	// Price is the node's hourly price, or 0 if it isn't known.
	Price float64
	// DisruptionCost is the cost of disrupting the node's pods, weighted by the node's remaining lifetime.
	DisruptionCost float64
	// RescheduleDisruptionCost is 1 plus the positive eviction costs of the pods that would move; the Balanced score
	// and ranking read it.
	RescheduleDisruptionCost float64

	class        Class
	instanceType *cloudprovider.InstanceType
	zone         string
	capacityType string
	// reschedulablePods are shared with the informer cache: read them only.
	reschedulablePods []*corev1.Pod
	// podBlockers marks a repair candidate whose pods block eviction; repair then needs a drain bound.
	podBlockers bool
}

// Key names the node in actions and footprints (NodeKey).
func (c *Candidate) Key() string { return NodeKey(c.StateNode) }

// InstanceType is the node's instance type, or nil if it isn't known.
func (c *Candidate) InstanceType() *cloudprovider.InstanceType { return c.instanceType }

// Zone is the node's topology zone label.
func (c *Candidate) Zone() string { return c.zone }

// CapacityType is the node's capacity type label.
func (c *Candidate) CapacityType() string { return c.capacityType }

// PodRequests sums the requests of the pods that would move.
func (c *Candidate) PodRequests() corev1.ResourceList {
	return resources.RequestsForPods(c.reschedulablePods...)
}

// IsEmpty reports that no pod would move.
func (c *Candidate) IsEmpty() bool { return len(c.reschedulablePods) == 0 }

// OwnedByStaticNodePool reports that the node's NodePool is static (has replicas).
func (c *Candidate) OwnedByStaticNodePool() bool { return c.NodePool.Spec.Replicas != nil }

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

// Clients are what the planner reads and writes the cluster with.
type Clients struct {
	Cluster       *state.Cluster
	KubeClient    client.Client
	CloudProvider cloudprovider.CloudProvider
	// ClusterCost is each NodePool's total cost, the Balanced score's denominator; nil sums candidate prices.
	ClusterCost *cost.ClusterCost
	// Terminator is the termination controller's drain, whose WaitingPods says what a drain waits for.
	Terminator *terminator.Terminator
	// Provisioner lists the pending pods and builds the scheduler simulations use.
	Provisioner *provisioning.Provisioner
	Clock       clock.Clock
}

// Reader is how checks and planning read the cluster. It keeps nothing: each method reads cluster state, the API
// server, the cloud provider and the clock as they are when it is called. Records are replaced, never edited, so
// nothing is copied. Methods and their checks read the Clients, NodePool, NodePools, NodeClaim, Node, InstanceTypes,
// PDBs, Now and Step; the rest is for the framework and its tests.
type Reader struct {
	Clients
	// busy names the nodes no method may take; nil names none.
	busy Busy
	// exec is the executor whose rules the reader's checks read through (the NodeClaims its moves launched, the
	// destinations' claims); nil reads none.
	exec *Executor
	// recorder publishes what candidacy finds (DisruptionBlocked, InvalidDoNotDisruptAnnotation) for a planning
	// reader; a reader for checks discards it, since rechecking a move is not planning it.
	recorder events.Recorder
	// step is the step the checks reading through the reader run before (Step1 at planning), and removing the source
	// step 3 is about to remove.
	step     Step
	removing *Candidate
	// dry marks a reader shadow mode reruns a check with: the check claims nothing and records nothing in the move.
	dry bool
}

// Busy names the nodes that are not candidates of any method: the sources of moves in flight, and nodes held back
// (a drain given up within the drain timeout, or a move a check stopped in this pass or the last).
type Busy interface {
	Busy(key string) bool
}

// NewReader returns a reader of the cluster, whose checks read through exec's rules (nil: none).
func NewReader(c Clients, busy Busy, exec *Executor) *Reader {
	return &Reader{Clients: c, busy: busy, exec: exec, recorder: discardEvents{}, step: Step1}
}

// Planning returns a reader that publishes what candidacy finds.
func (r *Reader) Planning(recorder events.Recorder) *Reader {
	p := *r
	p.recorder = recorder
	return &p
}

// Now is the reader's clock.
func (r *Reader) Now() time.Time { return r.Clock.Now() }

// Node returns the record of the node with a key (NodeKey), or nil.
func (r *Reader) Node(key string) *state.StateNode { return r.Cluster.Node(key) }

// nodes returns every node's record, ordered by provider ID.
func (r *Reader) nodes() state.StateNodes {
	nodes := r.Cluster.ListNodes()
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ProviderID() < nodes[j].ProviderID() })
	return nodes
}

// InstanceTypes are the instance types the cloud provider offers the NodePool that its requirements allow.
func (r *Reader) InstanceTypes(ctx context.Context, np *v1.NodePool) ([]*cloudprovider.InstanceType, error) {
	its, err := r.CloudProvider.GetInstanceTypes(ctx, np)
	if err != nil {
		return nil, err
	}
	reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(np.Spec.Template.Spec.Requirements...)
	return lo.Filter(its, func(it *cloudprovider.InstanceType, _ int) bool { return it.Requirements.Compatible(reqs) == nil }), nil
}

// InZone is the requirement of a zone, to narrow offerings with.
func InZone(zone string) scheduling.Requirements {
	return scheduling.NewRequirements(scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zone))
}

// NodePools returns the managed NodePools by name.
func (r *Reader) NodePools(ctx context.Context) (map[string]*v1.NodePool, error) {
	list, err := nodepoolutils.ListManaged(ctx, r.KubeClient, r.CloudProvider)
	if err != nil {
		return nil, fmt.Errorf("listing node pools, %w", err)
	}
	return lo.KeyBy(list, func(np *v1.NodePool) string { return np.Name }), nil
}

// NodePool returns the managed NodePool named name, or nil if there is none.
func (r *Reader) NodePool(ctx context.Context, name string) (*v1.NodePool, error) {
	pools, err := r.NodePools(ctx)
	if err != nil {
		return nil, err
	}
	return pools[name], nil
}

// NodeClaim reads the NodeClaim named name from the API server, as cluster state can lag; nil if there is none.
func (r *Reader) NodeClaim(ctx context.Context, name string) (*v1.NodeClaim, error) {
	nc := &v1.NodeClaim{}
	if err := r.KubeClient.Get(ctx, client.ObjectKey{Name: name}, nc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return nc, nil
}

// listing is what deciding candidacy reads besides the nodes, read once so that a listing describes one moment: the
// NodePools, their instance types, the PDBs, and the time.
type listing struct {
	pools         map[string]*v1.NodePool
	instanceTypes map[string]map[string]*cloudprovider.InstanceType
	pdbs          pdb.Limits
	clock         clock.Clock
}

func (r *Reader) listing(ctx context.Context) (*listing, error) {
	pools, err := r.NodePools(ctx)
	if err != nil {
		return nil, err
	}
	its := map[string]map[string]*cloudprovider.InstanceType{}
	for name, np := range pools {
		list, err := r.CloudProvider.GetInstanceTypes(ctx, np)
		if err != nil {
			// A NodePool whose instance types can't be listed has no candidates; the others still do.
			log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).Error(err, "failed listing instance types")
			continue
		}
		if len(list) > 0 {
			its[name] = lo.KeyBy(list, func(it *cloudprovider.InstanceType) string { return it.Name })
		}
	}
	pdbs, err := r.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	// Every node of a listing gets the same time, so the same disruption cost.
	return &listing{pools: pools, instanceTypes: its, pdbs: pdbs, clock: fixedNow{Clock: r.Clock, now: r.Clock.Now()}}, nil
}

type fixedNow struct {
	clock.Clock
	now time.Time
}

func (c fixedNow) Now() time.Time                  { return c.now }
func (c fixedNow) Since(t time.Time) time.Duration { return c.now.Sub(t) }

// candidate returns the node's candidate of class, or why it isn't one.
func (r *Reader) candidate(ctx context.Context, sn *state.StateNode, class Class, in *listing) (*Candidate, string) {
	if r.busy != nil && r.busy.Busy(NodeKey(sn)) {
		return nil, "another move has the node, or it is held back"
	}
	blocked := func(why string) string {
		// Only Karpenter-managed nodes get an event.
		if sn.NodeClaim != nil {
			r.recorder.Publish(disruptionevents.Blocked(sn.Node, sn.NodeClaim, why)...)
		}
		return why
	}
	if class == Repair && sn.NodeClaim != nil && sn.Labels()[v1.NodePoolLabelKey] == "" {
		return nil, blocked("repair requires a NodePool to construct and budget a safe replacement")
	}
	if err := nodeBlocks(class, sn, in.clock); err != nil {
		return nil, blocked(pretty.Sentence(err.Error()))
	}
	poolName := sn.Labels()[v1.NodePoolLabelKey]
	np, its := in.pools[poolName], in.instanceTypes[poolName]
	if np == nil || its == nil {
		return nil, blocked(fmt.Sprintf("NodePool not found (NodePool=%s)", poolName))
	}
	instanceType := its[sn.Labels()[corev1.LabelInstanceTypeStable]]
	pods, podBlockers, err := r.podsOf(ctx, sn, class, in)
	if err != nil {
		return nil, blocked(pretty.Sentence(err.Error()))
	}
	reschedulable := lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return podutils.IsReschedulable(p) })
	price, _ := cloudprovider.PriceNodeClaim(ctx, sn.NodeClaim, instanceType)
	return &Candidate{
		StateNode:                sn,
		NodePool:                 np,
		Price:                    price,
		DisruptionCost:           disruptionutils.ReschedulingCost(ctx, pods) * disruptionutils.LifetimeRemaining(in.clock, np, sn.NodeClaim),
		RescheduleDisruptionCost: disruptionutils.ComputeRescheduleDisruptionCost(ctx, reschedulable),
		class:                    class,
		instanceType:             instanceType,
		zone:                     sn.Labels()[corev1.LabelTopologyZone],
		capacityType:             sn.Labels()[v1.CapacityTypeLabelKey],
		reschedulablePods:        reschedulable,
		podBlockers:              podBlockers,
	}, ""
}

// Candidates lists every node that is a candidate of class, by provider ID. It is the one way planning and checks
// list candidates.
func (r *Reader) Candidates(ctx context.Context, class Class) ([]*Candidate, error) {
	in, err := r.listing(ctx)
	if err != nil {
		return nil, err
	}
	var out []*Candidate
	for _, sn := range r.nodes() {
		if c, _ := r.candidate(ctx, sn, class, in); c != nil {
			out = append(out, c)
		}
	}
	return out, nil
}

// discardEvents is the recorder of a reader for checks.
type discardEvents struct{}

func (discardEvents) Publish(...events.Event) {}
