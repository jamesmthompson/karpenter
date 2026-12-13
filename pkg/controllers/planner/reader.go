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
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
)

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

// movesInFlight are the moves in flight, when the reader's busy nodes are the steps' (*Steps); otherwise none.
func (r *Reader) movesInFlight() []*Move {
	if s, ok := r.busy.(*Steps); ok && s != nil {
		return s.Moves()
	}
	return nil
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

// discardEvents is the recorder of a reader for checks.
type discardEvents struct{}

func (discardEvents) Publish(...events.Event) {}
