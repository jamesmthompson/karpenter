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
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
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

// Class is the class the candidate was read as.
func (c *Candidate) Class() Class { return c.class }

// InstanceType is the node's instance type, or nil if it isn't known.
func (c *Candidate) InstanceType() *cloudprovider.InstanceType { return c.instanceType }

// Zone is the node's topology zone label.
func (c *Candidate) Zone() string { return c.zone }

// CapacityType is the node's capacity type label.
func (c *Candidate) CapacityType() string { return c.capacityType }

// ReschedulablePods are the pods that move when the node is disrupted.
func (c *Candidate) ReschedulablePods() []*corev1.Pod { return c.reschedulablePods }

// PodRequests sums the requests of the pods that would move.
func (c *Candidate) PodRequests() corev1.ResourceList {
	return resources.RequestsForPods(c.reschedulablePods...)
}

// IsEmpty reports that no pod would move.
func (c *Candidate) IsEmpty() bool { return len(c.reschedulablePods) == 0 }

// HasPodBlockers reports that a repair candidate's pods block eviction.
func (c *Candidate) HasPodBlockers() bool { return c.podBlockers }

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

// Reader is how checks and planning read the cluster. It keeps nothing: each method reads cluster state, the API
// server, the cloud provider and the clock as they are when it is called. Records are replaced, never edited, so
// nothing is copied.
type Reader struct {
	cluster       *state.Cluster
	kubeClient    client.Client
	cloudProvider cloudprovider.CloudProvider
	clock         clock.Clock
}

// NewReader returns a reader of the cluster.
func NewReader(cluster *state.Cluster, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, clk clock.Clock) *Reader {
	return &Reader{cluster: cluster, kubeClient: kubeClient, cloudProvider: cloudProvider, clock: clk}
}

// Now is the reader's clock.
func (r *Reader) Now() time.Time { return r.clock.Now() }

// Node returns the record of the node with a key (NodeKey), or nil.
func (r *Reader) Node(key string) *state.StateNode { return r.cluster.Node(key) }

// nodes returns every node's record, ordered by provider ID.
func (r *Reader) nodes() state.StateNodes {
	nodes := r.cluster.ListNodes()
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ProviderID() < nodes[j].ProviderID() })
	return nodes
}

// NodePools returns the managed NodePools by name.
func (r *Reader) NodePools(ctx context.Context) (map[string]*v1.NodePool, error) {
	list, err := nodepoolutils.ListManaged(ctx, r.kubeClient, r.cloudProvider)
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

// PDBs returns the PodDisruptionBudgets' limits.
func (r *Reader) PDBs(ctx context.Context) (pdb.Limits, error) {
	limits, err := pdb.NewLimits(ctx, r.kubeClient)
	if err != nil {
		return nil, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
	}
	return limits, nil
}
