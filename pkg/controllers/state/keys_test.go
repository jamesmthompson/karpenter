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

package state_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/controllers/state/informer"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Keyed changes", func() {
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	var at uint64

	// changed returns the keys among keys that changed since at.
	changed := func(keys ...state.Key) []state.Key {
		var out []state.Key
		for _, k := range keys {
			if cluster.LastChanged(k) > at {
				out = append(out, k)
			}
		}
		return out
	}
	mark := func() { at = cluster.Version() }

	BeforeEach(func() {
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypes[0].Name,
			}},
			Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
		})
		ExpectApplied(ctx, env.Client, nodeClaim, node)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node))
		mark()
	})

	pid := func() string { return node.Spec.ProviderID }

	It("records the node and its NodePool for node and NodeClaim updates", func() {
		node.Labels["x"] = "y"
		ExpectApplied(ctx, env.Client, node)
		ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node))
		Expect(changed(state.NodeKey(pid()), state.PoolKey(nodePool.Name))).To(HaveLen(2))
		Expect(changed(state.NodeKey("other"), state.PoolKey("other"), state.PendingKey)).To(BeEmpty())

		mark()
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		Expect(changed(state.NodeKey(pid()), state.PoolKey(nodePool.Name))).To(HaveLen(2))
	})
	It("records the node and its NodePool for deletions", func() {
		cluster.DeleteNodeClaim(nodeClaim.Name)
		Expect(changed(state.NodeKey(pid()), state.PoolKey(nodePool.Name))).To(HaveLen(2))
		mark()
		cluster.DeleteNode(node.Name)
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
	})
	It("records the node and its NodePool for marks for deletion and nominations", func() {
		cluster.MarkForDeletion(pid())
		Expect(changed(state.NodeKey(pid()), state.PoolKey(nodePool.Name))).To(HaveLen(2))
		mark()
		cluster.UnmarkForDeletion(pid())
		Expect(changed(state.NodeKey(pid()), state.PoolKey(nodePool.Name))).To(HaveLen(2))
		mark()
		cluster.NominateNodeForPod(ctx, pid())
		Expect(changed(state.NodeKey(pid()), state.PoolKey(nodePool.Name))).To(HaveLen(2))
	})
	It("records only the nodes whose buffer pod count changed", func() {
		cluster.UpdateBufferPodCounts(map[string]int{pid(): 1, "b": 2})
		Expect(changed(state.NodeKey(pid()), state.NodeKey("b"))).To(HaveLen(2))
		mark()
		cluster.UpdateBufferPodCounts(map[string]int{pid(): 1, "c": 1})
		Expect(changed(state.NodeKey(pid()))).To(BeEmpty())
		Expect(changed(state.NodeKey("b"), state.NodeKey("c"))).To(HaveLen(2))
	})
	It("records a pending pod, the pending set and its namespace, then its node when it binds", func() {
		pod := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(pod))
		podKey := state.PendingPodKey(client.ObjectKeyFromObject(pod))
		Expect(changed(podKey, state.PendingKey, state.NamespaceKey(pod.Namespace))).To(HaveLen(3))
		Expect(changed(state.NodeKey(pid()))).To(BeEmpty())
		changes, complete := cluster.PendingChangesSince(at)
		Expect(complete).To(BeTrue())
		Expect(changes).ToNot(BeEmpty())
		Expect(changes[0].Pod).To(Equal(client.ObjectKeyFromObject(pod)))

		mark()
		ExpectManualBinding(ctx, env.Client, pod, node)
		ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(pod))
		Expect(changed(podKey, state.PendingKey, state.NodeKey(pid()), state.PoolKey(nodePool.Name))).To(HaveLen(4))

		// A status update of a bound pod changes only its node, its NodePool and its namespace.
		mark()
		ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(pod))
		Expect(changed(podKey, state.PendingKey)).To(BeEmpty())
		Expect(changed(state.NodeKey(pid()), state.PoolKey(nodePool.Name), state.NamespaceKey(pod.Namespace))).To(HaveLen(3))

		mark()
		cluster.DeletePod(client.ObjectKeyFromObject(pod))
		Expect(changed(podKey, state.PendingKey)).To(BeEmpty())
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
	})
	It("records keys changed by their owners", func() {
		cluster.Changed(state.NodePoolSpecKey("a"), state.PDBKey(types.NamespacedName{Namespace: "ns", Name: "p"}))
		Expect(changed(state.NodePoolSpecKey("a"), state.PDBKey(types.NamespacedName{Namespace: "ns", Name: "p"}))).To(HaveLen(2))
		Expect(changed(state.NodePoolSpecKey("b"))).To(BeEmpty())
		k, ok := cluster.ChangedSince(at, state.NodePoolSpecKey("b"), state.NodePoolSpecKey("a"))
		Expect(ok).To(BeTrue())
		Expect(k).To(Equal(state.NodePoolSpecKey("a")))
	})
	It("changes the epoch on reset", func() {
		epoch := cluster.Epoch()
		cluster.Reset()
		Expect(cluster.Epoch()).ToNot(Equal(epoch))
	})
	It("records the NodePool object when the NodePool informer sees it", func() {
		ExpectReconcileSucceeded(ctx, nodePoolController, client.ObjectKeyFromObject(nodePool))
		Expect(changed(state.NodePoolSpecKey(nodePool.Name))).To(HaveLen(1))
	})
	It("records instance types and prices when pricing refreshes", func() {
		ExpectSingletonReconciled(ctx, informer.NewPricingController(env.Client, cloudProvider, clusterCost).WithCluster(cluster))
		Expect(changed(state.InstanceTypesKey, state.PricingKey)).To(HaveLen(2))
	})
	It("records DaemonSets", func() {
		cluster.DeleteDaemonSet(types.NamespacedName{Namespace: "ns", Name: "ds"})
		Expect(changed(state.DaemonSetsKey)).To(HaveLen(1))
	})
	It("records a PDB, and its namespace when it is created, changes its spec or is deleted", func() {
		pdbController := informer.NewPDBController(env.Client, cluster)
		pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"app": "a"}, MaxUnavailable: lo.ToPtr(intstr.FromInt32(1))})
		ExpectApplied(ctx, env.Client, pdb)
		key, nsKey := state.PDBKey(client.ObjectKeyFromObject(pdb)), state.PDBInNamespaceKey(pdb.Namespace)
		ExpectReconcileSucceeded(ctx, pdbController, client.ObjectKeyFromObject(pdb))
		Expect(changed(key, nsKey)).To(HaveLen(2))

		// A status change (same generation) changes only the PDB.
		mark()
		ExpectReconcileSucceeded(ctx, pdbController, client.ObjectKeyFromObject(pdb))
		Expect(changed(key)).To(HaveLen(1))
		Expect(changed(nsKey)).To(BeEmpty())

		mark()
		pdb.Spec.MaxUnavailable = lo.ToPtr(intstr.FromInt32(2))
		ExpectApplied(ctx, env.Client, pdb)
		ExpectReconcileSucceeded(ctx, pdbController, client.ObjectKeyFromObject(pdb))
		Expect(changed(key, nsKey)).To(HaveLen(2))

		mark()
		ExpectDeleted(ctx, env.Client, pdb)
		ExpectReconcileSucceeded(ctx, pdbController, client.ObjectKeyFromObject(pdb))
		Expect(changed(key, nsKey)).To(HaveLen(2))
	})
	It("records the NodePool for NodePoolState changes", func() {
		cluster.NodePoolState.ReserveNodeCount(nodePool.Name, 10, 1)
		Expect(changed(state.PoolKey(nodePool.Name))).To(HaveLen(1))
		mark()
		cluster.NodePoolState.ReleaseNodeCount(nodePool.Name, 1)
		Expect(changed(state.PoolKey(nodePool.Name))).To(HaveLen(1))
	})
})

var _ = Describe("Budget counts", func() {
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node

	// expectCount checks a NodePool's kept budget count, and that it matches a recount of every node.
	expectCount := func(pool string, want state.BudgetCount) {
		GinkgoHelper()
		Expect(cluster.BudgetCount(pool)).To(Equal(want))
		Expect(cluster.VerifyBudgetCounts()).To(Succeed())
	}
	// initialize marks the node initialized; ExpectMakeNodesInitialized replaces the node it is given.
	initialize := func() {
		nodes := []*corev1.Node{node}
		ExpectMakeNodesInitialized(ctx, env.Client, env.Clock, nodes...)
		node = nodes[0]
	}
	update := func() {
		ExpectApplied(ctx, env.Client, nodeClaim, node)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node))
	}

	BeforeEach(func() {
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypes[0].Name,
			}},
			Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
		})
		ExpectApplied(ctx, env.Client, nodeClaim, node)
		initialize()
		update()
	})

	It("counts an initialized node, and follows marks for deletion and readiness", func() {
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1})

		cluster.MarkForDeletion(node.Spec.ProviderID)
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1, Disrupting: 1, DisruptingOrNotReady: 1})
		Expect(cluster.BudgetCount(nodePool.Name).DisruptingFor(v1.DisruptionReasonUnhealthy)).To(Equal(1))
		cluster.UnmarkForDeletion(node.Spec.ProviderID)
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1})

		// A NotReady node counts against every reason's budget but Unhealthy's.
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
		update()
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1, DisruptingOrNotReady: 1})
		Expect(cluster.BudgetCount(nodePool.Name).DisruptingFor(v1.DisruptionReasonUnhealthy)).To(Equal(0))
		Expect(cluster.BudgetCount(nodePool.Name).DisruptingFor(v1.DisruptionReasonDrifted)).To(Equal(1))
	})
	It("moves a node's count when its NodePool label changes, and drops it when it is no longer managed", func() {
		node.Labels[v1.NodePoolLabelKey] = "other"
		nodeClaim.Labels[v1.NodePoolLabelKey] = "other"
		update()
		expectCount(nodePool.Name, state.BudgetCount{})
		expectCount("other", state.BudgetCount{Nodes: 1})

		cluster.DeleteNodeClaim(nodeClaim.Name)
		expectCount("other", state.BudgetCount{})
	})
	It("drops a deleted node, and every count on Reset", func() {
		cluster.MarkForDeletion(node.Spec.ProviderID)
		cluster.DeleteNode(node.Name)
		cluster.DeleteNodeClaim(nodeClaim.Name)
		expectCount(nodePool.Name, state.BudgetCount{})

		nodeClaim2, node2 := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypes[0].Name}},
			Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
		})
		nodeClaim, node = nodeClaim2, node2
		ExpectApplied(ctx, env.Client, nodeClaim, node)
		initialize()
		update()
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1})
		cluster.Reset()
		expectCount(nodePool.Name, state.BudgetCount{})
	})
})
