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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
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
			if _, ok := cluster.ChangedSince(at, k); ok {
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

	It("records the node for node and NodeClaim updates", func() {
		node.Labels["x"] = "y"
		ExpectApplied(ctx, env.Client, node)
		ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node))
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
		Expect(changed(state.NodeKey("other"))).To(BeEmpty())

		mark()
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
	})
	It("records the node for deletions", func() {
		cluster.DeleteNodeClaim(nodeClaim.Name)
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
		mark()
		cluster.DeleteNode(node.Name)
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
	})
	It("records the node for marks for deletion and nominations", func() {
		cluster.MarkForDeletion(pid())
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
		mark()
		cluster.UnmarkForDeletion(pid())
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
		mark()
		cluster.NominateNodeForPod(ctx, pid())
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
	})
	It("records only the nodes whose buffer pod count changed", func() {
		cluster.UpdateBufferPodCounts(map[string]int{pid(): 1, "b": 2})
		Expect(changed(state.NodeKey(pid()), state.NodeKey("b"))).To(HaveLen(2))
		mark()
		cluster.UpdateBufferPodCounts(map[string]int{pid(): 1, "c": 1})
		Expect(changed(state.NodeKey(pid()))).To(BeEmpty())
		Expect(changed(state.NodeKey("b"), state.NodeKey("c"))).To(HaveLen(2))
	})
	It("records the node a pod binds to, and every change to a bound pod", func() {
		pod := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(pod))
		Expect(changed(state.NodeKey(pid()))).To(BeEmpty())

		ExpectManualBinding(ctx, env.Client, pod, node)
		ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(pod))
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))

		mark()
		ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(pod))
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))

		mark()
		cluster.DeletePod(client.ObjectKeyFromObject(pod))
		Expect(changed(state.NodeKey(pid()))).To(HaveLen(1))
	})
	It("records keys changed by their owners", func() {
		cluster.Changed(state.NodePoolSpecKey("a"), state.QueueKey(pid()))
		Expect(changed(state.NodePoolSpecKey("a"), state.QueueKey(pid()))).To(HaveLen(2))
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
	// Each change below updates only one of the two objects, and reconciles only its controller, so a change path that
	// recounted the wrong node would not be hidden by the other object's reconcile.
	It("matches a recount after changes to only the Node or only the NodeClaim", func() {
		reconcileNode := func() {
			GinkgoHelper()
			ExpectApplied(ctx, env.Client, node)
			ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node))
		}
		reconcileNodeClaim := func() {
			GinkgoHelper()
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		}
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1})

		By("the Node alone becomes NotReady, then Ready")
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
		reconcileNode()
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1, DisruptingOrNotReady: 1})
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		reconcileNode()
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1})

		By("the NodeClaim alone becomes InstanceTerminating, then not")
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeInstanceTerminating)
		reconcileNodeClaim()
		expectCount(nodePool.Name, state.BudgetCount{})
		Expect(nodeClaim.StatusConditions().Clear(v1.ConditionTypeInstanceTerminating)).To(Succeed())
		reconcileNodeClaim()
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1})

		By("the NodeClaim gets a deletion timestamp, as expiration, interruption or a user's delete gives it")
		ExpectDeletionTimestampSet(ctx, env.Client, nodeClaim)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1, Disrupting: 1, DisruptingOrNotReady: 1})

		By("the NodeClaim is deleted while its Node remains")
		ExpectFinalizersRemoved(ctx, env.Client, nodeClaim)
		ExpectNotFound(ctx, env.Client, nodeClaim)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		Expect(ExpectStateNodeExists(cluster, node).Managed()).To(BeFalse())
		expectCount(nodePool.Name, state.BudgetCount{})
	})
	It("matches a recount when the NodePool label that counts changes at registration", func() {
		// Until the Node is registered, its NodeClaim's labels count.
		nodeClaim2, node2 := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: "claim-pool",
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypes[0].Name}},
			Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
		})
		node2.Labels[v1.NodePoolLabelKey] = "node-pool"
		node2.Labels[v1.NodeInitializedLabelKey] = "true"
		delete(node2.Labels, v1.NodeRegisteredLabelKey)
		node2.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		ExpectApplied(ctx, env.Client, nodeClaim2, node2)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim2))
		ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node2))
		expectCount("claim-pool", state.BudgetCount{Nodes: 1})
		expectCount("node-pool", state.BudgetCount{})

		node2.Labels[v1.NodeRegisteredLabelKey] = "true"
		ExpectApplied(ctx, env.Client, node2)
		ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node2))
		expectCount("claim-pool", state.BudgetCount{})
		expectCount("node-pool", state.BudgetCount{Nodes: 1})
	})
	It("matches a recount when a NodeClaim gets its provider ID after creation, and its Node was seen first", func() {
		nodeClaim2, node2 := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypes[0].Name}},
			Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
		})
		providerID := nodeClaim2.Status.ProviderID
		nodeClaim2.Status.ProviderID = ""
		ExpectApplied(ctx, env.Client, nodeClaim2, node2)
		initialized := []*corev1.Node{node2}
		ExpectMakeNodesInitialized(ctx, env.Client, env.Clock, initialized...)
		node2 = initialized[0]
		// The Node, seen before any NodeClaim has its provider ID, is not managed and counts nothing.
		ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(node2))
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim2))
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 1})

		nodeClaim2.Status.ProviderID = providerID
		ExpectApplied(ctx, env.Client, nodeClaim2)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim2))
		Expect(ExpectStateNodeExists(cluster, node2).Managed()).To(BeTrue())
		expectCount(nodePool.Name, state.BudgetCount{Nodes: 2})
	})
	// The budget check reads the kept counts (Reader.Budgets) instead of recounting the NodePool's nodes, which costs
	// too much at 5,000 nodes. The counts are right only if every change to cluster state recounts the nodes it touched;
	// this spec makes each kind of change in turn and compares the kept counts with a recount after each one.
	It("matches a recount after every kind of cluster state change", func() {
		pod := test.Pod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}}})
		inflight := test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}},
			Status:     v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
		})
		ds := test.DaemonSet()
		setCondition := func(t corev1.NodeConditionType, status corev1.ConditionStatus) {
			node.Status.Conditions = []corev1.NodeCondition{{Type: t, Status: status}}
		}
		changes := []struct {
			name string
			do   func()
		}{
			{"in-flight NodeClaim", func() {
				ExpectApplied(ctx, env.Client, inflight)
				ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(inflight))
			}},
			{"node NotReady", func() { setCondition(corev1.NodeReady, corev1.ConditionFalse); update() }},
			{"node Ready", func() { setCondition(corev1.NodeReady, corev1.ConditionTrue); update() }},
			{"mark for deletion", func() { cluster.MarkForDeletion(node.Spec.ProviderID) }},
			{"unmark for deletion", func() { cluster.UnmarkForDeletion(node.Spec.ProviderID) }},
			{"nomination", func() { cluster.NominateNodeForPod(ctx, node.Spec.ProviderID) }},
			{"rebooting", func() {
				nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeRebooting)
				update()
			}},
			{"reboot succeeded, not initialized", func() {
				nodeClaim.StatusConditions().SetFalse(v1.ConditionTypeRebooting, v1.RebootReasonSucceeded, "")
				delete(node.Labels, v1.NodeInitializedLabelKey)
				update()
			}},
			{"initialized again", func() { initialize(); update() }},
			{"instance terminating", func() {
				nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeInstanceTerminating)
				update()
			}},
			{"instance no longer terminating", func() {
				Expect(nodeClaim.StatusConditions().Clear(v1.ConditionTypeInstanceTerminating)).To(Succeed())
				update()
			}},
			{"pod bound", func() {
				ExpectApplied(ctx, env.Client, pod)
				ExpectManualBinding(ctx, env.Client, pod, node)
				ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(pod))
			}},
			{"pod scheduling records", func() {
				cluster.AckPods(pod)
				cluster.MarkPodSchedulingDecisions(ctx, nil, map[string][]*corev1.Pod{nodePool.Name: {pod}}, nil)
				cluster.UpdatePodToNodeClaimMapping(map[string][]*corev1.Pod{nodeClaim.Name: {pod}})
				cluster.ClearPodSchedulingMappings(client.ObjectKeyFromObject(pod))
			}},
			{"buffer pods", func() { cluster.UpdateBufferPodCounts(map[string]int{node.Spec.ProviderID: 1}) }},
			{"pod deleted", func() { cluster.DeletePod(client.ObjectKeyFromObject(pod)) }},
			{"daemonset", func() {
				ExpectApplied(ctx, env.Client, ds)
				ExpectReconcileSucceeded(ctx, daemonsetController, client.ObjectKeyFromObject(ds))
				cluster.DeleteDaemonSet(client.ObjectKeyFromObject(ds))
			}},
			{"NodePool label changed", func() {
				node.Labels[v1.NodePoolLabelKey] = "other"
				nodeClaim.Labels[v1.NodePoolLabelKey] = "other"
				update()
			}},
			{"NodePool label back", func() {
				node.Labels[v1.NodePoolLabelKey] = nodePool.Name
				nodeClaim.Labels[v1.NodePoolLabelKey] = nodePool.Name
				update()
			}},
			{"node deleted", func() { cluster.DeleteNode(node.Name) }},
			{"NodeClaim deleted", func() { cluster.DeleteNodeClaim(nodeClaim.Name) }},
			{"in-flight NodeClaim deleted", func() { cluster.DeleteNodeClaim(inflight.Name) }},
			{"node and NodeClaim again", func() {
				nodeClaim.ResourceVersion, node.ResourceVersion = "", ""
				update()
			}},
			{"reset", func() { cluster.Reset() }},
		}
		for _, c := range changes {
			By(c.name)
			c.do()
			Expect(cluster.VerifyBudgetCounts()).To(Succeed(), c.name)
		}
	})
})
