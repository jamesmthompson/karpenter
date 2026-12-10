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

package disruption_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// consolidatableNodes are n NodeClaims and nodes of the cheapest instance type in nodePool, each with room for 32 CPUs.
func consolidatableNodes(nodePool *v1.NodePool, n int) ([]*v1.NodeClaim, []*corev1.Node) {
	nodeClaims, nodes := test.NodeClaimsAndNodes(n, v1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			v1.NodePoolLabelKey:            nodePool.Name,
			corev1.LabelInstanceTypeStable: leastExpensiveInstance.Name,
			v1.CapacityTypeLabelKey:        leastExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
			corev1.LabelTopologyZone:       leastExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
		}},
		Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100"),
		}},
	})
	for _, nc := range nodeClaims {
		nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		// A finalizer keeps a deleted NodeClaim readable, as the termination finalizer does.
		nc.Finalizers = append(nc.Finalizers, "test/keep")
	}
	return nodeClaims, nodes
}

// expectReopened expects the node open again: no taint, no DisruptionReason or drain record on its NodeClaim, not
// marked for deletion, and none of its pods on the eviction queue.
func expectReopened(nc *v1.NodeClaim, node *corev1.Node) {
	GinkgoHelper()
	Expect(ExpectExists(ctx, env.Client, node).Spec.Taints).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
	nc = ExpectExists(ctx, env.Client, nc)
	Expect(nc.DeletionTimestamp.IsZero()).To(BeTrue())
	Expect(nc.StatusConditions().Get(v1.ConditionTypeDisruptionReason)).To(BeNil())
	Expect(nc.StatusConditions().Get(v1.ConditionTypeDrained)).To(BeNil())
	Expect(nc.Annotations).ToNot(HaveKey(v1.NodeClaimTerminationTimestampAnnotationKey))
	Expect(cluster.Node(nc.Status.ProviderID).MarkedForDeletion()).To(BeFalse())
	pods := ExpectNodePods(node.Name)
	Expect(lo.SomeBy(pods, func(p *corev1.Pod) bool { return evictionQueue.Has(p) })).To(BeFalse())
}

// rsPod is a pod a ReplicaSet owns, created with opts.
func rsPod(opts test.PodOptions) *corev1.Pod {
	GinkgoHelper()
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	opts.ObjectMeta.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
	}}
	pod := test.Pod(opts)
	ExpectApplied(ctx, env.Client, pod)
	return pod
}

// ExpectNodePods are the pods bound to a node.
func ExpectNodePods(name string) []*corev1.Pod {
	GinkgoHelper()
	list := &corev1.PodList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())
	return lo.FilterMap(list.Items, func(p corev1.Pod, _ int) (*corev1.Pod, bool) { return &p, p.Spec.NodeName == name })
}

// writeErrorClient fails every patch, and every status patch, while fail is set: an API brownout for one writer.
type writeErrorClient struct {
	client.Client
	fail *atomic.Bool
}

var errBrownout = fmt.Errorf("the API server is unavailable")

func (c *writeErrorClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if c.fail.Load() {
		return errBrownout
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *writeErrorClient) Status() client.SubResourceWriter {
	return &writeErrorStatus{SubResourceWriter: c.Client.Status(), fail: c.fail}
}

type writeErrorStatus struct {
	client.SubResourceWriter
	fail *atomic.Bool
}

func (w *writeErrorStatus) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if w.fail.Load() {
		return errBrownout
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

var _ = Describe("A move removes only empty nodes", func() {
	var nodePool *v1.NodePool
	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		ExpectApplied(ctx, env.Client, nodePool)
	})
	AfterEach(func() {
		for _, nc := range ExpectNodeClaims(ctx, env.Client) {
			ExpectFinalizersRemoved(ctx, env.Client, nc)
		}
	})

	Context("A consolidation delete", func() {
		var nodeClaims []*v1.NodeClaim
		var nodes []*corev1.Node
		var keep, source *corev1.Node
		var sourceNC *v1.NodeClaim
		var move *disruption.Move
		var moved *corev1.Pod
		BeforeEach(func() {
			nodeClaims, nodes = consolidatableNodes(nodePool, 2)
			for i := range nodes {
				ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
			}
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
			bindPodTo(nodes[0], nil)
			bindPodTo(nodes[0], nil)
			moved = bindPodTo(nodes[1], nil)
			moved.Labels = lo.Assign(moved.Labels, map[string]string{"app": "moved"})
			ExpectApplied(ctx, env.Client, moved)
			ExpectPodsStateUpdated(ExpectNodePods(nodes[0].Name)...)
			ExpectPodsStateUpdated(moved)

			ExpectSingletonReconciled(ctx, disruptionController)
			moves := queue.GetMoves()
			Expect(moves).To(HaveLen(1))
			move = moves[0]
			Expect(move.Launches()).To(BeEmpty())
			Expect(move.Sources()).To(HaveLen(1))
			sourceNC = move.Sources()[0].NodeClaim
			source = lo.Ternary(move.Sources()[0].Node.Name == nodes[0].Name, nodes[0], nodes[1])
			keep = lo.Ternary(source == nodes[0], nodes[1], nodes[0])
			Expect(source.Name).To(Equal(nodes[1].Name))
		})
		It("drains the source before it deletes it, and doesn't delete it while pods are on it", Label("P0.5", "P0.17", "P3.15", "P3.36", "P5.13"), func() {
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			// Step 2 started: the pod is queued for eviction, and the NodeClaim is not deleted.
			Expect(move.DrainStarted()).To(BeTrue())
			Expect(evictionQueue.Has(moved)).To(BeTrue())
			stored := ExpectExists(ctx, env.Client, sourceNC)
			Expect(stored.DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(stored.StatusConditions().Get(v1.ConditionTypeDrained).IsUnknown()).To(BeTrue())

			ExpectEvictionsCompleted(move)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			stored = ExpectExists(ctx, env.Client, sourceNC)
			Expect(stored.DeletionTimestamp.IsZero()).To(BeFalse())
			Expect(stored.StatusConditions().IsTrue(v1.ConditionTypeDrained)).To(BeTrue())
			ExpectExists(ctx, env.Client, keep)
		})
		It("evicts a pod that bound to the source after it was closed and before it was empty", func() {
			// kube-scheduler bound the pod before it saw the taint. The destinations check before step 2 judges it
			// with the others.
			late := bindPodTo(source, nil)
			ExpectPodsStateUpdated(late)
			ExpectQueueReconciled(sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			ExpectNotFound(ctx, env.Client, late)
			Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeFalse())
		})
		It("evicts a pod that bound to the source after the drain started", func() {
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(move.DrainStarted()).To(BeTrue())
			late := bindPodTo(source, nil)
			ExpectPodsStateUpdated(late)
			ExpectEvictionsCompleted(move)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			// The empty check before step 3 found the late pod, so the move went on draining.
			Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(evictionQueue.Has(late)).To(BeTrue())
			ExpectQueueReconciled(sourceNC)
			ExpectNotFound(ctx, env.Client, late)
			Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeFalse())
		})
		It("stops before step 2 when a pod on the source can no longer go anywhere, and reopens the source", Label("P3.10"), func() {
			bindPodTo(source, map[string]string{deviceLabel: "nowhere"})
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			Expect(move.DrainStarted()).To(BeFalse())
			expectReopened(sourceNC, source)
			Expect(ExpectExists(ctx, env.Client, moved).Spec.NodeName).To(Equal(source.Name))
		})
		It("stops partway through draining when a pod with do-not-disrupt appears, and reopens the source", Label("P3.8"), func() {
			// A PDB that allows no eviction now holds the first pod on the source while the drain runs.
			pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"app": "moved"}, MaxUnavailable: fromInt(1)})
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(move.DrainStarted()).To(BeTrue())
			ExpectApplied(ctx, env.Client, pdb)
			pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, DisruptionsAllowed: 0, CurrentHealthy: 0, DesiredHealthy: 1, ExpectedPods: 1}
			Expect(env.Client.Status().Update(ctx, pdb)).To(Succeed())
			ExpectObjectReconciled(ctx, env.Client, evictionQueue, moved)
			Expect(ExpectExists(ctx, env.Client, moved).DeletionTimestamp.IsZero()).To(BeTrue())

			blocked := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})
			ExpectApplied(ctx, env.Client, blocked)
			ExpectManualBinding(ctx, env.Client, blocked, source)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)

			Expect(queue.GetMoves()).To(BeEmpty())
			expectReopened(sourceNC, source)
			// The pods still on the node keep running.
			Expect(ExpectExists(ctx, env.Client, moved).Spec.NodeName).To(Equal(source.Name))
		})
		It("gives up a drain a PDB blocks after the drain timeout, reopens the source, and keeps it out of disruption", Label("P0.8", "P0.27", "P2.19", "P3.9", "P5.6", "P6.8"), func() {
			pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"app": "moved"}, MaxUnavailable: fromInt(1)})
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(move.DrainStarted()).To(BeTrue())
			ExpectApplied(ctx, env.Client, pdb)
			pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, DisruptionsAllowed: 0, CurrentHealthy: 0, DesiredHealthy: 1, ExpectedPods: 1}
			Expect(env.Client.Status().Update(ctx, pdb)).To(Succeed())
			ExpectEvictionsCompleted(move)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(HaveLen(1))

			disruption.DrainsAbandonedTotal.Reset()
			env.Clock.Step(options.FromContext(ctx).DisruptionDrainTimeout + time.Second)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			expectReopened(sourceNC, source)
			ExpectMetricCounterValue(disruption.DrainsAbandonedTotal, 1, map[string]string{"reason": "underutilized", "nodepool": nodePool.Name})
			Expect(queue.HeldBack(sourceNC.Status.ProviderID)).To(BeTrue())

			// The source isn't a candidate again until the hold ends.
			candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, nil, disruption.GracefulDisruptionClass, queue)
			Expect(err).ToNot(HaveOccurred())
			Expect(lo.Map(candidates, func(c *disruption.Candidate, _ int) string { return c.Name() })).ToNot(ContainElement(source.Name))
			env.Clock.Step(options.FromContext(ctx).DisruptionDrainTimeout + time.Second)
			Expect(queue.HeldBack(sourceNC.Status.ProviderID)).To(BeFalse())
		})
		It("finishes reopening a source whose drain it gave up when the cleanup failed, and doesn't drain it again", Label("P7.12"), func() {
			pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"app": "moved"}, MaxUnavailable: fromInt(1)})
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(move.DrainStarted()).To(BeTrue())
			ExpectApplied(ctx, env.Client, pdb)
			pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, DisruptionsAllowed: 0, CurrentHealthy: 0, DesiredHealthy: 1, ExpectedPods: 1}
			Expect(env.Client.Status().Update(ctx, pdb)).To(Succeed())
			ExpectEvictionsCompleted(move)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(HaveLen(1))

			// The drain is given up during an API brownout: the queue can't reopen the source.
			brownout := &atomic.Bool{}
			brownout.Store(true)
			queue.SetKubeClient(&writeErrorClient{Client: env.Client, fail: brownout})
			DeferCleanup(func() { queue.SetKubeClient(env.Client) })
			env.Clock.Step(options.FromContext(ctx).DisruptionDrainTimeout + time.Second)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)

			// The API recovers and the PDB allows the eviction again. The next pass and the queue finish the stop.
			brownout.Store(false)
			pdb.Status.DisruptionsAllowed, pdb.Status.CurrentHealthy = 1, 1
			Expect(env.Client.Status().Update(ctx, pdb)).To(Succeed())
			ExpectSingletonReconciled(ctx, disruptionController)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			expectReopened(sourceNC, source)
			Expect(ExpectExists(ctx, env.Client, moved).Spec.NodeName).To(Equal(source.Name))
		})
		It("keeps counting a draining source against its NodePool's limits, so reopening it can't take the NodePool over them", Label("P7.1"), func() {
			nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("2")}
			ExpectApplied(ctx, env.Client, nodePool)
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(move.DrainStarted()).To(BeTrue())

			// A pod that fits on neither node goes pending while the source drains.
			other := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name}})
			ExpectProvisioned(ctx, env.Client, cluster, cloudProvider, prov, other)
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(2))
		})
		It("removes a source whose instance is gone without draining it", Label("P3.15", "P6.12"), func() {
			// The node is NotReady and the cloud provider no longer has its instance (the fake has no record of it).
			source = ExpectExists(ctx, env.Client, source)
			source.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
			Expect(env.Client.Status().Update(ctx, source)).To(Succeed())
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			Expect(evictionQueue.Has(moved)).To(BeFalse())
			Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeFalse())
		})
		It("leaves a source that another controller deleted mid-drain to that controller", Label("P2.10", "P2.32", "P5.8"), func() {
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(evictionQueue.Has(moved)).To(BeTrue())
			Expect(env.Client.Delete(ctx, ExpectExists(ctx, env.Client, sourceNC))).To(Succeed())
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			// The taint and the queued evictions stay: the termination controller drains the same pods.
			Expect(ExpectExists(ctx, env.Client, source).Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
			Expect(evictionQueue.Has(moved)).To(BeTrue())
			Expect(cluster.Node(sourceNC.Status.ProviderID).MarkedForDeletion()).To(BeTrue())
		})
	})

	Context("A consolidation replace", func() {
		// The kind run's false stop (multipoolbal seed 3): the source holds a large pod with no constraints and a smaller
		// pod that can't go to the destination. Planning put the large pod on the destination and
		// the constrained one on the replacement. Once the replacement is a node, and sorts before the destination by
		// name, a fresh greedy simulation places the large pod first, on the empty replacement, and leaves the
		// constrained one nowhere to go.
		var sourceNC, destNC *v1.NodeClaim
		var source, dest *corev1.Node
		var large, constrained *corev1.Pod
		var move *disruption.Move
		BeforeEach(func() {
			offering := func(price float64) cloudprovider.Offering {
				return cloudprovider.Offering{Available: true, Compatible: true, Price: price, Requirements: scheduling.NewLabelRequirements(map[string]string{
					v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: "test-zone-1"})}
			}
			big := fake.NewInstanceType("big", fake.WithOfferings(offering(4)), fake.WithResources(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourceMemory: resource.MustParse("64Gi"), corev1.ResourcePods: resource.MustParse("100")}))
			small := fake.NewInstanceType("small", fake.WithOfferings(offering(1)), fake.WithResources(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("10"), corev1.ResourceMemory: resource.MustParse("20Gi"), corev1.ResourcePods: resource.MustParse("100")}))
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{big, small}
			ExpectSingletonReconciled(ctx, pricingController)
			node := func(name string) (*v1.NodeClaim, *corev1.Node) {
				return test.NodeClaimAndNode(v1.NodeClaim{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
						v1.NodePoolLabelKey: nodePool.Name, corev1.LabelInstanceTypeStable: big.Name,
						v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: "test-zone-1"}},
					Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID(), NodeName: name, Allocatable: big.Capacity},
				})
			}
			sourceNC, source = node("")
			sourceNC.Finalizers = append(sourceNC.Finalizers, "test/keep")
			destNC, dest = node("")
			dest.Name, destNC.Status.NodeName = "zz-destination", "zz-destination"
			dest.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "true"}
			// Only the large pod may go to the destination: the constrained one doesn't tolerate its taint (in the
			// kind run, required anti-affinity kept it off).
			dest.Spec.Taints = []corev1.Taint{{Key: "example.com/dedicated", Effect: corev1.TaintEffectNoSchedule}}
			sourceNC.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
			// Past its consolidateAfter, so that consolidation places pods on it.
			destNC.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
			ExpectApplied(ctx, env.Client, sourceNC, source, destNC, dest)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
				[]*corev1.Node{source, dest}, []*v1.NodeClaim{sourceNC, destNC})
			cpu := func(q string) corev1.ResourceRequirements {
				return corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q)}}
			}
			tolerates := []corev1.Toleration{{Key: "example.com/dedicated", Operator: corev1.TolerationOpExists}}
			anchorPod := rsPod(test.PodOptions{ResourceRequirements: cpu("22"), Tolerations: tolerates})
			large = rsPod(test.PodOptions{ResourceRequirements: cpu("9500m"), Tolerations: tolerates})
			constrained = rsPod(test.PodOptions{ResourceRequirements: cpu("8")})
			ExpectManualBinding(ctx, env.Client, anchorPod, dest)
			ExpectManualBinding(ctx, env.Client, large, source)
			ExpectManualBinding(ctx, env.Client, constrained, source)
			ExpectPodsStateUpdated(anchorPod, large, constrained)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(source))
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(dest))

			ExpectSingletonReconciled(ctx, disruptionController)
			moves := queue.GetMoves()
			Expect(moves).To(HaveLen(1))
			move = moves[0]
			Expect(move.Launches()).To(HaveLen(1))
			Expect(newNodeBinds(move)).To(ConsistOf(constrained.Name))
			ExpectMakeNewNodeClaimsReady(ctx, env.Client, env.Clock, cluster, cloudProvider, move)
			// Cluster state sees the replacement initialized, as the queue does.
			for _, n := range ExpectNodes(ctx, env.Client) {
				ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
			}
			for _, nc := range ExpectNodeClaims(ctx, env.Client) {
				ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))
			}
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(3))
		})
		It("passes the destinations check before step 2 by replaying the record onto the replacement, and drains the source", func() {
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(move.DrainStarted()).To(BeTrue())
			Expect(evictionQueue.Has(large)).To(BeTrue())
			Expect(evictionQueue.Has(constrained)).To(BeTrue())
			ExpectQueueReconciled(sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			Expect(ExpectExists(ctx, env.Client, sourceNC).DeletionTimestamp.IsZero()).To(BeFalse())
		})
		It("stops the move without the record: the fresh simulation places the large pod on the replacement first", func() {
			move.ForgetPlacementRecord()
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, sourceNC)
			Expect(queue.GetMoves()).To(BeEmpty())
			Expect(move.DrainStarted()).To(BeFalse())
			expectReopened(sourceNC, source)
			// The replacement stays; emptiness removes it once consolidateAfter passes.
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(3))
		})
	})
	Context("A drift move", func() {
		var nc *v1.NodeClaim
		var node *corev1.Node
		var pod *corev1.Pod
		var move *disruption.Move
		start := func(tgp *time.Duration) {
			dnp := backoffNodePool()
			nc, node, _ = driftedNodeClaimAndNode(dnp.Name, -time.Hour, nil)
			nc.Finalizers = append(nc.Finalizers, "test/keep")
			if tgp != nil {
				nc.Spec.TerminationGracePeriod = &metav1.Duration{Duration: *tgp}
			}
			ExpectApplied(ctx, env.Client, dnp, nc, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
			pod = bindPodTo(node, nil)
			ExpectPodsStateUpdated(pod)
			ExpectSingletonReconciled(ctx, disruptionController)
			moves := queue.GetMoves()
			Expect(moves).To(HaveLen(1))
			move = moves[0]
			Expect(move.Reason()).To(Equal(v1.DisruptionReasonDrifted))
			ExpectMakeNewNodeClaimsReady(ctx, env.Client, env.Clock, cluster, cloudProvider, move)
		}
		It("stamps the drain deadline from the NodeClaim's terminationGracePeriod when the drain starts", Label("P0.6", "P3.9", "P3.13", "P3.33", "P5.6", "P7.16"), func() {
			start(lo.ToPtr(time.Hour))
			ExpectObjectReconciled(ctx, env.Client, queue, nc)
			Expect(ExpectExists(ctx, env.Client, nc).Annotations).ToNot(HaveKey(v1.NodeClaimTerminationTimestampAnnotationKey))
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, nc)
			Expect(move.DrainStarted()).To(BeTrue())
			stored := ExpectExists(ctx, env.Client, nc)
			Expect(stored.Annotations).To(HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, env.Clock.Now().Add(time.Hour).Format(time.RFC3339)))
			Expect(stored.DeletionTimestamp.IsZero()).To(BeTrue())
			ExpectQueueReconciled(nc)
			Expect(ExpectExists(ctx, env.Client, nc).DeletionTimestamp.IsZero()).To(BeFalse())
		})
		It("checks that the pods can be evicted before draining when the drain has no deadline", Label("P3.8"), func() {
			start(nil)
			pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"app": "drifted"}, MaxUnavailable: fromInt(0),
				Status: &policyv1.PodDisruptionBudgetStatus{ObservedGeneration: 1, DisruptionsAllowed: 0, CurrentHealthy: 1, DesiredHealthy: 1, ExpectedPods: 1}})
			pod.Labels = map[string]string{"app": "drifted"}
			ExpectApplied(ctx, env.Client, pod, pdb)
			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, nc)
			Expect(queue.GetMoves()).To(BeEmpty())
			Expect(move.DrainStarted()).To(BeFalse())
			expectReopened(nc, node)
		})
	})
	Context("A multi-node consolidation delete", func() {
		It("deletes each source as soon as it is empty", Label("P3.15"), func() {
			nodeClaims, nodes := consolidatableNodes(nodePool, 3)
			// The third node takes the others' pods, and isn't a candidate itself.
			nodes[2].Annotations = lo.Assign(nodes[2].Annotations, map[string]string{v1.DoNotDisruptAnnotationKey: "true"})
			for i := range nodes {
				ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
			}
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
			for _, n := range nodes {
				ExpectPodsStateUpdated(bindPodTo(n, nil))
			}
			moves := generateMoves(disruption.NewMultiNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue), disruption.WithDelay(0)))
			Expect(moves).ToNot(BeEmpty())
			move := moves[0]
			Expect(move.Sources()).To(HaveLen(2))
			Expect(move.Launches()).To(BeEmpty())
			Expect(executeMoves(move).Started).To(HaveLen(1))
			first, second := move.Sources()[0], move.Sources()[1]

			env.Clock.Step(termination.MinDrainTime)
			ExpectObjectReconciled(ctx, env.Client, queue, first.NodeClaim)
			Expect(move.DrainStarted()).To(BeTrue())
			// Only the first source's pod leaves.
			for _, p := range ExpectNodePods(first.Node.Name) {
				ExpectObjectReconciled(ctx, env.Client, evictionQueue, p)
				ExpectDeleted(ctx, env.Client, p)
				ExpectPodsStateUpdated(p)
			}
			ExpectObjectReconciled(ctx, env.Client, queue, first.NodeClaim)
			Expect(ExpectExists(ctx, env.Client, first.NodeClaim).DeletionTimestamp.IsZero()).To(BeFalse())
			Expect(ExpectExists(ctx, env.Client, second.NodeClaim).DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(queue.GetMoves()).To(HaveLen(1))

			// The move is reconciled under its first source, which it deleted.
			ExpectQueueReconciled(first.NodeClaim)
			Expect(queue.GetMoves()).To(BeEmpty())
			Expect(ExpectExists(ctx, env.Client, second.NodeClaim).DeletionTimestamp.IsZero()).To(BeFalse())
		})
	})
})
