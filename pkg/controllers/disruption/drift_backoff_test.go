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
	"time"

	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// backoffNodePool builds a dynamic NodePool that disrupts freely (100% budget) so that back-off,
// not budgets, is what gates selection in these tests.
func backoffNodePool() *v1.NodePool {
	return test.NodePool(v1.NodePool{
		Spec: v1.NodePoolSpec{
			Disruption: v1.Disruption{
				ConsolidateAfter: v1.MustParseNillableDuration("1h"),
				Budgets:          []v1.Budget{{Nodes: "100%"}},
			},
		},
	})
}

// driftedNodeClaimAndNode builds a drifted NodeClaim/Node in the given NodePool. driftAge is added
// to the current time to control the Drifted condition's LastTransitionTime (more negative == older
// == selected first). When rs is non-nil, a bound pod is returned so the node is non-empty and drift
// launches a replacement for it.
func driftedNodeClaimAndNode(nodePoolName string, driftAge time.Duration, rs *appsv1.ReplicaSet) (*v1.NodeClaim, *corev1.Node, *corev1.Pod) {
	nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePoolName,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			},
		},
		Status: v1.NodeClaimStatus{
			ProviderID: test.RandomProviderID(),
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:  resource.MustParse("32"),
				corev1.ResourcePods: resource.MustParse("100"),
			},
		},
	})
	nodeClaim.Status.Conditions = append(nodeClaim.Status.Conditions, status.Condition{
		Type:               v1.ConditionTypeDrifted,
		Status:             metav1.ConditionTrue,
		Reason:             v1.ConditionTypeDrifted,
		Message:            v1.ConditionTypeDrifted,
		LastTransitionTime: metav1.Time{Time: env.Clock.Now().Add(driftAge)},
	})
	var pod *corev1.Pod
	if rs != nil {
		pod = test.Pod(test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{"app": "test"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "apps/v1",
					Kind:               "ReplicaSet",
					Name:               rs.Name,
					UID:                rs.UID,
					Controller:         new(true),
					BlockOwnerDeletion: new(true),
				}},
			},
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("30")},
			},
		})
	}
	return nodeClaim, node, pod
}

var _ = Describe("Drift back-off", func() {
	BeforeEach(func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodePoolDriftBackoff: new(true)}}))
	})
	Context("Selection", func() {
		It("skips a backed-off NodePool's candidates and services a healthy NodePool instead", Label("P0.7", "P2.25"), func() {
			backedOff := backoffNodePool()
			healthy := backoffNodePool()
			// The backed-off pool's candidate is the oldest, so absent back-off it would be selected first.
			bNC, bNode, _ := driftedNodeClaimAndNode(backedOff.Name, -time.Hour, nil)
			hNC, hNode, _ := driftedNodeClaimAndNode(healthy.Name, -time.Minute, nil)

			ExpectApplied(ctx, env.Client, backedOff, healthy, bNC, bNode, hNC, hNode)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{bNode, hNode}, []*v1.NodeClaim{bNC, hNC})

			// Back off the older pool.
			nodePoolBackoff.Fail(backedOff, env.Clock.Now())
			Expect(nodePoolBackoff.IsBackedOff(backedOff)).To(BeTrue())

			ExpectSingletonReconciled(ctx, disruptionController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Sources()).To(HaveLen(1))
			Expect(cmds[0].Sources()[0].NodePool.Name).To(Equal(healthy.Name))
			// A back-off skip event should have been surfaced for the backed-off pool.
			Expect(recorder.Calls(events.DisruptionBackoff)).To(BeNumerically(">=", 1))
		})
		It("does not skip a backed-off NodePool when NodePoolDriftBackoff is disabled", func() {
			backedOff := backoffNodePool()
			healthy := backoffNodePool()
			bNC, bNode, _ := driftedNodeClaimAndNode(backedOff.Name, -time.Hour, nil)
			hNC, hNode, _ := driftedNodeClaimAndNode(healthy.Name, -time.Minute, nil)

			ExpectApplied(ctx, env.Client, backedOff, healthy, bNC, bNode, hNC, hNode)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{bNode, hNode}, []*v1.NodeClaim{bNC, hNC})

			nodePoolBackoff.Fail(backedOff, env.Clock.Now())
			Expect(nodePoolBackoff.IsBackedOff(backedOff)).To(BeTrue())

			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodePoolDriftBackoff: new(false)}}))
			ExpectSingletonReconciled(ctx, disruptionController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Sources()[0].NodePool.Name).To(Equal(backedOff.Name))
		})
		It("registers a zero-valued back-off counter for a healthy NodePool with drift candidates", func() {
			nodePool := backoffNodePool()
			nc, node, _ := driftedNodeClaimAndNode(nodePool.Name, -time.Hour, nil)
			ExpectApplied(ctx, env.Client, nodePool, nc, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})

			// Evaluating drift seeds a 0 series so operators see healthy pools, not a missing metric.
			ExpectSingletonReconciled(ctx, disruptionController)
			ExpectMetricCounterValue(disruption.DriftBackoffsTotal, 0, map[string]string{metrics.NodePoolLabel: nodePool.Name})
		})
		It("becomes eligible again once the back-off window elapses", Label("P5.10", "P6.8"), func() {
			nodePool := backoffNodePool()
			nc, node, _ := driftedNodeClaimAndNode(nodePool.Name, -time.Hour, nil)
			ExpectApplied(ctx, env.Client, nodePool, nc, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})

			nodePoolBackoff.Fail(nodePool, env.Clock.Now())
			Expect(nodePoolBackoff.IsBackedOff(nodePool)).To(BeTrue())

			// While backed off, drift produces no command for the pool.
			ExpectSingletonReconciled(ctx, disruptionController)
			Expect(steps().Moves()).To(HaveLen(0))

			// The default back-off window is <= 1m; step past it and the pool is serviceable again.
			env.Clock.Step(2 * time.Minute)
			Expect(nodePoolBackoff.IsBackedOff(nodePool)).To(BeFalse())

			ExpectSingletonReconciled(ctx, disruptionController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Sources()[0].NodePool.Name).To(Equal(nodePool.Name))
		})
		It("resets back-off and level when a NodePool becomes un-drifted", Label("P5.10"), func() {
			nodePool := backoffNodePool()
			nc, node, _ := driftedNodeClaimAndNode(nodePool.Name, -time.Hour, nil)
			ExpectApplied(ctx, env.Client, nodePool, nc, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})

			// Escalate to level 2 across two windows.
			Expect(nodePoolBackoff.Fail(nodePool, env.Clock.Now())).To(BeTrue())
			env.Clock.Step(2 * time.Minute)
			Expect(nodePoolBackoff.Fail(nodePool, env.Clock.Now())).To(BeTrue())
			level, _, backedOff := nodePoolBackoff.GetBackoff(nodePool)
			Expect(level).To(Equal(2))
			Expect(backedOff).To(BeTrue())

			// Clear the Drifted condition on the NodeClaim and update cluster state.
			_ = nc.StatusConditions().Clear(v1.ConditionTypeDrifted)
			ExpectApplied(ctx, env.Client, nc)
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))

			ExpectSingletonReconciled(ctx, disruptionController)
			level, _, backedOff = nodePoolBackoff.GetBackoff(nodePool)
			Expect(level).To(Equal(0))
			Expect(backedOff).To(BeFalse())
		})
	})
	Context("Starvation regression", func() {
		It("lets a younger NodePool progress after the oldest pool's replacement fails unrecoverably", Label("P5.10", "P6.8"), func() {
			rs := test.ReplicaSet()
			ExpectApplied(ctx, env.Client, rs)

			stuck := backoffNodePool()
			healthy := backoffNodePool()
			// Both non-empty so selection is ordered purely by drift age; stuck is oldest.
			stuckNC, stuckNode, stuckPod := driftedNodeClaimAndNode(stuck.Name, -time.Hour, rs)
			healthyNC, healthyNode, healthyPod := driftedNodeClaimAndNode(healthy.Name, -time.Minute, rs)

			ExpectApplied(ctx, env.Client, stuck, healthy, stuckNC, stuckNode, healthyNC, healthyNode, stuckPod, healthyPod)
			ExpectManualBinding(ctx, env.Client, stuckPod, stuckNode)
			ExpectManualBinding(ctx, env.Client, healthyPod, healthyNode)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{stuckNode, healthyNode}, []*v1.NodeClaim{stuckNC, healthyNC})

			// Pass 1: the oldest (stuck) pool is selected and a replacement is launched.
			ExpectSingletonReconciled(ctx, disruptionController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Sources()[0].NodePool.Name).To(Equal(stuck.Name))
			Expect(cmds[0].Launches()).To(HaveLen(1))

			// Simulate an ICE: the replacement NodeClaim is deleted before it initializes. The queue
			// observes this as an unrecoverable failure, which arms back-off for the stuck pool and
			// returns its candidate to the pool unchanged.
			replacementName := cmds[0].Launches()[0].Name
			replacementNC := &v1.NodeClaim{}
			Expect(env.Client.Get(ctx, types.NamespacedName{Name: replacementName}, replacementNC)).To(Succeed())
			ExpectDeleted(ctx, env.Client, replacementNC)
			cluster.DeleteNodeClaim(replacementName)

			ExpectStepsReconciled(cmds[0].Sources()[0].NodeClaim)
			Expect(nodePoolBackoff.IsBackedOff(stuck)).To(BeTrue())
			ExpectExists(ctx, env.Client, stuckNC)

			// Pass 2: the stuck pool is skipped, so the younger healthy pool finally makes progress.
			ExpectSingletonReconciled(ctx, disruptionController)
			cmds = steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Sources()[0].NodePool.Name).To(Equal(healthy.Name))
		})
	})

	// Back-off is for drift replacements that fail to launch. A move stopped for another reason doesn't arm it.
	Context("Stops that are not launch failures", Label("P7.8"), func() {
		It("doesn't back off when a pod with do-not-disrupt stops the drain", func() {
			rs := test.ReplicaSet()
			ExpectApplied(ctx, env.Client, rs)
			np := backoffNodePool()
			nc, node, pod := driftedNodeClaimAndNode(np.Name, -time.Hour, rs)
			ExpectApplied(ctx, env.Client, np, nc, node, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
			ExpectSingletonReconciled(ctx, disruptionController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])
			env.Clock.Step(termination.MinDrainTime)
			ExpectStepReconciled(nc)
			Expect(drainStarted(nc)).To(BeTrue())

			blocked := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})
			ExpectApplied(ctx, env.Client, blocked)
			ExpectManualBinding(ctx, env.Client, blocked, node)
			ExpectStepReconciled(nc)
			Expect(steps().Moves()).To(BeEmpty())
			Expect(nodePoolBackoff.IsBackedOff(np)).To(BeFalse())
		})
		It("doesn't back off when an empty drifted node gets a pod before it is removed", func() {
			np := backoffNodePool()
			nc, node, _ := driftedNodeClaimAndNode(np.Name, -time.Hour, nil)
			ExpectApplied(ctx, env.Client, np, nc, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
			ExpectSingletonReconciled(ctx, disruptionController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Launches()).To(BeEmpty())

			// kube-scheduler bound a pod before it saw the taint.
			late := bindPodTo(node, nil)
			ExpectPodsStateUpdated(late)
			env.Clock.Step(termination.MinDrainTime)
			ExpectStepReconciled(nc)
			Expect(steps().Moves()).To(BeEmpty())
			Expect(ExpectExists(ctx, env.Client, nc).DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(nodePoolBackoff.IsBackedOff(np)).To(BeFalse())
		})
	})
	// T20: upstream arms the back-off only when a drift command fails, and a command whose NodeClaim another controller
	// already deletes succeeds. A completed drift move arms nothing, whatever happened to its sources, and resets the
	// back-off if it launched.
	Context("Completions that removed nothing", Label("P5.7"), func() {
		var np *v1.NodePool
		// armedOnce arms np's back-off at level 1 and steps past its window, so np's drift can start again.
		armedOnce := func() {
			GinkgoHelper()
			Expect(nodePoolBackoff.Fail(np, env.Clock.Now())).To(BeTrue())
			env.Clock.Step(2 * time.Minute)
			level, _, backedOff := nodePoolBackoff.GetBackoff(np)
			Expect(level).To(Equal(1))
			Expect(backedOff).To(BeFalse())
		}
		BeforeEach(func() { np = backoffNodePool() })

		It("resets the back-off when another controller takes over the source of a drift move that launched", func() {
			rs := test.ReplicaSet()
			ExpectApplied(ctx, env.Client, rs)
			nc, node, pod := driftedNodeClaimAndNode(np.Name, -time.Hour, rs)
			// A finalizer keeps the deleted NodeClaim readable, as the termination finalizer does.
			nc.Finalizers = append(nc.Finalizers, "test/keep")
			ExpectApplied(ctx, env.Client, np, nc, node, pod)
			DeferCleanup(func() { ExpectFinalizersRemoved(ctx, env.Client, nc) })
			ExpectManualBinding(ctx, env.Client, pod, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
			armedOnce()

			ExpectSingletonReconciled(ctx, disruptionController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Launches()).To(HaveLen(1))
			ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])
			env.Clock.Step(termination.MinDrainTime)
			ExpectStepReconciled(nc)
			Expect(drainStarted(nc)).To(BeTrue())

			// Another controller (expiration, say) deletes the NodeClaim mid-drain; the move leaves it to that controller.
			Expect(env.Client.Delete(ctx, ExpectExists(ctx, env.Client, nc))).To(Succeed())
			ExpectStepReconciled(nc)
			Expect(steps().Moves()).To(BeEmpty())
			level, _, backedOff := nodePoolBackoff.GetBackoff(np)
			Expect(level).To(Equal(0))
			Expect(backedOff).To(BeFalse())
		})
		It("doesn't back off when a delete-only drift move gives back a source a pod landed on after its drain started", func() {
			nc, node, _ := driftedNodeClaimAndNode(np.Name, -time.Hour, nil)
			ExpectApplied(ctx, env.Client, np, nc, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
			armedOnce()
			// The node's only pod is terminating, with a long grace period, so the move evicts nothing and waits for it
			// to leave.
			leaving := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Finalizers: []string{"test/keep"}},
				TerminationGracePeriodSeconds: lo.ToPtr[int64](10_000_000)})
			ExpectApplied(ctx, env.Client, leaving)
			DeferCleanup(func() { ExpectFinalizersRemoved(ctx, env.Client, leaving) })
			ExpectManualBinding(ctx, env.Client, leaving, node)
			Expect(env.Client.Delete(ctx, leaving)).To(Succeed())
			ExpectPodsStateUpdated(leaving)

			ExpectSingletonReconciled(ctx, disruptionController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Launches()).To(BeEmpty())
			// Step 2 starts and waits for the terminating pod.
			env.Clock.Step(termination.MinDrainTime)
			ExpectStepReconciled(nc)
			Expect(steps().Moves()).To(HaveLen(1))

			// kube-scheduler binds a pod before it sees the taint; the move gives the source back and completes.
			late := bindPodTo(node, nil)
			ExpectPodsStateUpdated(late)
			ExpectStepReconciled(nc)
			Expect(steps().Moves()).To(BeEmpty())
			Expect(ExpectExists(ctx, env.Client, nc).DeletionTimestamp.IsZero()).To(BeTrue())
			// Delete-only: nothing reset, nothing armed.
			level, _, backedOff := nodePoolBackoff.GetBackoff(np)
			Expect(level).To(Equal(1))
			Expect(backedOff).To(BeFalse())
		})
	})
	// U-G1: upstream's deferred timeout also turned a move that had just succeeded into a failure. The timeout bounds
	// only the wait for the replacements.
	Context("Replacement timeout", func() {
		It("doesn't fail a move whose replacement initialized just before the timeout", func() {
			rs := test.ReplicaSet()
			ExpectApplied(ctx, env.Client, rs)
			np := backoffNodePool()
			nc, node, pod := driftedNodeClaimAndNode(np.Name, -time.Hour, rs)
			// A finalizer keeps the deleted NodeClaim readable, as the termination finalizer does.
			nc.Finalizers = append(nc.Finalizers, "test/keep")
			ExpectApplied(ctx, env.Client, np, nc, node, pod)
			DeferCleanup(func() { ExpectFinalizersRemoved(ctx, env.Client, nc) })
			ExpectManualBinding(ctx, env.Client, pod, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})
			ExpectSingletonReconciled(ctx, disruptionController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Launches()).To(HaveLen(1))

			// The replacement initializes half a second before the timeout; the queue sees it just after.
			env.Clock.Step(steps().MaxRetryDuration() - 500*time.Millisecond)
			ExpectMakeMoveLaunchesReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmds[0])
			env.Clock.Step(time.Second)
			ExpectStepReconciled(nc)
			Expect(drainStarted(nc)).To(BeTrue())
			Expect(steps().Moves()).To(HaveLen(1))

			ExpectStepsReconciled(nc)
			Expect(steps().Moves()).To(BeEmpty())
			Expect(ExpectExists(ctx, env.Client, nc).DeletionTimestamp.IsZero()).To(BeFalse())
			Expect(nodePoolBackoff.IsBackedOff(np)).To(BeFalse())
		})
	})
})

// drainStarted reports whether step 2 has started draining the NodeClaim: it marks it Drained=Unknown, as the
// termination controller does when it starts a drain.
func drainStarted(nc *v1.NodeClaim) bool {
	GinkgoHelper()
	stored := ExpectExists(ctx, env.Client, nc)
	return stored.StatusConditions().Get(v1.ConditionTypeDrained) != nil
}

// bindPodTo binds a ReplicaSet-owned pod that selects nodeSelector to node, and updates cluster state.
func bindPodTo(node *corev1.Node, nodeSelector map[string]string) *corev1.Pod {
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
	pod := test.Pod(test.PodOptions{
		ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
		}}},
		NodeSelector:         nodeSelector,
		ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
	})
	ExpectApplied(ctx, env.Client, pod)
	ExpectManualBinding(ctx, env.Client, pod, node)
	ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
	return pod
}
