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

package planner_test

// The three reproductions from "Simple Abstractions for Provisioning and Consolidation", run against the planner. The
// same scenarios against today's controllers are in pkg/controllers/disruption/*_repro_test.go.

import (
	"context"
	"fmt"
	"regexp"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	karpevents "sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

const zone = "test-zone-1"

func instanceType(name, cpu, mem string, price float64) *cloudprovider.InstanceType {
	return fake.NewInstanceType(name,
		fake.WithResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(cpu),
			corev1.ResourceMemory: resource.MustParse(mem),
			corev1.ResourcePods:   resource.MustParse("110"),
		}),
		fake.WithOfferings(cloudprovider.Offering{
			Available: true, Compatible: true, Price: price,
			Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone: zone,
			}),
		}),
	)
}

func nodeLabels(pool *v1.NodePool, it *cloudprovider.InstanceType) map[string]string {
	return map[string]string{
		v1.NodePoolLabelKey:            pool.Name,
		corev1.LabelInstanceTypeStable: it.Name,
		v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
		corev1.LabelTopologyZone:       zone,
	}
}

func ownedBy(rs metav1.Object) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.GetName(), UID: rs.GetUID(),
		Controller: lo.ToPtr(true), BlockOwnerDeletion: lo.ToPtr(true)}}
}

func requests(cpu, mem string) corev1.ResourceRequirements {
	return corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}
}

var _ = Describe("Churn", func() {
	// Node A (general 4 vCPU / 16 GiB) is underutilized: its two pods use 0.5 vCPU and 8 GiB. Pod P (12 GiB) is pending
	// and doesn't fit in A's free capacity. Today provisioning launches N for P, and once N is ready multi-node
	// consolidation replaces A and N with one memory-optimized node C, evicting A's pods and P.
	var general4x16, memory4x32, general8x32 *cloudprovider.InstanceType
	var nodePool *v1.NodePool
	var ncA *v1.NodeClaim
	var nodeA *corev1.Node
	var aPods []*corev1.Pod
	var podP *corev1.Pod

	BeforeEach(func() {
		// us-east-1 on-demand list prices for m5.xlarge, r5.xlarge and m5.2xlarge.
		general4x16 = instanceType("general-4x16", "4", "16Gi", 0.192)
		memory4x32 = instanceType("memory-4x32", "4", "32Gi", 0.252)
		general8x32 = instanceType("general-8x32", "8", "32Gi", 0.384)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{general4x16, memory4x32, general8x32}
		ExpectSingletonReconciled(ctx, pricingController)
		nodePool = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: "default"},
			Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
				ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
				Budgets:             []v1.Budget{{Nodes: "100%"}},
				ConsolidateAfter:    v1.MustParseNillableDuration("30s"),
			}},
		})
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		aPods = test.Pods(2, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownedBy(rs)}, ResourceRequirements: requests("250m", "4Gi")})
		podP = test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Name: "pod-p", OwnerReferences: ownedBy(rs)}, ResourceRequirements: requests("500m", "12Gi")})
		ncA, nodeA = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: nodeLabels(nodePool, general4x16)},
			Status:     v1.NodeClaimStatus{Allocatable: general4x16.Allocatable(), Capacity: general4x16.Capacity},
		})
		ncA.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		ExpectApplied(ctx, env.Client, nodePool, ncA, nodeA, aPods[0], aPods[1])
		ExpectManualBinding(ctx, env.Client, aPods[0], nodeA)
		ExpectManualBinding(ctx, env.Client, aPods[1], nodeA)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
			[]*corev1.Node{nodeA}, []*v1.NodeClaim{ncA})
		ExpectApplied(ctx, env.Client, podP)
	})

	It("launches N for P at once, then cancels N and deletes A with a joint move, so only one node launches", func() {
		// Provisioning first: the batch's provisioning move launches N for P, exactly as today.
		planProvisioning()
		Expect(queue.GetMoves()).To(BeEmpty())
		ncs := ExpectNodeClaims(ctx, env.Client)
		Expect(ncs).To(HaveLen(2))
		ncN, _ := lo.Find(ncs, func(nc *v1.NodeClaim) bool { return nc.Name != ncA.Name })
		// N launches but hasn't initialized, and P hasn't bound to it: N is in flight.
		ncN, _ = ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, ncN)

		// The consolidation pass's joint generator cancels N and deletes A, and launches C for P and A's pods.
		runDisruption()
		cmds := queue.GetMoves()
		Expect(cmds).To(HaveLen(1))
		cmd := cmds[0]
		Expect(cmd.ConsolidationType()).To(Equal(disruption.JointConsolidationType))
		Expect(cmd.Kind()).To(Equal(disruption.JointMove))
		Expect(cmd.Reason()).To(Equal(v1.DisruptionReasonUnderutilized))
		Expect(lo.Map(cmd.Sources(), func(c *disruption.Candidate, _ int) string { return c.NodeClaim.Name })).To(ConsistOf(ncN.Name, ncA.Name))
		Expect(cmd.Launches()).To(HaveLen(1))
		Expect(names(cmd.Launches()[0].InstanceTypeOptions)).To(Equal([]string{memory4x32.Name}),
			"general-8x32 costs as much as A and N together, so the savings cap drops it")
		Expect(podNames(cmd.Launches()[0].Pods)).To(ConsistOf(podP.Name, aPods[0].Name, aPods[1].Name))
		// The joint move's savings are its sources' price, N's included, minus C's. N runs nothing, so it adds no
		// disruption cost to the move, and neither cost nor disruption cost to the pool's totals: A is the whole pool.
		// The Balanced score is then (savings / A's price) / (A's disruption / A's disruption).
		Expect(cmd.Savings()).To(BeNumerically("~", priceOf(general4x16)+priceOf(general4x16)-priceOf(memory4x32), 1e-9))
		Expect(cmd.DisruptionCost()).To(Equal(lo.SumBy(cmd.Sources(), func(c *disruption.Candidate) float64 {
			return lo.Ternary(c.InFlight(), 0, c.RescheduleDisruptionCost)
		})))
		// The move started, so its balanced check passed; its score is this.
		score := cmd.Savings() / priceOf(general4x16)
		Expect(score).To(BeNumerically(">=", 0.5), "the joint move passes the Balanced check in every NodePool")
		AddReportEntry("churn score", fmt.Sprintf("savings %.3f/h, pool cost %.3f/h, score %.4f, threshold 0.5", cmd.Savings(), priceOf(general4x16), score))
		// N ran nothing, so it was deleted as soon as C was created; A waits for C.
		ExpectNodeClaimsCascadeDeletion(ctx, env.Client, ncN)
		ExpectNotFound(ctx, env.Client, ncN)
		Expect(ExpectStateNodeExists(cluster, nodeA).MarkedForDeletion()).To(BeTrue())

		// Once C launches, the next provisioning pass places P (and A's pods, which are now on a deleting node) on C,
		// which is in flight, and launches nothing.
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(ncN))
		ncsC, nsC := expectReplacementsLaunched(cmd)
		results, err := prov.Simulate(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(results.NewNodeClaims).To(BeEmpty())
		Expect(podNames(lo.FlatMap(results.ExistingNodes, func(en *pscheduling.ExistingNode, _ int) []*corev1.Pod { return en.Pods }))).To(ContainElement(podP.Name))

		// Step 3: C initializes and the queue deletes A. P was pending throughout, so only A's two pods are evicted.
		expectInitialized(ncsC, nsC)
		ExpectObjectReconciled(ctx, env.Client, queue, ncA)
		ExpectNodeClaimsCascadeDeletion(ctx, env.Client, ncA)
		ExpectNotFound(ctx, env.Client, ncA)
		Expect(ExpectPodExists(ctx, env.Client, podP.Name, podP.Namespace).Spec.NodeName).To(BeEmpty(), "P was never bound, so never evicted")
		// Only one node runs in the end: C. N was cancelled before it initialized.
		Expect(lo.Map(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim, _ int) string { return nc.Name })).To(ConsistOf(cmd.Launches()[0].Name))

		AddReportEntry("churn", fmt.Sprintf("provisioning launches N; joint move cancels N, deletes A, launches %s; %d evictions; today: 2 launches, 3 evictions",
			memory4x32.Name, len(aPods)))
	})

	It("cancels an in-flight N that has launched but has no Node yet, and runs the joint move to the end", func() {
		planProvisioning()
		ncN, _ := lo.Find(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim) bool { return nc.Name != ncA.Name })
		// N has launched an instance but no Node has registered for it.
		ncN, err := ExpectNodeClaimDeployedNoNode(ctx, env.Client, cloudProvider, ncN)
		Expect(err).ToNot(HaveOccurred())
		cluster.UpdateNodeClaim(ncN)
		Expect(ExpectNodes(ctx, env.Client)).To(HaveLen(1), "only A has a Node")

		runDisruption()
		cmds := queue.GetMoves()
		Expect(cmds).To(HaveLen(1))
		cmd := cmds[0]
		Expect(cmd.Kind()).To(Equal(disruption.JointMove))
		inFlight, ok := lo.Find(cmd.Sources(), func(c *disruption.Candidate) bool { return c.InFlight() })
		Expect(ok).To(BeTrue())
		Expect(inFlight.Node).To(BeNil())
		Expect(inFlight.NodeClaim.Name).To(Equal(ncN.Name))
		ExpectNodeClaimsCascadeDeletion(ctx, env.Client, ncN)
		ExpectNotFound(ctx, env.Client, ncN)
		// N's Terminating event names only its NodeClaim, since it has no Node.
		Expect(lo.Filter(recorder.Events(), func(e karpevents.Event, _ int) bool {
			return e.Reason == karpevents.DisruptionTerminating && e.InvolvedObject == nil
		})).To(BeEmpty())

		// Step 3: C launches and initializes, and the queue deletes A.
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(ncN))
		ncsC, nsC := expectReplacementsLaunched(cmd)
		expectInitialized(ncsC, nsC)
		ExpectObjectReconciled(ctx, env.Client, queue, ncA)
		ExpectNodeClaimsCascadeDeletion(ctx, env.Client, ncA)
		ExpectNotFound(ctx, env.Client, ncA)
		Expect(lo.Map(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim, _ int) string { return nc.Name })).To(ConsistOf(cmd.Launches()[0].Name))
	})

	It("doesn't cancel an in-flight N created longer ago than the ready-no-later allowance, and still cancels a fresh one", func() {
		planProvisioning()
		ncN, _ := lo.Find(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim) bool { return nc.Name != ncA.Name })
		ncN, _ = ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, ncN)

		// N is older than the allowance: a node launched now would be ready after N, so P would wait longer.
		env.Clock.Step(disruption.DefaultJointReadyAllowance + time.Second)
		runDisruption()
		Expect(lo.Filter(queue.GetMoves(), func(m *disruption.Move, _ int) bool { return m.Kind() == disruption.JointMove })).To(BeEmpty())
		ExpectExists(ctx, env.Client, ncN)

		// Within the allowance, N is still cancelled.
		env.Clock.SetTime(ncN.CreationTimestamp.Add(disruption.DefaultJointReadyAllowance - time.Second))
		runDisruption()
		joint := lo.Filter(queue.GetMoves(), func(m *disruption.Move, _ int) bool { return m.Kind() == disruption.JointMove })
		Expect(joint).To(HaveLen(1))
		Expect(lo.Map(joint[0].Sources(), func(c *disruption.Candidate, _ int) string { return c.NodeClaim.Name })).To(ContainElement(ncN.Name))
	})

	It("stops a joint move at step 1 if N ages past the ready-no-later allowance after the move was generated", func() {
		planProvisioning()
		ncN, _ := lo.Find(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim) bool { return nc.Name != ncA.Name })
		ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, ncN)
		joint, ok := lo.Find(disruption.NewMethods(ctx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost),
			func(m disruption.Method) bool { _, ok := m.(*disruption.Joint); return ok })
		Expect(ok).To(BeTrue())
		candidates, err := disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost).Reader().Candidates(ctx, joint.Class(), joint.ShouldDisrupt)
		Expect(err).ToNot(HaveOccurred())
		moves, err := joint.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).ToNot(BeEmpty())
		Expect(lo.ContainsBy(moves[0].Predicate, func(c disruption.Check) bool { return c.Name == disruption.CheckReadyNoLater })).To(BeTrue())

		env.Clock.Step(disruption.DefaultJointReadyAllowance + time.Second)
		err = moves[0].Check(ctx, nil, disruption.StepTaint)
		Expect(disruption.PredicateCheck(err)).To(Equal(disruption.CheckReadyNoLater), "%v", err)
	})

	It("leaves N alone once a pod binds to it, and the case becomes ordinary consolidation", func() {
		planProvisioning()
		ncN, _ := lo.Find(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim) bool { return nc.Name != ncA.Name })
		ncN, nodeN := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, ncN)
		// N comes up and P binds to it before the joint move is checked.
		ExpectManualBinding(ctx, env.Client, podP, nodeN)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(nodeN))
		runDisruption()
		Expect(lo.Filter(queue.GetMoves(), func(m *disruption.Move, _ int) bool { return m.Kind() == disruption.JointMove })).To(BeEmpty())
		ExpectExists(ctx, env.Client, ncN)
	})

	It("launches N for P, as today, when the disruption budget doesn't allow deleting A", func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0"}}
		ExpectApplied(ctx, env.Client, nodePool)
		planProvisioning()
		ncs := ExpectNodeClaims(ctx, env.Client)
		Expect(ncs).To(HaveLen(2))
		n, _ := lo.Find(ncs, func(nc *v1.NodeClaim) bool { return nc.Name != ncA.Name })
		Expect(n.Spec.Requirements).ToNot(BeEmpty())
		ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, n)
		runDisruption()
		Expect(queue.GetMoves()).To(BeEmpty())
		ExpectExists(ctx, env.Client, n)
		Expect(ExpectStateNodeExists(cluster, nodeA).MarkedForDeletion()).To(BeFalse())
	})
})

var _ = Describe("Missed plans", func() {
	// Pod P arrives while a large node E is empty. Today provisioning nominates E for P, kube-scheduler binds P to E,
	// and single-node consolidation later replaces E with a small node, evicting P.
	var large, medium, small *cloudprovider.InstanceType
	var nodePool *v1.NodePool
	var ncE *v1.NodeClaim
	var nodeE *corev1.Node
	var podP *corev1.Pod

	BeforeEach(func() {
		large = instanceType("large", "16", "64Gi", 1.60)
		medium = instanceType("medium", "4", "16Gi", 0.40)
		small = instanceType("small", "2", "8Gi", 0.20)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, medium, small}
		ExpectSingletonReconciled(ctx, pricingController)
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		ncE, nodeE = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: nodeLabels(nodePool, large)},
			Status:     v1.NodeClaimStatus{Allocatable: large.Allocatable(), Capacity: large.Capacity},
		})
		ncE.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs, nodePool, ncE, nodeE)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
			[]*corev1.Node{nodeE}, []*v1.NodeClaim{ncE})
		podP = test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Name: "pod-p", OwnerReferences: ownedBy(rs)}, ResourceRequirements: requests("1", "1Gi")})
		ExpectApplied(ctx, env.Client, podP)
	})

	It("binds P to E, as today", func() {
		// Provisioning acts first, so P is nominated to E, and E is no longer a candidate for any move. Once P binds,
		// single-node consolidation may replace E with a small node and evict P, as today.
		planProvisioning()
		Expect(queue.GetMoves()).To(BeEmpty())
		Expect(cluster.IsNodeNominated(nodeE.Spec.ProviderID)).To(BeTrue())
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
		Expect(cloudProvider.CreateCalls).To(BeEmpty())
		runDisruption()
		Expect(queue.GetMoves()).To(BeEmpty())
	})
})

var rejectionReasonRE = regexp.MustCompile(`reason: (\w+) \(`)

var _ = Describe("Invalidation", func() {
	// Two nodes in NodePool "main"; single-node consolidation deletes the one-pod node. A pod for an unrelated NodePool
	// "ci" arrives during the 15-second wait. Today's validation re-simulates the whole cluster, sees a new NodeClaim
	// for the CI pod, and throws the delete away. The predicate only re-simulates the move's own pods and destinations.
	var mainPool, ciPool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	var pods []*corev1.Pod
	var rs *appsv1.ReplicaSet

	BeforeEach(func() {
		it := fake.InstanceTypesAssorted()[0]
		cloudProvider.InstanceTypes = fake.InstanceTypesAssorted()
		ExpectSingletonReconciled(ctx, pricingController)
		mainPool = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "main"}, Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
		}}})
		ciPool = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "ci"}, Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmpty,
			ConsolidateAfter:    v1.MustParseNillableDuration("Never"),
		}}})
		res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}
		labels := map[string]string{
			v1.NodePoolLabelKey:            mainPool.Name,
			corev1.LabelInstanceTypeStable: it.Name,
			v1.CapacityTypeLabelKey:        it.Offerings[0].Requirements.Get(v1.CapacityTypeLabelKey).Any(),
			corev1.LabelTopologyZone:       it.Offerings[0].Requirements.Get(corev1.LabelTopologyZone).Any(),
		}
		nodeClaims, nodes = test.NodeClaimsAndNodes(2, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Status: v1.NodeClaimStatus{Allocatable: res, Capacity: res}})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
		rs = test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		pods = test.Pods(3, test.PodOptions{NodeSelector: map[string]string{v1.NodePoolLabelKey: mainPool.Name}, ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownedBy(rs)}})
		ExpectApplied(ctx, env.Client, mainPool, ciPool, pods[0], pods[1], pods[2], nodeClaims[0], nodes[0], nodeClaims[1], nodes[1])
		ExpectManualBinding(ctx, env.Client, pods[0], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[1], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[2], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
	})

	// run runs one disruption pass and calls during while the consolidation copy waits.
	run := func(during func()) (cmds []*disruption.Move, rejections []string) {
		finished := atomic.Bool{}
		// A deadline on the pass, so a pass stuck on a wait the clock is never stepped past fails the spec instead of
		// hanging it: the planner's and validators' waits return when the context ends.
		passCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		ExpectParallelized(
			func() { defer finished.Store(true); ExpectSingletonReconciled(passCtx, disruptionController) },
			func() {
				Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
				Expect(finished.Load()).To(BeFalse())
				during()
				env.Clock.Step(31 * time.Second)
				Eventually(finished.Load, 10*time.Second).Should(BeTrue())
			},
		)
		recorder.ForEachEvent(func(evt karpevents.Event) {
			if m := rejectionReasonRE.FindStringSubmatch(evt.Message); evt.Reason == karpevents.ConsolidationRejected && m != nil {
				rejections = append(rejections, m[1])
			}
		})
		return queue.GetMoves(), rejections
	}

	expectDeleteOfNode1 := func(cmds []*disruption.Move) {
		GinkgoHelper()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(disruption.DeleteDecision))
		Expect(cmds[0].Sources()).To(HaveLen(1))
		Expect(cmds[0].Sources()[0].Name()).To(Equal(nodes[1].Name))
	}

	It("executes the delete when nothing else happens", func() {
		cmds, rejections := run(func() {})
		expectDeleteOfNode1(cmds)
		Expect(rejections).To(BeEmpty())
	})
	It("executes the delete when an unrelated CI pod is pending without a NodeClaim", func() {
		cmds, rejections := run(func() {
			ExpectApplied(ctx, env.Client, test.UnschedulablePod(test.PodOptions{
				NodeSelector:         map[string]string{v1.NodePoolLabelKey: ciPool.Name},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
			}))
		})
		expectDeleteOfNode1(cmds)
		Expect(rejections).To(BeEmpty())
	})
	bindLate := func(cpu string) {
		late := test.Pod(test.PodOptions{
			NodeSelector:         map[string]string{v1.NodePoolLabelKey: mainPool.Name},
			ObjectMeta:           metav1.ObjectMeta{OwnerReferences: ownedBy(rs)},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}},
		})
		ExpectApplied(ctx, env.Client, late)
		ExpectManualBinding(ctx, env.Client, late, nodes[1])
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(nodes[1]))
	}
	It("executes the delete when a pod that fits on the destination binds to the source during the wait", func() {
		cmds, rejections := run(func() { bindLate("1") })
		expectDeleteOfNode1(cmds)
		Expect(rejections).To(BeEmpty())
	})
	It("stops the delete when a pod that doesn't fit on the destination binds to the source during the wait", func() {
		cmds, rejections := run(func() { bindLate("33") })
		Expect(cmds).To(BeEmpty())
		Expect(rejections).To(ContainElement(disruption.CheckDestinations))
		Expect(ExpectStateNodeExists(cluster, nodes[1]).Taints()).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
	})
	It("stops the delete when the budget drops to zero during the wait", func() {
		cmds, rejections := run(func() {
			mainPool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0"}}
			ExpectApplied(ctx, env.Client, mainPool)
		})
		Expect(cmds).To(BeEmpty())
		Expect(rejections).To(ContainElement(disruption.CheckBudget))
	})
})
