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
	"fmt"
	"math/rand"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// A destinations pass returns the conditions its simulation relied on; before step 2 they are evaluated again against
// the cluster as it is, and the simulation runs again only if one of them fails.
var _ = Describe("Destinations before each step", func() {
	var move *disruption.Move
	var dest *corev1.Node

	BeforeEach(func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes := test.NodeClaimsAndNodes(2, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		pods := test.Pods(3, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}}})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], pods[0], pods[1], pods[2])
		ExpectManualBinding(ctx, env.Client, pods[0], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[1], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[2], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)

		single := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).ToNot(BeEmpty())
		move = moves[0]
		Expect(move.Sources()).To(HaveLen(1))
		dest = otherNode(nodes, move.Sources()[0].Name())
		disruption.ResetCounters()
		Expect(move.Check(ctx, nil, disruption.StepTaint)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(1))
	})

	It("passes again when an unrelated pending pod appears, simulating again", func() {
		pod := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: "no-such-zone"}})
		ExpectApplied(ctx, env.Client, pod)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
	It("passes again when a pending pod that could compete for the destination appears", func() {
		pod := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
	It("passes again when a pod binds to the destination and leaves the room the move needs", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, dest)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
	It("agrees with a check on a fresh snapshot, through random changes to the destination and pending pods", func() {
		// Shadow mode runs every failing check again on a fresh snapshot; a disagreement fails the spec.
		r := rand.New(rand.NewSource(GinkgoRandomSeed()))
		var bound []*corev1.Pod
		for i := 0; i < 30; i++ {
			switch r.Intn(6) {
			case 0, 1:
				cpu := lo.Ternary(r.Intn(3) == 0, "20", "100m")
				pod := test.Pod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}}})
				ExpectApplied(ctx, env.Client, pod)
				ExpectManualBinding(ctx, env.Client, pod, dest)
				ExpectPodsStateUpdated(pod)
				bound = append(bound, pod)
			case 2:
				if len(bound) > 0 {
					k := r.Intn(len(bound))
					ExpectDeleted(ctx, env.Client, bound[k])
					ExpectPodsStateUpdated(bound[k])
					bound = append(bound[:k], bound[k+1:]...)
				}
			case 3:
				opts := test.PodOptions{}
				if r.Intn(2) == 0 {
					opts.NodeSelector = map[string]string{corev1.LabelTopologyZone: "no-such-zone"}
				}
				pod := test.UnschedulablePod(opts)
				ExpectApplied(ctx, env.Client, pod)
				ExpectPodsStateUpdated(pod)
			case 4:
				dest = ExpectExists(ctx, env.Client, dest)
				dest.Labels[fmt.Sprintf("example.com/label-%d", r.Intn(3))] = fmt.Sprint(i)
				ExpectApplied(ctx, env.Client, dest)
				ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(dest))
			case 5:
				dest = ExpectExists(ctx, env.Client, dest)
				dest.Spec.Taints = lo.Ternary(len(dest.Spec.Taints) > 0, nil,
					[]corev1.Taint{{Key: "example.com/dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule}})
				ExpectApplied(ctx, env.Client, dest)
				ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(dest))
			}
			_ = move.Check(ctx, nil, disruption.StepLaunch)
		}
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(31))
	})
	It("runs the simulation again when the destination's taints change", func() {
		dest = ExpectExists(ctx, env.Client, dest)
		dest.Spec.Taints = append(dest.Spec.Taints, corev1.Taint{Key: "example.com/dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule})
		ExpectApplied(ctx, env.Client, dest)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(dest))
		err := move.Check(ctx, nil, disruption.StepLaunch)
		Expect(disruption.PredicateCheck(err)).To(Equal(disruption.CheckDestinations), "%v", err)
	})
})

// Multi-node consolidation skips a search whose candidates haven't changed since it last found nothing.
var _ = Describe("Multi-node consolidation skip", func() {
	It("skips an unchanged search that found nothing, and searches again when a candidate changes", func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		// Two nodes whose pods use the same host port: they can't share a node, so no multi-node move exists.
		nodeClaims, nodes := test.NodeClaimsAndNodes(2, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: leastExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        leastExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       leastExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourcePods: resource.MustParse("10")}},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
		pods := test.Pods(2, test.PodOptions{HostPorts: []int32{8080}})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], pods[0], pods[1])
		ExpectManualBinding(ctx, env.Client, pods[0], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[1], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)

		multi := disruption.NewMultiNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		generate := func() []*disruption.Move {
			// Something elsewhere changed, so the cluster-wide consolidated state doesn't skip the search.
			env.Clock.Step(time.Second)
			cluster.MarkUnconsolidated()
			candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, multi.ShouldDisrupt, multi.Class(), queue)
			Expect(err).ToNot(HaveOccurred())
			Expect(candidates).To(HaveLen(2))
			moves, err := multi.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
			Expect(err).ToNot(HaveOccurred())
			return moves
		}
		disruption.ResetCounters()
		Expect(generate()).To(BeEmpty())
		Expect(disruption.Counters()["multinode-skipped-unchanged"]).To(BeEquivalentTo(0))
		Expect(generate()).To(BeEmpty())
		Expect(disruption.Counters()["multinode-skipped-unchanged"]).To(BeEquivalentTo(1))

		// A candidate's pod changes: the search runs again.
		ExpectPodsStateUpdated(pods[0])
		Expect(generate()).To(BeEmpty())
		Expect(disruption.Counters()["multinode-skipped-unchanged"]).To(BeEquivalentTo(1))
	})
})

// otherNode returns the node of nodes that is not named source.
func otherNode(nodes []*corev1.Node, source string) *corev1.Node {
	for _, n := range nodes {
		if n.Name != source {
			return n
		}
	}
	return nil
}

// Every check, destinations included, runs in full before each step.
var _ = Describe("Checks against changes to the move's nodes", func() {
	var nodePool *v1.NodePool
	var nodes []*corev1.Node
	var sourcePods []*corev1.Pod
	var move *disruption.Move

	// setup builds a source node with three pods of 1 CPU and a destination with 5 CPUs holding one do-not-disrupt pod
	// of 1 CPU, and plans the single-node move that deletes the source.
	setup := func(policy v1.ConsolidationPolicy, podOpts test.PodOptions) {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter: v1.MustParseNillableDuration("0s"), ConsolidationPolicy: policy, Budgets: []v1.Budget{{Nodes: "100%"}},
		}}})
		var nodeClaims []*v1.NodeClaim
		nodeClaims, nodes = test.NodeClaimsAndNodes(2, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		podOpts.ObjectMeta.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}
		podOpts.ResourceRequirements = corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}
		sourcePods = test.Pods(3, podOpts)
		blocker := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}},
			ResourceRequirements: podOpts.ResourceRequirements})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], sourcePods[0], sourcePods[1], sourcePods[2], blocker)
		for _, p := range sourcePods {
			ExpectManualBinding(ctx, env.Client, p, nodes[0])
		}
		ExpectManualBinding(ctx, env.Client, blocker, nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)

		single := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		Expect(candidates).To(HaveLen(1))
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		move = moves[0]
		Expect(move.Sources()[0].Name()).To(Equal(nodes[0].Name))
		disruption.ResetCounters()
		Expect(move.Check(ctx, nil, disruption.StepTaint)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(1), "%v", disruption.Counters())
	}

	It("passes again when two of its source's three pods are deleted", func() {
		setup(v1.ConsolidationPolicyBalanced, test.PodOptions{})
		for _, p := range sourcePods[:2] {
			ExpectDeleted(ctx, env.Client, p)
			ExpectPodsStateUpdated(p)
		}
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		counters := disruption.Counters()
		Expect(counters["check-runs/destinations"]).To(BeEquivalentTo(2), "%v", counters)
		Expect(counters["check-runs/sources"]).To(BeEquivalentTo(2))
		Expect(counters["check-runs/balanced"]).To(BeEquivalentTo(2))
	})
	It("scores the move with current prices: a source that became nearly free fails the balanced check", func() {
		setup(v1.ConsolidationPolicyBalanced, test.PodOptions{})
		// The move as the controller builds it, whose NodePool totals come from the cluster's cost tracking.
		single := plannerMethod[*disruption.SingleNodeConsolidation]()
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		move := moves[0]
		Expect(move.Check(ctx, nil, disruption.StepTaint)).To(Succeed())
		prices := lo.Map(mostExpensiveInstance.Offerings, func(o *cloudprovider.Offering, _ int) float64 { return o.Price })
		DeferCleanup(func() {
			for i, o := range mostExpensiveInstance.Offerings {
				o.Price = prices[i]
			}
		})
		for _, o := range mostExpensiveInstance.Offerings {
			o.Price = 0.000001
		}
		err = move.Check(ctx, nil, disruption.StepLaunch)
		Expect(disruption.PredicateCheck(err)).To(Equal(disruption.CheckBalanced), "%v", err)
	})
	It("stops the move when a destination loses capacity below what the move needs", func() {
		setup(v1.ConsolidationPolicyWhenEmptyOrUnderutilized, test.PodOptions{})
		big := test.Pod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}}})
		ExpectApplied(ctx, env.Client, big)
		ExpectManualBinding(ctx, env.Client, big, nodes[1])
		ExpectPodsStateUpdated(big)
		err := move.Check(ctx, nil, disruption.StepLaunch)
		Expect(disruption.PredicateCheck(err)).To(Equal(disruption.CheckDestinations), "%v", err)
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
	It("passes again when a pod changes in the namespace of the move's topology-spread pods", func() {
		labels := map[string]string{"app": "spread"}
		setup(v1.ConsolidationPolicyWhenEmptyOrUnderutilized, test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: labels},
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{MaxSkew: 10, TopologyKey: corev1.LabelHostname,
				WhenUnsatisfiable: corev1.ScheduleAnyway, LabelSelector: &metav1.LabelSelector{MatchLabels: labels}}}})
		other := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: labels}})
		ExpectApplied(ctx, env.Client, other)
		ExpectManualBinding(ctx, env.Client, other, nodes[1])
		ExpectPodsStateUpdated(other)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
})
