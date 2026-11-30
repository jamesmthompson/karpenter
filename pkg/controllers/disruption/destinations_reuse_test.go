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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// The destinations check's pass depends only on what its result for the move's pods depends on (option D): it is
// reused at step 2 unless a node holding the pods changed or a pending pod that could compete for those nodes appeared.
var _ = Describe("Destinations reuse", func() {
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

	It("reuses the pass when an unrelated pending pod appears", func() {
		pod := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: "no-such-zone"}})
		ExpectApplied(ctx, env.Client, pod)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-reused/destinations"]).To(BeEquivalentTo(1))
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(1))
	})
	It("runs the simulation again when a pending pod that could compete for the destination appears", func() {
		pod := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
	It("keeps the pass when a pod binds to the destination and leaves the room the move needs (step 8)", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, dest)
		ExpectPodsStateUpdated(pod)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(1))
		Expect(disruption.Counters()["kept-by-inequality/destinations"]).To(BeEquivalentTo(1))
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

// Step 8: a stored pass whose keys changed is kept if the check's inequality says the changes can only keep it true.
var _ = Describe("Inequalities", func() {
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

	It("keeps the move with no simulation when two of its source's three pods are deleted, and its score rises", func() {
		setup(v1.ConsolidationPolicyBalanced, test.PodOptions{})
		before, ok := move.CheckedScore()
		Expect(ok).To(BeTrue())
		for _, p := range sourcePods[:2] {
			ExpectDeleted(ctx, env.Client, p)
			ExpectPodsStateUpdated(p)
		}
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		counters := disruption.Counters()
		Expect(counters["check-runs/destinations"]).To(BeEquivalentTo(1), "%v", counters)
		Expect(counters["kept-by-inequality/destinations"]).To(BeEquivalentTo(1))
		Expect(counters["kept-by-inequality/sources"]).To(BeEquivalentTo(1))
		Expect(counters["kept-by-inequality/balanced"]).To(BeEquivalentTo(1))
		after, _ := move.CheckedScore()
		Expect(after).To(BeNumerically(">", before))
	})
	It("invalidates the move when a destination loses capacity below what the move needs", func() {
		setup(v1.ConsolidationPolicyWhenEmptyOrUnderutilized, test.PodOptions{})
		big := test.Pod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}}})
		ExpectApplied(ctx, env.Client, big)
		ExpectManualBinding(ctx, env.Client, big, nodes[1])
		ExpectPodsStateUpdated(big)
		err := move.Check(ctx, nil, disruption.StepLaunch)
		Expect(disruption.PredicateCheck(err)).To(Equal(disruption.CheckDestinations), "%v", err)
		Expect(disruption.Counters()["broken-by-inequality/destinations"]).To(BeEquivalentTo(1))
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
	It("falls back to the simulation when a pod changes in the namespace of the move's topology-spread pods", func() {
		labels := map[string]string{"app": "spread"}
		setup(v1.ConsolidationPolicyWhenEmptyOrUnderutilized, test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: labels},
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{MaxSkew: 10, TopologyKey: corev1.LabelHostname,
				WhenUnsatisfiable: corev1.ScheduleAnyway, LabelSelector: &metav1.LabelSelector{MatchLabels: labels}}}})
		other := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: labels}})
		ExpectApplied(ctx, env.Client, other)
		ExpectManualBinding(ctx, env.Client, other, nodes[1])
		ExpectPodsStateUpdated(other)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		Expect(disruption.Counters()["fallbacks-to-full/destinations"]).To(BeEquivalentTo(1))
		Expect(disruption.Counters()["check-runs/destinations"]).To(BeEquivalentTo(2))
	})
})
