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
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// The missedready seed-2 timeline in the kind runs: a single-node move plans to put a 14 vCPU pod on a node that
// is empty; during the 15 s wait a small pod binds there. The node still has room, but it had a pod event less than
// consolidateAfter ago, and a consolidation simulation places no candidate pod on such a node (Scheduler
// addToExistingNode, the same rule today's validation simulates with). The check fails with "the pods need 1 new nodes"
// until consolidateAfter has passed since the pod event.
var _ = Describe("Destinations and consolidateAfter", func() {
	var move *disruption.Move
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	var small *corev1.Pod

	BeforeEach(func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("30s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes = test.NodeClaimsAndNodes(2, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		big := test.Pod(test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("14")}},
		})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaims[0], nodes[0], nodeClaims[1], nodes[1], big)
		ExpectManualBinding(ctx, env.Client, big, nodes[0])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		// Both nodes are past consolidateAfter since they initialized.
		env.Clock.Step(time.Minute)

		single := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		move = moves[0]
		Expect(move.Sources()).To(HaveLen(1))
		Expect(move.Sources()[0].Name()).To(Equal(nodes[0].Name))
		Expect(move.Launches()).To(BeEmpty())
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())

		// During the wait a small pod is created, pending; the pod-events controller records the event on the
		// destination when it binds there.
		small = test.UnschedulablePod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}}})
		ExpectApplied(ctx, env.Client, small)
		ExpectPodsStateUpdated(small)
	})
	podEvent := func() {
		nodeClaims[1].Status.LastPodEventTime = metav1.NewTime(env.Clock.Now())
		ExpectApplied(ctx, env.Client, nodeClaims[1])
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nodeClaims[1]))
	}

	It("refuses a destination with a recent pod event, and accepts it once consolidateAfter has passed", func() {
		ExpectManualBinding(ctx, env.Client, small, nodes[1])
		ExpectPodsStateUpdated(small)
		podEvent()

		// 15.5 vCPU are free on the destination, but it is under consolidateAfter.
		env.Clock.Step(15 * time.Second)
		err := move.Check(ctx, nil, disruption.StepLaunch)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("the pods need 1 new nodes, the move launches 0"))

		// Once consolidateAfter has passed since the pod event, the same destination takes the pod.
		env.Clock.Step(16 * time.Second)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
	})
	It("refuses it while the small pod is still pending", func() {
		// The kind runs' case: another pod event on the destination, and the small pod not bound yet. Pending pods are
		// exempt from consolidateAfter, so the simulation places the small pod there and refuses the move's pod.
		podEvent()
		env.Clock.Step(15 * time.Second)
		err := move.Check(ctx, nil, disruption.StepLaunch)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("the pods need 1 new nodes, the move launches 0"))
	})
})
