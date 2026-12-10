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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("PairConsolidation", func() {
	const zone = "test-zone-1"
	var nodePool *v1.NodePool

	// instanceType is an on-demand instance type with cpu CPUs, at price in the zone.
	instanceType := func(name, cpu string, price float64) *cloudprovider.InstanceType {
		return fake.NewInstanceType(name,
			fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourcePods: resource.MustParse("100")}),
			fake.WithOfferings(cloudprovider.Offering{Available: true, Compatible: true, Price: price,
				Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: zone})}))
	}
	// nodeWithPod makes a consolidatable node of the instance type, with one 5 CPU pod that moves with the node.
	// The pod has label app=app; it can't share a node with pods labeled any of repels.
	nodeWithPod := func(it *cloudprovider.InstanceType, app string, repels []string, annotations map[string]string) (*v1.NodeClaim, *corev1.Node) {
		GinkgoHelper()
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: it.Name,
				v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone:       zone,
			}},
			Status: v1.NodeClaimStatus{Allocatable: it.Allocatable(), Capacity: it.Capacity},
		})
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		pod := replicaSetPod()
		pod.Labels = map[string]string{"app": app}
		pod.Annotations = annotations
		pod.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5")}
		if len(repels) > 0 {
			pod.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				LabelSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: repels}}},
				TopologyKey:   corev1.LabelHostname,
			}}}}
		}
		ExpectApplied(ctx, env.Client, nodeClaim, node, pod)
		ExpectManualBinding(ctx, env.Client, pod, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
		return nodeClaim, node
	}
	names := func(cs []*planner.Candidate) []string {
		return lo.Map(cs, func(c *planner.Candidate, _ int) string { return c.NodeClaim.Name })
	}

	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		ExpectApplied(ctx, env.Client, nodePool)
	})

	It("consolidates a pair that multi-node consolidation's prefixes miss", func() {
		large, xlarge := instanceType("large", "8", 2.0), instanceType("xlarge", "16", 3.5)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, xlarge}
		ExpectSingletonReconciled(ctx, pricingController)
		// a and b come first in consolidation order, but their pods repel each other, so no prefix of the order
		// consolidates: a and b need two new nodes. c's pod costs more to disrupt, so c comes last; a or b with c fit one
		// xlarge, cheaper than two large. No node alone has a cheaper replacement or room elsewhere for its pod.
		a, _ := nodeWithPod(large, "x", []string{"x"}, nil)
		b, _ := nodeWithPod(large, "x", []string{"x"}, nil)
		c, _ := nodeWithPod(large, "y", nil, map[string]string{v1.DisruptionCostAnnotationKey: "1000000000"})

		multi, err := generate(plannerMethod[*disruption.MultiNodeConsolidation]())
		Expect(err).ToNot(HaveOccurred())
		Expect(multi).To(BeEmpty())
		single, err := generate(plannerMethod[*disruption.SingleNodeConsolidation]())
		Expect(err).ToNot(HaveOccurred())
		Expect(single).To(BeEmpty())

		ExpectSingletonReconciled(ctx, disruptionController)
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Facts.Metric).To(Equal("pair"))
		Expect(moves[0].Decision()).To(Equal(planner.ReplaceDecision))
		Expect(names(moves[0].Sources())).To(ContainElement(c.Name))
		Expect(names(moves[0].Sources())).To(ContainElement(BeElementOf(a.Name, b.Name)))
		Expect(moves[0].Launches()).To(HaveLen(1))
		Expect(moves[0].Launches()[0].InstanceTypeOptions).To(ConsistOf(HaveField("Name", "xlarge")))
	})

	It("simulates at most 50 pairs a pass, and the next pass resumes after the last pair it tried", func() {
		big, good, xlarge := instanceType("big", "8", 2.0), instanceType("good", "8", 1.9), instanceType("xlarge", "16", 3.0)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{big, good, xlarge}
		ExpectSingletonReconciled(ctx, pricingController)
		// Each pair is estimated to save, the pairs of big nodes most (55 pairs), then a big node with a good one (22),
		// then the two good nodes (1). The big nodes' pods repel every other pod, so only the good pair consolidates;
		// it is the 78th pair, so the first pass, which tries 50, doesn't reach it.
		for range 11 {
			nodeWithPod(big, "x", []string{"x", "g"}, nil)
		}
		g1, _ := nodeWithPod(good, "g", nil, nil)
		g2, _ := nodeWithPod(good, "g", nil, nil)
		pair := plannerMethod[*disruption.PairConsolidation]()

		moves, err := generate(pair)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(BeEmpty())
		// The next pass resumes after the 50th pair, so it reaches the good pair; starting over, it would try the same 50.
		moves, err = generate(pair)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		Expect(names(moves[0].Sources())).To(ConsistOf(g1.Name, g2.Name))
	})

	It("doesn't simulate pairs of different zones or NodePools", func() {
		large, xlarge := instanceType("large", "8", 2.0), instanceType("xlarge", "16", 3.5)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, xlarge}
		ExpectSingletonReconciled(ctx, pricingController)
		// Two nodes whose pods would fit one xlarge, but in different NodePools.
		nodeWithPod(large, "y", nil, nil)
		nodePool = test.NodePool(*nodePool.DeepCopy())
		nodePool.ObjectMeta = metav1.ObjectMeta{Name: "other"}
		ExpectApplied(ctx, env.Client, nodePool)
		nodeWithPod(large, "y", nil, nil)

		moves, err := generate(plannerMethod[*disruption.PairConsolidation]())
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(BeEmpty())
	})
})
