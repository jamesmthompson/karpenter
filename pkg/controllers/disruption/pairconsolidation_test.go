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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/virtualpods"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// podListFailures fails the next left listings of pods and passes every other call to Client.
type podListFailures struct {
	client.Client
	left atomic.Int32
}

func (c *podListFailures) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok && c.left.Add(-1) >= 0 {
		return fmt.Errorf("listing pods failed")
	}
	return c.Client.List(ctx, list, opts...)
}

var _ = Describe("PairConsolidation", func() {
	const zone = "test-zone-1"
	var nodePool *v1.NodePool
	// capacityType is the capacity type of the instance types and nodes a spec makes.
	var capacityType string

	// instanceType is an instance type of capacityType with cpu CPUs, at price in the zone.
	instanceType := func(name, cpu string, price float64) *cloudprovider.InstanceType {
		return fake.NewInstanceType(name,
			fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourcePods: resource.MustParse("100")}),
			fake.WithOfferings(cloudprovider.Offering{Available: true, Compatible: true, Price: price,
				Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: capacityType, corev1.LabelTopologyZone: zone})}))
	}
	// nodeWithPod makes a consolidatable node of the instance type, with one 5 CPU pod that moves with the node.
	// The pod has label app=app; it can't share a node with pods labeled any of repels.
	nodeWithPod := func(it *cloudprovider.InstanceType, app string, repels []string, annotations map[string]string) (*v1.NodeClaim, *corev1.Node) {
		GinkgoHelper()
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: it.Name,
				v1.CapacityTypeLabelKey:        capacityType,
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
		capacityType = v1.CapacityTypeOnDemand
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

	It("keeps one of two identical moves, multi-node consolidation's, and counts it once", func() {
		nodePool.Spec.Disruption.ConsolidationPolicy = v1.ConsolidationPolicyBalanced
		ExpectApplied(ctx, env.Client, nodePool)
		large, xlarge := instanceType("large", "8", 2.0), instanceType("xlarge", "16", 1.9)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, xlarge}
		ExpectSingletonReconciled(ctx, pricingController)
		// Both pods fit one xlarge, so multi-node and pair consolidation each replace a and b with it, the identical
		// move (savings 2.1 of 4.0 for all the disruption: Balanced approves). Replacing one node saves 0.1 for half the
		// disruption, which Balanced rejects, so single-node consolidation has no move.
		a, _ := nodeWithPod(large, "x", nil, nil)
		b, _ := nodeWithPod(large, "x", nil, nil)
		multi, err := generate(plannerMethod[*disruption.MultiNodeConsolidation]())
		Expect(err).ToNot(HaveOccurred())
		Expect(multi).To(HaveLen(1))
		pairs, err := generate(plannerMethod[*disruption.PairConsolidation]())
		Expect(err).ToNot(HaveOccurred())
		Expect(pairs).To(HaveLen(1))
		Expect(pairs[0].SameAs(multi[0])).To(BeTrue())
		recorder.Reset()
		approved := map[string]string{disruptionmetrics.DecisionLabel: string(planner.ApprovedDecision), metrics.NodePoolLabel: nodePool.Name,
			disruptionmetrics.PolicyLabel: string(v1.ConsolidationPolicyBalanced)}
		counted := counterValue("karpenter_consolidation_moves_total", approved)

		ExpectSingletonReconciled(ctx, disruptionController)
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		Expect(moves[0].Facts.Metric).To(Equal("multi"))
		Expect(names(moves[0].Sources())).To(ConsistOf(a.Name, b.Name))
		// Planning counted and announced the move once: one count, and a ConsolidationCandidate event on each source's Node and NodeClaim.
		Expect(counterValue("karpenter_consolidation_moves_total", approved) - counted).To(Equal(1.0))
		Expect(recorder.Calls(events.ConsolidationCandidate)).To(Equal(4))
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

	It("leaves out pairs of spot nodes without the spot-to-spot gate, and goes idle after one sweep", func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{SpotToSpotConsolidation: new(false)}}))
		capacityType = v1.CapacityTypeSpot
		nodePool.Spec.Template.Spec.Requirements = append(nodePool.Spec.Template.Spec.Requirements, v1.NodeSelectorRequirementWithMinValues{
			Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeSpot}})
		ExpectApplied(ctx, env.Client, nodePool)
		large, xlarge := instanceType("large", "8", 2.0), instanceType("xlarge", "16", 3.5)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, xlarge}
		ExpectSingletonReconciled(ctx, pricingController)
		// Any two of the 11 nodes' pods fit one xlarge, cheaper than two large, but the simulation can't replace spot
		// nodes with spot without the gate. Estimated without the gate, the 55 pairs would take two passes of 50.
		for range 11 {
			nodeWithPod(large, "x", nil, nil)
		}
		pair := plannerMethod[*disruption.PairConsolidation]()

		moves, err := generate(pair)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(BeEmpty())
		Expect(foundNothing(pair)).To(BeTrue())
	})

	It("goes on past a pair whose simulation fails, and counts the error", func() {
		large, xlarge := instanceType("large", "8", 2.0), instanceType("xlarge", "16", 3.5)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, xlarge}
		ExpectSingletonReconciled(ctx, pricingController)
		// Any two of the three nodes' pods fit one xlarge, cheaper than two large. The first pair's simulation fails
		// listing the pending pods; the next pair's succeeds.
		for range 3 {
			nodeWithPod(large, "y", nil, nil)
		}
		failing := &podListFailures{Client: env.Client}
		failing.left.Store(1)
		reader := *disruptionController.Executor().Reader()
		reader.Provisioner = provisioning.NewProvisioner(failing, recorder, cloudProvider, cluster, env.Clock, draController,
			virtualpods.NewVirtualPodCache(env.Client), store)
		errorsLabels := map[string]string{metrics.ReasonLabel: "underutilized", disruption.ConsolidationTypeLabel: "pair"}
		counted := counterValue("karpenter_voluntary_disruption_generation_errors_total", errorsLabels)

		p, err := planner.NewPass(&reader, recorder, planner.NewMemory()).Generate(ctx, plannerMethod[*disruption.PairConsolidation](), nil)
		// No error: one would end the round, and the other consolidation methods' moves with it.
		Expect(err).ToNot(HaveOccurred())
		Expect(failing.left.Load()).To(BeNumerically("<", 1))
		Expect(p.Moves()).To(HaveLen(1))
		Expect(counterValue("karpenter_voluntary_disruption_generation_errors_total", errorsLabels) - counted).To(Equal(1.0))
	})

	It("builds its estimate inside the time budget, and stops there when the budget runs out", Label("P5.3"), func() {
		large, xlarge := instanceType("large", "8", 2.0), instanceType("xlarge", "16", 3.5)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, xlarge}
		ExpectSingletonReconciled(ctx, pricingController)
		// Any two of the 11 nodes' pods fit one xlarge, cheaper than two large. On the clock that moves a second each
		// time it is read, the estimate reads it once per group and once per node it pairs (12 s). A budget of 8 s
		// lets pair start (budgets of 2 s and more do) and runs out in the estimate: built without reading the
		// budget, the estimate would finish and the first pair be simulated and taken (budgets of 5 s and more).
		for range 11 {
			nodeWithPod(large, "y", nil, nil)
		}
		pair := plannerMethod[*disruption.PairConsolidation]()
		memory := planner.NewMemory()

		ps := budgetedPass(8*time.Second, memory)
		p, err := ps.Generate(ctx, pair, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(p.Moves()).To(BeEmpty())
		Expect(ps.StoppedIn()).To(ConsistOf("pair"))
		Expect(memory.FoundNothing(pair, cluster.ConsolidationState())).To(BeFalse())
		// With the budget to finish, the next pass builds the estimate and takes a pair.
		p, err = budgetedPass(time.Hour, memory).Generate(ctx, pair, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(p.Moves()).To(HaveLen(1))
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
