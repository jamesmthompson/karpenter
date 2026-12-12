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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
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

// cappedDeprecation is the test-only deprecation method with a price rule, written as a method author would: a
// replacement costs at most 110% of the node it replaces. It says so with CapLaunches, and the framework narrows the
// launch to what is within the cap and checks the cap at planning and before step 1.
type cappedDeprecation struct {
	deprecation
}

func (d *cappedDeprecation) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	for _, c := range candidates {
		sim, err := p.Simulate(ctx, []*planner.Candidate{c})
		if err != nil {
			return err
		}
		if !sim.AllPlaced() || len(sim.NewNodeClaims()) == 0 {
			continue
		}
		if p.Add(ctx, sim.Move(planner.CapLaunches(1.1*c.Price))) {
			return nil
		}
	}
	return nil
}

var _ = Describe("A replacement price cap", func() {
	var nodePool *v1.NodePool
	var method *cappedDeprecation
	var controller *disruption.Controller

	offering := func(capacityType string, price float64, available bool) cloudprovider.Offering {
		return cloudprovider.Offering{
			Available:    available,
			Compatible:   true,
			Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: capacityType, corev1.LabelTopologyZone: "test-zone-1a"}),
			Price:        price,
		}
	}

	BeforeEach(func() {
		// The node is on-demand at 1.00/h; its own type can't be launched again. The only replacement type is cheap on
		// spot (0.40/h) and dear on-demand (1.50/h), and the NodePool allows both.
		current := fake.NewInstanceType("current", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}),
			fake.WithOfferings(offering(v1.CapacityTypeOnDemand, 1.0, false)))
		replacement := fake.NewInstanceType("replacement", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}),
			fake.WithOfferings(offering(v1.CapacityTypeSpot, 0.4, true), offering(v1.CapacityTypeOnDemand, 1.5, true)))
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{current, replacement}

		nodePool = backoffNodePool()
		nodePool.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{
			Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeSpot, v1.CapacityTypeOnDemand},
		}}
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		nc, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: current.Name,
				v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone:       "test-zone-1a",
				deprecatedLabel:                "true",
			}},
			Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID(), Allocatable: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourcePods: resource.MustParse("100"),
			}},
		})
		node.Labels[deprecatedLabel] = "true"
		pod := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{
			Labels:          map[string]string{"app": "test"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}},
		}})
		ExpectApplied(ctx, env.Client, nodePool, nc, node, pod)
		ExpectManualBinding(ctx, env.Client, pod, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nc})

		method = &cappedDeprecation{}
	})

	It("launches the replacement on spot, the only capacity type within the cap", Label("P4.8", "P4.9"), func() {
		controller = newPlannerController(method)
		disruptionController = controller
		ExpectSingletonReconciled(ctx, controller)
		moves := steps().Moves()
		Expect(moves).To(HaveLen(1))
		launch := moves[0].Launches()[0].NodeClaim
		Expect(launch.Requirements.Get(v1.CapacityTypeLabelKey).Values()).To(ConsistOf(v1.CapacityTypeSpot))
		Expect(planner.MaxLaunchPrice(launch)).To(BeNumerically("~", 0.4))
		Expect(moves[0].Savings()).To(BeNumerically("~", 0.6))
	})
})
