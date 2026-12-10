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
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// cappedDeprecation is the test-only deprecation method with a price rule, written as a method author would: a
// replacement costs at most 110% of the node it replaces. It checks the rule with MaxLaunchCost, the most the launches
// can cost. pin pins the replacements to spot first, as consolidation does.
type cappedDeprecation struct {
	deprecation
	pin bool
	// cheapest and most are the launches' two prices the last time the rule was checked.
	cheapest, most float64
}

func (d *cappedDeprecation) Generate(ctx context.Context, budgets disruption.BudgetsLeft, candidates ...*disruption.Candidate) ([]*disruption.Move, error) {
	for _, c := range candidates {
		if budgets.Covers([]*disruption.Candidate{c}, d.BudgetReason()) != nil {
			continue
		}
		results, _, err := disruption.SimulateSchedulingWithReservedFallback(ctx, d.Reader(), c, false, disruption.SimulationOptions{})
		if err != nil {
			return nil, err
		}
		if !results.AllNonPendingPodsScheduled() || len(results.NewNodeClaims) == 0 {
			continue
		}
		if d.pin {
			lo.ForEach(results.NewNodeClaims, func(nc *pscheduling.NodeClaim, _ int) { disruption.PinToSpot(nc) })
		}
		d.cheapest, d.most = disruption.CheapestLaunchCost(results.NewNodeClaims), disruption.MaxLaunchCost(results.NewNodeClaims)
		if d.most > 1.1*c.Price {
			continue
		}
		launches := lo.Map(results.NewNodeClaims, func(nc *pscheduling.NodeClaim, _ int) *disruption.Replacement {
			return &disruption.Replacement{NodeClaim: nc}
		})
		return []*disruption.Move{newDeprecationMove(&d.deprecation, c, launches, results)}, nil
	}
	return nil, nil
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

		method = &cappedDeprecation{deprecation: deprecation{Checks: disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost)}}
	})

	It("refuses a replacement that is cheap on spot but over the cap on on-demand", Label("P4.8"), func() {
		controller = newController(env.Client, prov, queue, false, method)
		ExpectSingletonReconciled(ctx, controller)
		Expect(queue.GetMoves()).To(BeEmpty())
		// Savings see the spot price, but the launch can fall back to on-demand, so the rule sees that.
		Expect(method.cheapest).To(BeNumerically("~", 0.4))
		Expect(method.most).To(BeNumerically("~", 1.5))
	})
	It("accepts it once pinned to spot, so the price the rule checked is the most the launch can cost", Label("P4.8", "P4.9"), func() {
		method.pin = true
		controller = newController(env.Client, prov, queue, false, method)
		ExpectSingletonReconciled(ctx, controller)
		moves := queue.GetMoves()
		Expect(moves).To(HaveLen(1))
		launch := moves[0].Launches()[0].NodeClaim
		Expect(launch.Requirements.Get(v1.CapacityTypeLabelKey).Values()).To(ConsistOf(v1.CapacityTypeSpot))
		Expect(disruption.MaxLaunchPrice(launch)).To(BeNumerically("~", 0.4))
		Expect(moves[0].Savings()).To(BeNumerically("~", 0.6))
	})
})
