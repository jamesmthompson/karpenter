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

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// cappedReplacement is round 6's T1 as a method: it replaces its candidate for at most 10% above the candidate's
// price. The cap is all it says; it pins nothing and writes no price check.
func cappedReplacement() *testMethod {
	return &testMethod{
		facts: planner.Facts{Reason: "Deprecated", BudgetReason: v1.DisruptionReasonDrifted, Class: planner.Eventual},
		generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			for _, c := range cs {
				sim, err := p.Simulate(ctx, []*planner.Candidate{c})
				if err != nil {
					return err
				}
				if sim.AllPlaced() {
					p.Add(ctx, sim.Move(planner.CapLaunches(1.1*c.Price)))
				}
			}
			return nil
		},
	}
}

var _ = Describe("A cap on a move's launches", func() {
	offering := func(capacityType string, price float64) cloudprovider.Offering {
		return cloudprovider.Offering{Available: true, Compatible: true, Price: price,
			Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: capacityType, corev1.LabelTopologyZone: "test-zone-1"})}
	}
	instanceType := func(name string, offerings ...cloudprovider.Offering) *cloudprovider.InstanceType {
		return fake.NewInstanceType(name, fake.WithOfferings(offerings...),
			fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourcePods: resource.MustParse("100")}))
	}
	var node *corev1.Node
	// setUp makes one on-demand node of type "current" at 1.00/h holding one pod, in a NodePool that allows spot and
	// on-demand. Its own type has no offering left, so it can only be replaced by others.
	setUp := func(others ...*cloudprovider.InstanceType) {
		gone := offering(v1.CapacityTypeOnDemand, 1.0)
		gone.Available = false
		current := instanceType("current", gone)
		cloudProvider.InstanceTypes = append([]*cloudprovider.InstanceType{current}, others...)
		nodePool := test.NodePool()
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "100%"}}
		nodePool.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{
			Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeSpot, v1.CapacityTypeOnDemand},
		}}
		ExpectApplied(ctx, env.Client, nodePool)
		_, nodes := nodesOf(nodePool, 1, func(int) []*corev1.Pod { return []*corev1.Pod{test.Pod()} })
		node = nodes[0]
	}
	plan := func() []*planner.Move {
		p, err := newPass(planner.NewMemory()).Generate(ctx, cappedReplacement(), nil)
		Expect(err).ToNot(HaveOccurred())
		return p.Moves()
	}
	launchOf := func(m *planner.Move) *pscheduling.NodeClaim {
		Expect(m.Launches()).To(HaveLen(1))
		return m.Launches()[0].NodeClaim
	}

	It("launches spot when only spot offerings are within the cap", func() {
		setUp(instanceType("mixed", offering(v1.CapacityTypeSpot, 0.4), offering(v1.CapacityTypeOnDemand, 1.5)))
		moves := plan()
		Expect(moves).To(HaveLen(1))
		launch := launchOf(moves[0])
		Expect(launch.Requirements.Get(v1.CapacityTypeLabelKey).Values()).To(ConsistOf(v1.CapacityTypeSpot))
		Expect(planner.MaxLaunchPrice(launch)).To(BeNumerically("~", 0.4))
		Expect(check(moves[0], planner.CheckLaunchPrice).Run(ctx, reader(nil), moves[0])).To(Succeed())
	})
	It("keeps every capacity type when every offering is within the cap", func() {
		setUp(instanceType("cheap", offering(v1.CapacityTypeSpot, 0.3), offering(v1.CapacityTypeOnDemand, 0.9)))
		moves := plan()
		Expect(moves).To(HaveLen(1))
		launch := launchOf(moves[0])
		Expect(launch.Requirements.Get(v1.CapacityTypeLabelKey).Values()).To(ConsistOf(v1.CapacityTypeSpot, v1.CapacityTypeOnDemand))
		Expect(planner.MaxLaunchPrice(launch)).To(BeNumerically("~", 0.9))
	})
	It("launches within the cap when one type fits on every capacity type and another only on spot", func() {
		// Round 6's review: "within" is on-demand only at 1.05; "mixed" is 0.40 on spot and 1.50 on-demand.
		setUp(instanceType("within", offering(v1.CapacityTypeOnDemand, 1.05)),
			instanceType("mixed", offering(v1.CapacityTypeSpot, 0.4), offering(v1.CapacityTypeOnDemand, 1.5)))
		moves := plan()
		Expect(moves).To(HaveLen(1))
		launch := launchOf(moves[0])
		Expect(planner.MaxLaunchPrice(launch)).To(BeNumerically("~", 1.05))
		Expect(lo.Map(launch.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })).To(ConsistOf("within"))

		// The check before step 1 checks the cap again.
		launch.InstanceTypeOptions[0].Offerings[0].Price = 1.2
		err := check(moves[0], planner.CheckLaunchPrice).Run(ctx, reader(nil), moves[0])
		Expect(planner.IsFailure(err)).To(BeTrue())
	})
	It("refuses the move, and says why, when no offering is within the cap", func() {
		setUp(instanceType("dear", offering(v1.CapacityTypeSpot, 1.2), offering(v1.CapacityTypeOnDemand, 1.5)))
		Expect(plan()).To(BeEmpty())
		blocked := lo.Filter(recorder.Events(), func(e events.Event, _ int) bool {
			return e.Reason == events.DisruptionBlocked && e.InvolvedObject.(client.Object).GetName() == node.Name
		})
		Expect(blocked).To(HaveLen(1))
		Expect(blocked[0].Message).To(ContainSubstring("Can't launch a replacement for at most $1.1/h"))
	})
})
