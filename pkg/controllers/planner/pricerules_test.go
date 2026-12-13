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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// pricedMethod replaces each candidate with what the simulation launches, held to the price rule opt.
func pricedMethod(facts planner.Facts, opt func(c *planner.Candidate) planner.MoveOption) *testMethod {
	return &testMethod{
		facts: facts,
		generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			for _, c := range cs {
				sim, err := p.Simulate(ctx, []*planner.Candidate{c})
				if err != nil {
					return err
				}
				if sim.AllPlaced() {
					p.Add(ctx, sim.Move(opt(c)))
				}
			}
			return nil
		},
	}
}

var deprecationFacts = planner.Facts{Reason: "Deprecated", BudgetReason: v1.DisruptionReasonDrifted, Class: planner.Eventual}

// consolidationFacts are a consolidation method's, re-checking prices before step 1 if recheck (S10's choice).
func consolidationFacts(recheck bool) planner.Facts {
	return planner.Facts{Reason: v1.DisruptionReasonUnderutilized, Class: planner.Graceful, Priority: planner.PriorityCost, RecheckPrices: recheck}
}

func capPercent(percent int) func(*planner.Candidate) planner.MoveOption {
	return func(*planner.Candidate) planner.MoveOption { return planner.CapLaunchesPercent(percent) }
}

func cheaper(*planner.Candidate) planner.MoveOption { return planner.LaunchCheaper() }

var _ = Describe("A move's price rule", func() {
	const zone = "test-zone-1"
	offering := func(capacityType string, price float64) cloudprovider.Offering {
		return cloudprovider.Offering{Available: true, Compatible: true, Price: price,
			Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: capacityType, corev1.LabelTopologyZone: zone})}
	}
	instanceType := func(name string, offerings ...cloudprovider.Offering) *cloudprovider.InstanceType {
		return fake.NewInstanceType(name, fake.WithOfferings(offerings...),
			fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourcePods: resource.MustParse("100")}))
	}
	// setUp makes one node of the first type, of capacity type ct, holding one pod, in a NodePool that allows spot and
	// on-demand. The node's own type has no launchable offering, so only the others can replace it.
	setUp := func(ct string, current float64, others ...*cloudprovider.InstanceType) {
		GinkgoHelper()
		gone := offering(ct, current)
		gone.Available = false
		cloudProvider.InstanceTypes = append([]*cloudprovider.InstanceType{instanceType("current", gone)}, others...)
		nodePool := test.NodePool()
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "100%"}}
		nodePool.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{
			Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeSpot, v1.CapacityTypeOnDemand},
		}}
		ExpectApplied(ctx, env.Client, nodePool)
		nodesOf(nodePool, 1, func(int) []*corev1.Pod { return []*corev1.Pod{test.Pod()} })
	}
	plan := func(m planner.Method) []*planner.Move {
		GinkgoHelper()
		p, err := newPass(planner.NewMemory()).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		return p.Moves()
	}
	typesOf := func(m *planner.Move) []string {
		GinkgoHelper()
		Expect(m.Launches()).To(HaveLen(1))
		return lo.Map(m.Launches()[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
	}

	Context("a cap of 10% over the node (S1)", func() {
		It("replaces a node when the replacement costs exactly 10% more", func() {
			// 1.13 * 1.1 is 1.2429999999999999 in floating point: a float comparison refuses 1.243.
			setUp(v1.CapacityTypeOnDemand, 1.13, instanceType("within", offering(v1.CapacityTypeOnDemand, 1.243)))
			moves := plan(pricedMethod(deprecationFacts, func(c *planner.Candidate) planner.MoveOption { return planner.CapLaunches(1.1 * c.Price) }))
			Expect(moves).To(HaveLen(1))
			Expect(typesOf(moves[0])).To(ConsistOf("within"))
			Expect(check(moves[0], planner.CheckLaunchPrice).Run(ctx, reader(nil), moves[0])).To(Succeed())
		})
		It("replaces a node at exactly 10% more when the method states the cap as a percentage", func() {
			setUp(v1.CapacityTypeOnDemand, 1.13, instanceType("within", offering(v1.CapacityTypeOnDemand, 1.243)))
			moves := plan(pricedMethod(deprecationFacts, capPercent(110)))
			Expect(moves).To(HaveLen(1))
			Expect(typesOf(moves[0])).To(ConsistOf("within"))
			Expect(check(moves[0], planner.CheckLaunchPrice).Run(ctx, reader(nil), moves[0])).To(Succeed())
		})
		It("leaves the node alone when the replacement costs a millionth of a dollar more than 10% more", func() {
			setUp(v1.CapacityTypeOnDemand, 1.13, instanceType("over", offering(v1.CapacityTypeOnDemand, 1.243001)))
			Expect(plan(pricedMethod(deprecationFacts, capPercent(110)))).To(BeEmpty())
		})
		It("pins an on-demand node's replacement to spot when on-demand would cost more than 10% more", func() {
			setUp(v1.CapacityTypeOnDemand, 1, instanceType("mixed", offering(v1.CapacityTypeSpot, 0.4), offering(v1.CapacityTypeOnDemand, 1.6)))
			moves := plan(pricedMethod(deprecationFacts, capPercent(110)))
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Launches()[0].Requirements.Get(v1.CapacityTypeLabelKey).Values()).To(ConsistOf(v1.CapacityTypeSpot))
			Expect(planner.MaxLaunchPrice(moves[0].Launches()[0].NodeClaim)).To(BeNumerically("<=", 1.1))
		})
		It("replaces a spot node within 10% of its spot price", func() {
			setUp(v1.CapacityTypeSpot, 0.3, instanceType("mixed", offering(v1.CapacityTypeSpot, 0.32), offering(v1.CapacityTypeOnDemand, 1)))
			moves := plan(pricedMethod(deprecationFacts, capPercent(110)))
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Launches()[0].Requirements.Get(v1.CapacityTypeLabelKey).Values()).To(ConsistOf(v1.CapacityTypeSpot))
			Expect(planner.MaxLaunchPrice(moves[0].Launches()[0].NodeClaim)).To(BeNumerically("<=", 0.33))
		})
		It("uses an on-demand type within 10% when the other type is spot-only and dearer", func() {
			setUp(v1.CapacityTypeOnDemand, 1, instanceType("spot-only", offering(v1.CapacityTypeSpot, 1.3)),
				instanceType("within", offering(v1.CapacityTypeOnDemand, 1.05)))
			moves := plan(pricedMethod(deprecationFacts, capPercent(110)))
			Expect(moves).To(HaveLen(1))
			Expect(typesOf(moves[0])).To(ConsistOf("within"))
		})
		It("caps by what the node costs when it acts, with RecheckPrices", func() {
			setUp(v1.CapacityTypeOnDemand, 1, instanceType("within", offering(v1.CapacityTypeOnDemand, 1.05)))
			facts := deprecationFacts
			facts.RecheckPrices = true
			moves := plan(pricedMethod(facts, capPercent(110)))
			Expect(moves).To(HaveLen(1))
			Expect(check(moves[0], planner.CheckLaunchPrice).Run(ctx, reader(nil), moves[0])).To(Succeed())
			// The node now costs 0.90: 110% of it is 0.99, below the replacement's 1.05.
			cheap := offering(v1.CapacityTypeOnDemand, 0.9)
			cheap.Available = false
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("current", cheap), instanceType("within", offering(v1.CapacityTypeOnDemand, 1.05))}
			Expect(planner.IsFailure(check(moves[0], planner.CheckLaunchPrice).Run(ctx, reader(nil), moves[0]))).To(BeTrue())
		})
	})

	Context("a cheaper launch (consolidation, S10)", func() {
		It("pins a replacement that may be spot or on-demand to spot", func() {
			setUp(v1.CapacityTypeOnDemand, 1, instanceType("mixed", offering(v1.CapacityTypeSpot, 0.4), offering(v1.CapacityTypeOnDemand, 1.6)))
			moves := plan(pricedMethod(consolidationFacts(false), cheaper))
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Launches()[0].Requirements.Get(v1.CapacityTypeLabelKey).Values()).To(ConsistOf(v1.CapacityTypeSpot))
		})
		It("isn't judged again before step 1 unless the method re-checks prices", func() {
			setUp(v1.CapacityTypeOnDemand, 2, instanceType("cheap", offering(v1.CapacityTypeOnDemand, 0.5)))
			moves := plan(pricedMethod(consolidationFacts(false), cheaper))
			Expect(moves).To(HaveLen(1))
			Expect(lo.Map(moves[0].Checks(), func(c planner.Check, _ int) string { return c.Name })).ToNot(ContainElement(planner.CheckLaunchPrice))
		})
		Context("re-checking prices", func() {
			// reprice offers the node's type at current (on-demand, not launchable) and the others at prices.
			reprice := func(current float64, prices map[string]float64, ct string) {
				gone := offering(ct, current)
				gone.Available = false
				its := []*cloudprovider.InstanceType{instanceType("current", gone)}
				for _, name := range lo.Keys(prices) {
					its = append(its, instanceType(name, offering(ct, prices[name])))
				}
				cloudProvider.InstanceTypes = its
			}
			recheck := func(m *planner.Move) error {
				return check(m, planner.CheckLaunchPrice).Run(ctx, reader(nil), m)
			}
			It("drops the types that are no longer cheaper, and doesn't act when none is", func() {
				setUp(v1.CapacityTypeOnDemand, 2, instanceType("cheap", offering(v1.CapacityTypeOnDemand, 0.5)), instanceType("mid", offering(v1.CapacityTypeOnDemand, 1)))
				moves := plan(pricedMethod(consolidationFacts(true), cheaper))
				Expect(moves).To(HaveLen(1))
				Expect(typesOf(moves[0])).To(ConsistOf("cheap", "mid"))
				reprice(2, map[string]float64{"cheap": 0.5, "mid": 2.5}, v1.CapacityTypeOnDemand)
				Expect(recheck(moves[0])).To(Succeed())
				Expect(typesOf(moves[0])).To(ConsistOf("cheap"))
				reprice(0.4, map[string]float64{"cheap": 0.5, "mid": 2.5}, v1.CapacityTypeOnDemand)
				Expect(planner.IsFailure(recheck(moves[0]))).To(BeTrue(), "the node now costs less than its replacement")
			})
			Context("spot to spot", func() {
				// A spot node at 2.00/h, and 16 spot types cheaper than it (spot-00 at 0.10 up to spot-15 at 0.85):
				// the move plans the 15 cheapest.
				var move *planner.Move
				prices := map[string]float64{}
				BeforeEach(func() {
					ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{SpotToSpotConsolidation: lo.ToPtr(true)}}))
					var others []*cloudprovider.InstanceType
					for i := range 16 {
						name := fmt.Sprintf("spot-%02d", i)
						prices[name] = 0.1 + 0.05*float64(i)
						others = append(others, instanceType(name, offering(v1.CapacityTypeSpot, prices[name])))
					}
					setUp(v1.CapacityTypeSpot, 2, others...)
					moves := plan(pricedMethod(consolidationFacts(true), cheaper))
					Expect(moves).To(HaveLen(1))
					move = moves[0]
					Expect(typesOf(move)).To(HaveLen(planner.MinInstanceTypesForSpotToSpotConsolidation))
					Expect(typesOf(move)).ToNot(ContainElement("spot-15"))
				})
				spot := func(i int) string { return fmt.Sprintf("spot-%02d", i) }
				It("acts when a planned type got dearer but 15 types are still cheaper (S10 spot bug 1)", func() {
					reprice(2, lo.Assign(prices, map[string]float64{"spot-03": 3}), v1.CapacityTypeSpot)
					Expect(recheck(move)).To(Succeed())
					Expect(typesOf(move)).To(ConsistOf(spot(0), spot(1), spot(2), spot(4), spot(5), spot(6), spot(7), spot(8), spot(9), spot(10),
						spot(11), spot(12), spot(13), spot(14)), "the planned types among the 15 cheapest now")
				})
				It("doesn't launch a planned type that is no longer among the 15 cheapest (S10 spot bug 2)", func() {
					reprice(2, lo.Assign(prices, map[string]float64{"spot-15": 0.01}), v1.CapacityTypeSpot)
					Expect(recheck(move)).To(Succeed())
					Expect(typesOf(move)).To(ConsistOf(lo.Map(lo.Range(14), func(i int, _ int) string { return spot(i) })))
				})
				It("doesn't act when fewer than 15 types are cheaper now", func() {
					reprice(2, lo.Assign(prices, map[string]float64{"spot-03": 3, "spot-04": 3}), v1.CapacityTypeSpot)
					err := recheck(move)
					Expect(planner.IsFailure(err)).To(BeTrue())
					Expect(err.Error()).To(ContainSubstring("requires 15 cheaper instance type options"))
				})
				It("doesn't act when SpotToSpotConsolidation was disabled meanwhile", func() {
					ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{SpotToSpotConsolidation: lo.ToPtr(false)}}))
					Expect(planner.IsFailure(recheck(move))).To(BeTrue())
				})
			})
		})
	})

	It("compares prices in whole millionths of a dollar", func() {
		Expect(planner.PriceOf(0.1) + planner.PriceOf(0.2)).To(Equal(planner.PriceOf(0.3)))
		Expect(planner.PriceOf(1.1 * 1.13)).To(Equal(planner.PriceOf(1.243)))
		Expect(planner.PriceOf(1.13).Dollars()).To(Equal(1.13))
	})
})
