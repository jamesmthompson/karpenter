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
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// simulated runs a method that simulates its first candidate (by name, if given) and adds the simulation's move.
func simulated(facts planner.Facts, name string, opts ...planner.MoveOption) (*planner.Simulation, *planner.Move) {
	var sim *planner.Simulation
	var move *planner.Move
	m := &testMethod{facts: facts, generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
		c, ok := lo.Find(cs, func(c *planner.Candidate) bool { return name == "" || c.Name() == name })
		Expect(ok).To(BeTrue())
		var err error
		if sim, err = p.Simulate(ctx, []*planner.Candidate{c}); err != nil {
			return err
		}
		if sim.AllPlaced() {
			move = sim.Move(opts...)
			Expect(p.Add(ctx, move)).To(BeTrue())
		}
		return nil
	}}
	_, err := newPass(planner.NewMemory()).Generate(ctx, m, nil)
	Expect(err).ToNot(HaveOccurred())
	return sim, move
}

func check(m *planner.Move, name string) planner.Check {
	c, ok := lo.Find(m.Checks(), func(c planner.Check) bool { return c.Name == name })
	Expect(ok).To(BeTrue(), name)
	return c
}

var _ = Describe("Simulate", func() {
	var nodePool *v1.NodePool
	var cpu resource.Quantity
	BeforeEach(func() {
		nodePool = test.NodePool()
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "100%"}}
		ExpectApplied(ctx, env.Client, nodePool)
		// A pod of this size fits once on a node.
		allocatable := cloudProvider.InstanceTypes[0].Allocatable()
		cpu = *resource.NewMilliQuantity(allocatable.Cpu().MilliValue()*6/10, resource.DecimalSI)
	})
	bigPod := func() *corev1.Pod {
		return test.Pod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: cpu}}})
	}

	It("moves a node's pods onto another node, and its destinations check replays that and claims the node", func() {
		_, nodes := nodesOf(nodePool, 2, func(i int) []*corev1.Pod { return lo.Ternary(i == 0, []*corev1.Pod{test.Pod()}, nil) })
		facts := planner.Facts{Reason: v1.DisruptionReasonDrifted, Class: planner.Eventual}
		sim, move := simulated(facts, nodes[0].Name)
		Expect(sim.AllPlaced()).To(BeTrue())
		Expect(move).ToNot(BeNil())
		Expect(move.Launches()).To(BeEmpty())
		binds := move.Of(planner.BindPod)
		Expect(binds).To(HaveLen(1))
		Expect(binds[0].Node).To(Equal(nodes[1].Spec.ProviderID))

		Expect(check(move, planner.CheckDestinations).Run(ctx, reader(nil), move)).To(Succeed())
		Expect(move.Footprint().Destinations.Has(nodes[1].Spec.ProviderID)).To(BeTrue())
	})

	It("launches what the simulation needs, and its destinations check stops a move that launches less", func() {
		_, nodes := nodesOf(nodePool, 2, func(int) []*corev1.Pod { return []*corev1.Pod{bigPod()} })
		facts := planner.Facts{Reason: v1.DisruptionReasonDrifted, Class: planner.Eventual}
		_, move := simulated(facts, nodes[0].Name)
		Expect(move).ToNot(BeNil())
		Expect(move.Launches()).To(HaveLen(1))
		Expect(move.Decision()).To(Equal(planner.ReplaceDecision))
		Expect(check(move, planner.CheckDestinations).Run(ctx, reader(nil), move)).To(Succeed())

		_, short := simulated(facts, nodes[0].Name, planner.Launching())
		Expect(short.Launches()).To(BeEmpty())
		err := check(short, planner.CheckDestinations).Run(ctx, reader(nil), short)
		Expect(planner.IsFailure(err)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("new nodes"))
	})

	It("stops a move whose destination filled up since planning", func() {
		_, nodes := nodesOf(nodePool, 2, func(i int) []*corev1.Pod { return lo.Ternary(i == 0, []*corev1.Pod{bigPod()}, nil) })
		facts := planner.Facts{Reason: v1.DisruptionReasonDrifted, Class: planner.Eventual}
		_, move := simulated(facts, nodes[0].Name, planner.Launching())
		Expect(move).ToNot(BeNil())
		Expect(move.Of(planner.BindPod)[0].Node).To(Equal(nodes[1].Spec.ProviderID))

		filler := bigPod()
		ExpectApplied(ctx, env.Client, filler)
		ExpectManualBinding(ctx, env.Client, filler, nodes[1])
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(nodes[1]))
		err := check(move, planner.CheckDestinations).Run(ctx, reader(nil), move)
		Expect(planner.IsFailure(err)).To(BeTrue())
	})

	It("doesn't place a cost move's pods on a node within its consolidateAfter", func() {
		_, nodes := nodesOf(nodePool, 2, func(i int) []*corev1.Pod { return lo.Ternary(i == 0, []*corev1.Pod{test.Pod()}, nil) })
		// Only the second node is past its consolidateAfter; the first, the source, doesn't need to be for this.
		nodePool.Spec.Disruption.ConsolidateAfter = v1.MustParseNillableDuration("1h")
		ExpectApplied(ctx, env.Client, nodePool)
		cost := planner.Facts{Reason: v1.DisruptionReasonUnderutilized, Class: planner.Graceful}
		_, move := simulated(cost, nodes[0].Name)
		Expect(move).ToNot(BeNil())
		Expect(move.Launches()).To(HaveLen(1), "the other node is within its consolidateAfter")
		Expect(move.Footprint().Destinations.Len()).To(Equal(0))
	})
})
