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

package disruption

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
)

// fixedGenerator is a generator with given priority bits, for moves built by hand.
type fixedGenerator struct{ priority Priority }

func (fixedGenerator) Reason() v1.DisruptionReason { return v1.DisruptionReasonDrifted }
func (fixedGenerator) Class() string               { return EventualDisruptionClass }
func (fixedGenerator) ConsolidationType() string   { return "" }
func (g fixedGenerator) Priority() Priority        { return g.priority }
func (fixedGenerator) Delay() time.Duration        { return 0 }

var _ = Describe("skipGeneration", func() {
	var poolA, poolB *v1.NodePool
	price := 1.0
	initialized := func(c *Candidate) *Candidate {
		c.Node.Labels[v1.NodeInitializedLabelKey] = "true"
		return c
	}
	candidate := func(name string, np *v1.NodePool, p float64) *Candidate {
		return initialized(makeCandidate(name, np, makeInstanceType(fmt.Sprintf("it-%v", p), p), nil))
	}
	move := func(gen Generator, sources ...*Candidate) *Move {
		return NewMove(gen, []Check{NotRechecked("test")}, sources, nil, pscheduling.Results{})
	}
	BeforeEach(func() {
		poolA = makeNodePool("a", v1.ConsolidationPolicyWhenEmptyOrUnderutilized)
		poolB = makeNodePool("b", v1.ConsolidationPolicyWhenEmptyOrUnderutilized)
	})

	It("skips when higher-priority moves need every candidate NodePool's budget left", func() {
		single := &SingleNodeConsolidation{}
		drift := fixedGenerator{priority: PriorityDrift}
		plan := []*Move{move(drift, candidate("d1", poolA, price)), move(drift, candidate("d2", poolB, price))}
		candidates := []*Candidate{candidate("c1", poolA, price), candidate("c2", poolB, price)}
		Expect(skipGeneration(single, plan, map[string]int{"a": 1, "b": 1}, candidates)).To(BeTrue())
	})
	It("doesn't skip while one candidate NodePool has budget left", func() {
		single := &SingleNodeConsolidation{}
		drift := fixedGenerator{priority: PriorityDrift}
		plan := []*Move{move(drift, candidate("d1", poolA, price))}
		candidates := []*Candidate{candidate("c1", poolA, price), candidate("c2", poolB, price)}
		Expect(skipGeneration(single, plan, map[string]int{"a": 1, "b": 1}, candidates)).To(BeFalse())
	})
	It("ignores NodePools the method has no candidates in", func() {
		single := &SingleNodeConsolidation{}
		drift := fixedGenerator{priority: PriorityDrift}
		plan := []*Move{move(drift, candidate("d1", poolA, price))}
		Expect(skipGeneration(single, plan, map[string]int{"a": 1, "b": 5}, []*Candidate{candidate("c1", poolA, price)})).To(BeTrue())
	})
	It("doesn't count moves with equal priority and savings that don't exceed what the method's moves could save", func() {
		// An emptiness move saves one node's price; a single-node move could save as much, and score breaks that
		// tie only once the round scores the plan.
		single := &SingleNodeConsolidation{}
		plan := []*Move{move(&Emptiness{}, candidate("e1", poolA, price))}
		Expect(skipGeneration(single, plan, map[string]int{"a": 1}, []*Candidate{candidate("c1", poolA, price)})).To(BeFalse())
	})
	It("counts moves with equal priority that save more than any of the method's moves could", func() {
		// A two-node move saves more than any single-node move over these candidates.
		single := &SingleNodeConsolidation{}
		plan := []*Move{move(&MultiNodeConsolidation{}, candidate("m1", poolA, price), candidate("m2", poolA, price))}
		Expect(skipGeneration(single, plan, map[string]int{"a": 2}, []*Candidate{candidate("c1", poolA, price)})).To(BeTrue())
		// For multi-node consolidation, which could delete both candidates, the bound is their sum: equal, not more.
		multi := &MultiNodeConsolidation{}
		Expect(skipGeneration(multi, plan, map[string]int{"a": 2}, []*Candidate{candidate("c1", poolA, price), candidate("c2", poolA, price)})).To(BeFalse())
	})
	It("doesn't count moves with lower priority", func() {
		drift := &Drift{}
		plan := []*Move{move(&Emptiness{}, candidate("e1", poolA, 10*price))}
		Expect(skipGeneration(drift, plan, map[string]int{"a": 1}, []*Candidate{candidate("c1", poolA, price)})).To(BeFalse())
	})
	It("doesn't skip when a candidate is not initialized, since its moves could need no budget", func() {
		single := &SingleNodeConsolidation{}
		drift := fixedGenerator{priority: PriorityDrift}
		plan := []*Move{move(drift, candidate("d1", poolA, price))}
		uninitialized := makeCandidate("c2", poolA, makeInstanceType("it", price), nil)
		uninitialized.NodeClaim = &v1.NodeClaim{}
		uninitialized.Node.Labels[v1.NodeRegisteredLabelKey] = "true"
		Expect(uninitialized.Initialized()).To(BeFalse())
		Expect(skipGeneration(single, plan, map[string]int{"a": 1}, []*Candidate{candidate("c1", poolA, price), uninitialized})).To(BeFalse())
	})
	It("doesn't skip methods that don't bound their moves, or with no plan or no candidates", func() {
		drift := fixedGenerator{priority: PriorityRepair}
		plan := []*Move{move(drift, candidate("d1", poolA, price))}
		candidates := []*Candidate{candidate("c1", poolA, price)}
		Expect(skipGeneration(&Drift{}, plan, map[string]int{"a": 1}, candidates)).To(BeFalse())
		Expect(skipGeneration(&SingleNodeConsolidation{}, nil, map[string]int{"a": 0}, candidates)).To(BeFalse())
		Expect(skipGeneration(&SingleNodeConsolidation{}, plan, map[string]int{"a": 1}, nil)).To(BeFalse())
	})
	It("counts moves with equal priority that place pending pods, which the method's moves don't", func() {
		single := &SingleNodeConsolidation{}
		pending := &corev1.Pod{}
		pending.UID = "pending"
		joint := move(&Joint{}, candidate("j1", poolA, 0))
		joint.Actions = append(joint.Actions, Action{Kind: BindPod, Pod: pending, Node: NewNodeName(0), Pending: true})
		Expect(joint.PlacesPendingPods()).To(BeTrue())
		Expect(skipGeneration(single, []*Move{joint}, map[string]int{"a": 1}, []*Candidate{candidate("c1", poolA, 10*price)})).To(BeTrue())
	})
})
