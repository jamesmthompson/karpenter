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
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

const groupLabel = "test.karpenter.sh/group"

// A counted rule is one value the framework applies at planning, before step 1 and at admission. These specs register
// a test rule (at most limit nodes of a group marked for deletion at a time) and check that it holds in all three
// places, the way the disruption budget does, with nothing in the method.
var _ = Describe("A counted rule", func() {
	var nodes []*corev1.Node
	var exec *planner.Executor

	BeforeEach(func() {
		_, nodeClaims, ns := emptyNodes(3)
		for i := range ns {
			nodeClaims[i].Labels[groupLabel] = "a"
			ns[i].Labels[groupLabel] = "a"
			ExpectApplied(ctx, env.Client, nodeClaims[i], ns[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, ns, nodeClaims)
		nodes = ns
		exec = newExecutor()
	})

	It("limits what a plan takes, as the budget does, and a refusal isn't finding nothing", func() {
		DeferCleanup(planner.WithGroupCap(groupLabel, 1))
		mem := planner.NewMemory()
		m := &testMethod{facts: emptyFacts(), generate: deleteEach(nil)}
		m.facts.Search = true
		p, err := planner.NewPass(exec.Reader(), recorder, mem).Generate(ctx, m, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(p.Moves()).To(HaveLen(1))
		Expect(mem.FoundNothing(m, cluster.ConsolidationState())).To(BeFalse())
	})

	It("runs its check before step 1, reading the cluster afresh", func() {
		moves := emptinessMoves(exec)
		Expect(moves).To(HaveLen(3))
		DeferCleanup(planner.WithGroupCap(groupLabel, 1))
		// Another node of the group is being deleted for a reason Karpenter doesn't control: it counts, and the move
		// stops.
		move, other := moves[0], lo.Filter(nodes, func(n *corev1.Node, _ int) bool { return n.Name != moves[0].Sources()[0].Name() })[0]
		cluster.MarkForDeletion(ExpectStateNodeExists(cluster, other).ProviderID())
		out := exec.Execute(ctx, []*planner.Move{move})
		Expect(out.Started).To(BeEmpty())
		for _, err := range out.Stopped {
			Expect(planner.StoppedBy(err)).To(Equal(planner.CheckGroup))
		}
		Expect(out.Stopped).To(HaveLen(1))
	})

	It("admits as many moves at once as it has left, and its check stops the rest", func() {
		moves := emptinessMoves(exec)
		Expect(moves).To(HaveLen(3))
		DeferCleanup(planner.WithGroupCap(groupLabel, 2))
		var arrived atomic.Int32
		for _, m := range moves {
			withCheck(m, planner.Check{Name: "together", Steps: []planner.Step{planner.Step1},
				Run: func(context.Context, *planner.Reader, *planner.Move) error {
					arrived.Add(1)
					for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline) && arrived.Load() < 3; time.Sleep(10 * time.Millisecond) {
					}
					return nil
				}})
		}
		out := exec.Execute(ctx, moves)
		Expect(out.Started).To(HaveLen(2))
		Expect(out.Stopped).To(HaveLen(1))
		for _, err := range out.Stopped {
			Expect(planner.StoppedBy(err)).To(Equal(planner.CheckGroup))
		}
	})
})
