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
	"errors"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// gatedDelete is a drift-like method that deletes one node. Its check (at planning and before step 1) counts its runs,
// and while hold is set it closes entered, waits for hold to close, and fails: a move it made stays admitted until then.
type gatedDelete struct {
	node        string
	hold        chan struct{}
	entered     chan struct{}
	enteredOnce sync.Once
	runs        atomic.Int32
}

func (g *gatedDelete) Facts() planner.Facts {
	return planner.Facts{Reason: v1.DisruptionReasonDrifted, Class: planner.Eventual, Priority: planner.PriorityDrift,
		Checks: []planner.Check{{Name: "gate", Run: func(context.Context, *planner.Reader, *planner.Move) error {
			g.runs.Add(1)
			if g.hold == nil {
				return nil
			}
			// Shadow mode (-tags test_instrument) runs a failed check again, so the check closes entered once.
			g.enteredOnce.Do(func() { close(g.entered) })
			<-g.hold
			return planner.Fail("released")
		}}}}
}

func (g *gatedDelete) ShouldDisrupt(_ context.Context, c *planner.Candidate) (bool, string) {
	return c.Node.Name == g.node, ""
}

func (g *gatedDelete) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	for _, c := range candidates {
		if p.Allows(ctx, c) {
			p.Add(ctx, planner.Delete(c))
		}
	}
	return nil
}

var _ = Describe("Admission", func() {
	It("returns when the context of a move awaiting admission is cancelled, and leaves it holding nothing", Label("P6.10"), func() {
		// The budget allows two: the first move holds one, so a move that wrongly kept awaiting would hold the other.
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "2"}}}}})
		ExpectApplied(ctx, env.Client, nodePool)
		nodeClaims, nodes := test.NodeClaimsAndNodes(2, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
		for i := range nodes {
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)

		// Two deletes of the same node: the second can't be admitted while the first executes. A third deletes the
		// other node.
		first, second, other := &gatedDelete{node: nodes[0].Name}, &gatedDelete{node: nodes[0].Name}, &gatedDelete{node: nodes[1].Name}
		moveOf := func(m planner.Method) *planner.Move {
			GinkgoHelper()
			moves, err := generate(m)
			Expect(err).ToNot(HaveOccurred())
			Expect(moves).To(HaveLen(1))
			return moves[0]
		}
		firstMove, secondMove, otherMove := moveOf(first), moveOf(second), moveOf(other)
		planned := second.runs.Load()
		executor := disruptionController.Executor()

		// The first move is admitted, and its check holds it there.
		first.hold, first.entered = make(chan struct{}), make(chan struct{})
		firstDone := make(chan planner.Result, 1)
		go func() { firstDone <- executor.Execute(ctx, []*planner.Move{firstMove}) }()
		Eventually(first.entered, 5*time.Second).Should(BeClosed())

		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan planner.Result, 1)
		go func() { done <- executor.Execute(waitCtx, []*planner.Move{secondMove}) }()
		Consistently(done, 200*time.Millisecond).ShouldNot(Receive())

		cancel()
		var out planner.Result
		Eventually(done, time.Second).Should(Receive(&out))
		Expect(out.Failed).To(HaveKey(secondMove))
		Expect(errors.Is(out.Failed[secondMove], context.Canceled)).To(BeTrue(), "%v", out.Failed[secondMove])
		Expect(second.runs.Load()).To(Equal(planned), "it ran its check while it waited")

		// It holds nothing: the move after it gets the budget left beside the first move's, at once.
		otherDone := make(chan planner.Result, 1)
		go func() { otherDone <- executor.Execute(ctx, []*planner.Move{otherMove}) }()
		Eventually(otherDone, 5*time.Second).Should(Receive(&out))
		Expect(out.Started).To(ConsistOf(otherMove))

		// It wasn't admitted: once the first move is released, the same move is admitted and runs its checks. The first
		// move's stop yields its node to the next pass, so the sources check, which runs first, stops it.
		close(first.hold)
		Eventually(firstDone, 5*time.Second).Should(Receive(&out))
		Expect(out.Stopped).To(HaveKey(firstMove))
		out = executor.Execute(ctx, []*planner.Move{secondMove})
		Expect(out.Failed).To(BeEmpty())
		Expect(out.Stopped).To(HaveKey(secondMove))
		Expect(planner.StoppedBy(out.Stopped[secondMove])).To(Equal(planner.CheckSources), "%v", out.Stopped[secondMove])
	})
})
