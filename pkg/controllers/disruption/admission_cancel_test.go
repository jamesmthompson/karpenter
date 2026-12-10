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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Admission", func() {
	It("returns when the context of a move awaiting admission is cancelled, and leaves it holding nothing", Label("P6.10"), func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "100%"}}}}})
		ExpectApplied(ctx, env.Client, nodePool)
		nc, n := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
		ExpectApplied(ctx, env.Client, nc, n)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{n}, []*v1.NodeClaim{nc})

		checks := disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, nil)
		drift := disruption.NewDrift(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		// Two deletes of the same node: the second can't be admitted while the first executes.
		del := func() *disruption.Move {
			return checks.NewMove(drift, nil, nil, []*disruption.Candidate{{StateNode: ExpectStateNodeExists(cluster, n), NodePool: nodePool}},
				nil, pscheduling.Results{}, "")
		}
		executor := disruption.NewExecutor(checks)
		first, second := del(), del()
		Expect(executor.Admit(ctx, first)).To(Succeed())

		executor.Await(second)
		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- executor.Admit(waitCtx, second) }()
		Consistently(done, 200*time.Millisecond).ShouldNot(Receive())

		cancel()
		var err error
		Eventually(done, time.Second).Should(Receive(&err))
		Expect(err).To(MatchError(context.Canceled))
		Expect(executor.Awaiting(second)).To(BeFalse())

		// It wasn't admitted: once the first move is released, the same move is admitted.
		executor.Release(first)
		Expect(executor.Admit(ctx, second)).To(Succeed())
		executor.Release(second)
	})
})
