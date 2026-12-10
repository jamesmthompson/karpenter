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
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// checkedMethod is a method whose every move is checked for the checks its actions require. The suite's controllers
// install their methods through it (newController), so every spec that generates moves checks every method's moves;
// the suite's AfterEach fails a spec in which one lacked a check.
type checkedMethod struct{ disruption.Method }

var lackingChecks struct {
	sync.Mutex
	moves []string
}

func (m checkedMethod) Generate(ctx context.Context, budgets disruption.BudgetsLeft, candidates ...*disruption.Candidate) ([]*disruption.Move, error) {
	moves, err := m.Method.Generate(ctx, budgets, candidates...)
	for _, mv := range moves {
		if missing := disruption.MissingChecks(mv); len(missing) > 0 {
			lackingChecks.Lock()
			lackingChecks.moves = append(lackingChecks.moves, fmt.Sprintf("%s lacks %v", mv, missing))
			lackingChecks.Unlock()
		}
	}
	return moves, err
}

// checkedMethods wraps each method in checkedMethod.
func checkedMethods(methods []disruption.Method) []disruption.Method {
	return lo.Map(methods, func(m disruption.Method, _ int) disruption.Method { return checkedMethod{m} })
}

// expectNoMoveLackedChecks fails the spec if a move a checkedMethod generated lacked a check its actions require.
func expectNoMoveLackedChecks() {
	lackingChecks.Lock()
	defer lackingChecks.Unlock()
	lacking := lackingChecks.moves
	lackingChecks.moves = nil
	Expect(lacking).To(BeEmpty(), "moves that lack checks their actions require")
}

var _ = Describe("The checks a move's actions require", func() {
	var nodePool *v1.NodePool
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	var checks disruption.Checks
	var drift *disruption.Drift
	BeforeEach(func() {
		nodePool = backoffNodePool()
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID(), Allocatable: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100"),
			}},
		})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
		checks = disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost)
		drift = disruption.NewDrift(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
	})
	candidate := func() *disruption.Candidate {
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider,
			func(context.Context, *disruption.Candidate) bool { return true }, disruption.EventualDisruptionClass, queue)
		Expect(err).ToNot(HaveOccurred())
		Expect(candidates).To(HaveLen(1))
		return candidates[0]
	}
	names := func(m *disruption.Move) []string {
		return lo.Map(m.Predicate, func(c disruption.Check, _ int) string { return c.Name })
	}
	replacement := func() []*disruption.Replacement {
		return []*disruption.Replacement{{NodeClaim: &pscheduling.NodeClaim{NodeClaimTemplate: *pscheduling.NewNodeClaimTemplate(nodePool)}}}
	}

	It("follow from what the move does, with the method's own checks after the cheap ones", func() {
		empty := checks.NewMove(drift, drift.ShouldDisrupt, []disruption.Check{drift.Backoff()}, []*disruption.Candidate{candidate()}, nil, pscheduling.Results{}, "")
		Expect(names(empty)).To(Equal([]string{disruption.CheckSources, disruption.CheckBudget, disruption.CheckBackoff, disruption.CheckEmpty}))

		bindPodTo(node, nil)
		replace := checks.NewMove(drift, drift.ShouldDisrupt, []disruption.Check{drift.Backoff()}, []*disruption.Candidate{candidate()}, replacement(), pscheduling.Results{}, "")
		Expect(names(replace)).To(Equal([]string{disruption.CheckSources, disruption.CheckBudget, disruption.CheckLimits, disruption.CheckBackoff,
			disruption.CheckEmpty, disruption.CheckDestinations}))
		Expect(disruption.MissingChecks(replace)).To(BeEmpty())

		terminateFirst := checks.NewMove(drift, drift.ShouldDisrupt, nil, []*disruption.Candidate{candidate()}, nil, pscheduling.Results{}, disruption.TerminateFirstNoReservedCapacity)
		Expect(names(terminateFirst)).To(Equal([]string{disruption.CheckSources, disruption.CheckBudget, disruption.CheckEmpty, disruption.CheckDestinations}))

		reboot := checks.NewRebootMove(drift, drift.ShouldDisrupt, nil, candidate())
		Expect(names(reboot)).To(Equal([]string{disruption.CheckSources, disruption.CheckBudget}))
	})
	It("add the balanced check to a move that moves pods to save cost", func() {
		bindPodTo(node, nil)
		consolidation := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		m := checks.NewMove(consolidation, nil, nil, []*disruption.Candidate{candidate()}, nil, pscheduling.Results{}, "")
		// It deletes without a replacement, so it drains its source itself: the empty check replaces the pods check.
		Expect(names(m)).To(Equal([]string{disruption.CheckSources, disruption.CheckBudget, disruption.CheckEmpty, disruption.CheckDestinations, disruption.CheckBalanced}))
	})
	It("can't be declared again, or left out, by the method", Label("P3.18"), func() {
		Expect(func() {
			checks.NewMove(drift, drift.ShouldDisrupt, []disruption.Check{checks.Budget()}, []*disruption.Candidate{candidate()}, nil, pscheduling.Results{}, "")
		}).To(Panic())
	})
	It("keep the executor from running a move that lacks one", Label("P3.18"), func() {
		bindPodTo(node, nil)
		m := disruption.NewHandBuiltMove(drift, []disruption.Check{checks.Sources(drift.ShouldDisrupt), checks.Budget()}, []*disruption.Candidate{candidate()}, nil, pscheduling.Results{})
		Expect(disruption.MissingChecks(m)).To(ConsistOf(disruption.CheckDestinations, disruption.CheckEmpty))
		out := executeMoves(m)
		Expect(out.Started).To(BeEmpty())
		Expect(out.Failed).To(HaveKey(m))
		node = ExpectExists(ctx, env.Client, node)
		Expect(lo.ContainsBy(node.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) })).To(BeFalse())
	})
})
