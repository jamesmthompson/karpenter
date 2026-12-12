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
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// generationLog records, in order, when each method's Generate started and ended in the passes it watches.
type generationLog struct {
	mu     sync.Mutex
	events []string
}

func (l *generationLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

// take returns the events recorded since the last take.
func (l *generationLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.events
	l.events = nil
	return out
}

// loggedMethod is a method whose Generate calls are recorded in a generationLog, under the method's type name.
type loggedMethod struct {
	planner.Method
	log  *generationLog
	name string
}

func (m *loggedMethod) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	m.log.add("start:" + m.name)
	defer m.log.add("end:" + m.name)
	return m.Method.Generate(ctx, p, candidates)
}

// loggedRounds wraps each of the rounds' methods in a loggedMethod writing to log.
func loggedRounds(r planner.Rounds, log *generationLog) planner.Rounds {
	wrap := func(ms []planner.Method) []planner.Method {
		return lo.Map(ms, func(m planner.Method, _ int) planner.Method {
			return &loggedMethod{Method: m, log: log, name: strings.TrimPrefix(fmt.Sprintf("%T", m), "*disruption.")}
		})
	}
	return planner.Rounds{First: wrap(r.First), Second: wrap(r.Second)}
}

// slowSearch is a consolidation search over more items than a pass's time budget covers: the time budget stops it in
// every pass, and every pass resumes it where the last one stopped.
type slowSearch struct{}

// item is an item of slowSearch's search, named by itself.
type item string

func (i item) Key() string { return string(i) }

func (slowSearch) Facts() planner.Facts {
	return planner.Facts{Reason: v1.DisruptionReasonUnderutilized, Class: planner.Graceful, Search: true, Metric: "slow"}
}
func (slowSearch) ShouldDisrupt(context.Context, *planner.Candidate) (bool, string) { return true, "" }
func (slowSearch) Generate(_ context.Context, p *planner.Plan, _ []*planner.Candidate) error {
	items := lo.Times(1000, func(i int) item { return item(fmt.Sprint(i)) })
	for range planner.Each(p, items) {
	}
	return nil
}

var _ = Describe("Generation order", func() {
	var nodePool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node

	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes = test.NodeClaimsAndNodes(3, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
	})
	// pin binds a pod to each node that must stay there, so no node is empty and none can be consolidated.
	pin := func(nodes ...*corev1.Node) {
		for _, n := range nodes {
			n.Labels[corev1.LabelHostname] = n.Name
			pod := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownerReferences()},
				NodeSelector:         map[string]string{corev1.LabelHostname: n.Name},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}})
			ExpectApplied(ctx, env.Client, n, pod)
			ExpectManualBinding(ctx, env.Client, pod, n)
		}
	}

	It("runs the methods without a budget first, then emptiness, then the other budgeted methods (at once, or in order when serial)", Label("P2.17"), func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
		// The first node is drifted and empty, so drift finds a move; the others can't be consolidated, so the budget
		// leaves the consolidation methods room to generate in both passes.
		nodeClaims[0].StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		ExpectApplied(ctx, env.Client, nodePool)
		for i := range nodes {
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		pin(nodes[1:]...)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		log := &generationLog{}
		rounds := loggedRounds(newRounds(disruption.WithDelay(0)), log)
		first := []string{"start:Repair", "end:Repair", "start:StaticDrift", "end:StaticDrift", "start:Drift", "end:Drift", "start:Emptiness", "end:Emptiness"}
		second := []string{"start:MultiNodeConsolidation", "end:MultiNodeConsolidation", "start:SingleNodeConsolidation", "end:SingleNodeConsolidation",
			"start:PairConsolidation", "end:PairConsolidation"}

		// By default the second round's methods generate at once, after the first round's.
		res, err := planner.NewPass(disruptionController.Executor().Reader(), recorder, planner.NewMemory()).
			Run(ctx, disruptionController.Executor(), rounds, planner.DefaultOptions())
		Expect(err).ToNot(HaveOccurred())
		events := log.take()
		Expect(events).To(HaveLen(len(first) + len(second)))
		Expect(events[:len(first)]).To(Equal(first))
		Expect(events[len(first):]).To(ConsistOf(second))
		// Drift finding a move didn't stop the others.
		Expect(res.Started).To(HaveLen(1))
		Expect(res.Started[0].Facts.Reason).To(Equal(v1.DisruptionReasonDrifted))

		// Serial, they generate one after the other, in order.
		opts := planner.DefaultOptions()
		opts.ParallelGeneration = false
		_, err = planner.NewPass(disruptionController.Executor().Reader(), recorder, planner.NewMemory()).
			Run(ctx, disruptionController.Executor(), rounds, opts)
		Expect(err).ToNot(HaveOccurred())
		Expect(log.take()).To(Equal(append(first, second...)))
	})
	It("runs the methods the last pass's budget stopped or didn't reach right after emptiness", Label("P2.17", "P6.9"), func() {
		ExpectApplied(ctx, env.Client, nodePool)
		for i := range nodes[:2] {
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		// nodes[0] has a pod that must stay on it, so it ranks first (one pod) and can't be consolidated; nodes[1]'s two
		// pods fit on nodes[0].
		pin(nodes[0])
		movable := test.Pods(2, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownerReferences()},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}})
		for _, p := range movable {
			ExpectApplied(ctx, env.Client, p)
			ExpectManualBinding(ctx, env.Client, p, nodes[1])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes[:2], nodeClaims[:2])
		log := &generationLog{}
		started := func(events []string) []string {
			return lo.FilterMap(events, func(e string, _ int) (string, bool) { return strings.CutPrefix(e, "start:") })
		}

		// Stopped: the time budget stops single-node consolidation at nodes[1], after nodes[0], which it can't
		// consolidate. The next pass runs it, from nodes[1], which it deletes.
		single := &loggedMethod{Method: plannerMethod[*disruption.SingleNodeConsolidation](), log: log, name: "SingleNodeConsolidation"}
		memory := planner.NewMemory()
		ps := budgetedPass(4*time.Second, memory)
		p, err := ps.Generate(ctx, single, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.StoppedIn()).To(Equal([]string{"single"}))
		Expect(p.Moves()).To(BeEmpty())
		log.take()
		res, err := budgetedPass(time.Hour, memory).Run(ctx, disruptionController.Executor(), planner.Rounds{Second: []planner.Method{single}}, planner.DefaultOptions())
		Expect(err).ToNot(HaveOccurred())
		Expect(started(log.take())).To(Equal([]string{"SingleNodeConsolidation"}))
		Expect(res.Started).To(HaveLen(1))
		Expect(sourceNames(res.Started[0])).To(ConsistOf(nodes[1].Name))

		// Not reached: the time budget is spent before the second round. The next pass runs each of its methods right
		// after emptiness.
		rounds := loggedRounds(newRounds(disruption.WithDelay(0)), log)
		memory = planner.NewMemory()
		ps = budgetedPass(2*time.Second, memory)
		_, err = ps.Run(ctx, disruptionController.Executor(), rounds, planner.DefaultOptions())
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.NotReached()).To(ContainElements("multi", "single", "pair"))
		Expect(started(log.take())).ToNot(ContainElements("MultiNodeConsolidation", "SingleNodeConsolidation", "PairConsolidation"))
		_, err = budgetedPass(time.Hour, memory).Run(ctx, disruptionController.Executor(), rounds, planner.DefaultOptions())
		Expect(err).ToNot(HaveOccurred())
		events := log.take()
		emptiness := lo.IndexOf(events, "end:Emptiness")
		Expect(emptiness).ToNot(Equal(-1))
		Expect(started(events[emptiness:])).To(ContainElements("MultiNodeConsolidation", "SingleNodeConsolidation", "PairConsolidation"))

		// Serial: the slow search spends every pass's time budget, so single-node consolidation, after it, isn't
		// reached. The next pass runs single-node consolidation right after emptiness, before the slow search.
		serial := planner.DefaultOptions()
		serial.ParallelGeneration = false
		slow := &loggedMethod{Method: slowSearch{}, log: log, name: "slowSearch"}
		serialRounds := planner.Rounds{First: []planner.Method{plannerMethod[*disruption.Emptiness]()}, Second: []planner.Method{slow, single}}
		memory = planner.NewMemory()
		ps = budgetedPass(8*time.Second, memory)
		_, err = ps.Run(ctx, disruptionController.Executor(), serialRounds, serial)
		Expect(err).ToNot(HaveOccurred())
		Expect(ps.StoppedIn()).To(Equal([]string{"slow"}))
		Expect(ps.NotReached()).To(Equal([]string{"single"}))
		log.take()
		ps = budgetedPass(8*time.Second, memory)
		_, err = ps.Run(ctx, disruptionController.Executor(), serialRounds, serial)
		Expect(err).ToNot(HaveOccurred())
		Expect(started(log.take())).To(ContainElement("SingleNodeConsolidation"))
	})
})
