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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

type busyNodes map[string]bool

func (b busyNodes) Busy(key string) bool { return b[key] }

// nodesOf makes n initialized nodes of a NodePool, each running the pods made for it.
func nodesOf(np *v1.NodePool, n int, podsFor func(i int) []*corev1.Pod, nodeClaimOpts ...func(*v1.NodeClaim)) ([]*v1.NodeClaim, []*corev1.Node) {
	it := cloudProvider.InstanceTypes[0]
	offering := it.Offerings[0]
	var ncs []*v1.NodeClaim
	var nodes []*corev1.Node
	for i := range n {
		nc, node := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			v1.NodePoolLabelKey:            np.Name,
			corev1.LabelInstanceTypeStable: it.Name,
			v1.CapacityTypeLabelKey:        offering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
			corev1.LabelTopologyZone:       offering.Requirements.Get(corev1.LabelTopologyZone).Any(),
		}}, Status: v1.NodeClaimStatus{Allocatable: it.Allocatable()}})
		for _, opt := range nodeClaimOpts {
			opt(nc)
		}
		ExpectApplied(ctx, env.Client, nc, node)
		if podsFor != nil {
			for _, p := range podsFor(i) {
				ExpectApplied(ctx, env.Client, p)
				ExpectManualBinding(ctx, env.Client, p, node)
			}
		}
		ncs, nodes = append(ncs, nc), append(nodes, node)
	}
	ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, ncs)
	return ncs, nodes
}

func reader(busy planner.Busy) *planner.Reader {
	return planner.NewReader(cluster, env.Client, cloudProvider, env.Clock, busy)
}

var _ = Describe("Reader", func() {
	var nodePool *v1.NodePool
	BeforeEach(func() {
		nodePool = test.NodePool()
		ExpectApplied(ctx, env.Client, nodePool)
	})

	It("lists an initialized node as a candidate of every class, with its NodePool, price and pods", Label("P2.20"), func() {
		labels := map[string]string{"app": "a"}
		_, nodes := nodesOf(nodePool, 1, func(int) []*corev1.Pod {
			return test.Pods(2, test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: labels}})
		})
		for _, class := range []planner.Class{planner.Graceful, planner.Eventual, planner.Repair} {
			cs, err := reader(nil).Candidates(ctx, class)
			Expect(err).ToNot(HaveOccurred())
			Expect(cs).To(HaveLen(1))
			c := cs[0]
			Expect(c.Name()).To(Equal(nodes[0].Name))
			Expect(c.NodePool.Name).To(Equal(nodePool.Name))
			Expect(c.Price).To(BeNumerically(">", 0))
			Expect(c.ReschedulablePods()).To(HaveLen(2))
			Expect(c.IsEmpty()).To(BeFalse())
			Expect(c.Class()).To(Equal(class))
			Expect(c.Key()).To(Equal(nodes[0].Spec.ProviderID))
		}
	})

	It("takes a node with a do-not-disrupt pod only as an eventual candidate with a terminationGracePeriod, or a repair candidate with its pod blockers marked", Label("P2.14", "P2.20"), func() {
		blocked := func(int) []*corev1.Pod {
			return []*corev1.Pod{test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})}
		}
		nodesOf(nodePool, 1, blocked)
		for class, want := range map[planner.Class]int{planner.Graceful: 0, planner.Eventual: 0, planner.Repair: 1} {
			cs, err := reader(nil).Candidates(ctx, class)
			Expect(err).ToNot(HaveOccurred())
			Expect(cs).To(HaveLen(want), string(class))
			if want == 1 {
				Expect(cs[0].HasPodBlockers()).To(BeTrue())
			}
		}
		ExpectCleanedUp(ctx, env.Client)
		cluster.Reset()
		nodePool = test.NodePool()
		ExpectApplied(ctx, env.Client, nodePool)
		nodesOf(nodePool, 1, blocked, func(nc *v1.NodeClaim) { nc.Spec.TerminationGracePeriod = &metav1.Duration{Duration: time.Minute} })
		cs, err := reader(nil).Candidates(ctx, planner.Eventual)
		Expect(err).ToNot(HaveOccurred())
		Expect(cs).To(HaveLen(1))
	})

	It("publishes why a node isn't a candidate only when planning", Label("P2.21", "P0.7"), func() {
		nodesOf(nodePool, 1, func(int) []*corev1.Pod {
			return []*corev1.Pod{test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})}
		})
		_, err := reader(nil).Candidates(ctx, planner.Graceful)
		Expect(err).ToNot(HaveOccurred())
		Expect(recorder.Calls(events.DisruptionBlocked)).To(Equal(0))
		_, err = reader(nil).Planning(recorder).Candidates(ctx, planner.Graceful)
		Expect(err).ToNot(HaveOccurred())
		Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0))
	})

	It("takes no node whose NodePool has no instance types, and says the NodePool isn't found", Label("P2.21"), func() {
		ncs, _ := nodesOf(nodePool, 1, nil)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{}
		cs, err := reader(nil).Planning(recorder).Candidates(ctx, planner.Graceful)
		Expect(err).ToNot(HaveOccurred())
		Expect(cs).To(BeEmpty())
		Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0))
		_, err = reader(nil).Sources(ctx, []*planner.Candidate{{StateNode: cluster.NodeByNodeClaim(ncs[0].Name)}}, planner.Graceful)
		Expect(planner.IsFailure(err)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("NodePool not found"))
	})

	It("takes no node another move has or that is held back", Label("P2.19"), func() {
		_, nodes := nodesOf(nodePool, 2, nil)
		cs, err := reader(busyNodes{nodes[0].Spec.ProviderID: true}).Candidates(ctx, planner.Repair)
		Expect(err).ToNot(HaveOccurred())
		Expect(lo.Map(cs, func(c *planner.Candidate, _ int) string { return c.Name() })).To(ConsistOf(nodes[1].Name))
	})

	It("counts a NodePool's budget for a reason, from the counts cluster state keeps", Label("P3.1"), func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "20%"}}
		ExpectApplied(ctx, env.Client, nodePool)
		nodesOf(nodePool, 10, nil)
		budgets, err := reader(nil).PoolBudgets(ctx, v1.DisruptionReasonUnderutilized)
		Expect(err).ToNot(HaveOccurred())
		Expect(budgets[nodePool.Name].Allowed).To(Equal(2))
		Expect(budgets[nodePool.Name].Nodes).To(Equal(10))
		Expect(budgets[nodePool.Name].Left()).To(Equal(2))
		left, err := reader(nil).Budgets(ctx, v1.DisruptionReasonDrifted)
		Expect(err).ToNot(HaveOccurred())
		Expect(left[nodePool.Name]).To(Equal(2))
	})
})
