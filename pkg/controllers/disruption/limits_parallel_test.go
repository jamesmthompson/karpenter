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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// Two moves that launch in the same NodePool run one after the other (Footprint.SharesLimits), but cluster state
// counts the first one's new NodeClaim only once its informer delivers it. The executor counts it until then, so the
// second move's limits check sees it, as it would if the moves ran in separate passes.
var _ = Describe("NodePool limits across parallel moves", func() {
	var it *cloudprovider.InstanceType
	var nodePool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	var replace func(n *corev1.Node) *planner.Move
	BeforeEach(func() {
		var ok bool
		it, ok = lo.Find(cloudProvider.InstanceTypes, func(it *cloudprovider.InstanceType) bool {
			return it.Capacity.Cpu().Cmp(resource.MustParse("2")) >= 0
		})
		Expect(ok).To(BeTrue())
		// A 4-cpu node and two 1-cpu nodes use the NodePool's whole limit of 6 cpu. Each move replaces a 1-cpu node with
		// a node of it (at least 2 cpu): the first fits under the limit as Provisioner.Create judges it (6 is not over
		// 6), and after it the NodePool is over its limit, so the second must not launch.
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{
			Limits:     v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")}),
			Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "100%"}}},
		}})
		ExpectApplied(ctx, env.Client, nodePool)
		nodeClaims, nodes = nil, nil
		for _, cpu := range []string{"4", "1", "1"} {
			capacity := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourcePods: resource.MustParse("10")}
			nc, n := test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: it.Name,
					v1.CapacityTypeLabelKey:        it.Offerings.Cheapest().Requirements.Get(v1.CapacityTypeLabelKey).Any(),
					corev1.LabelTopologyZone:       it.Offerings.Cheapest().Requirements.Get(corev1.LabelTopologyZone).Any(),
				}},
				Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID(), Capacity: capacity, Allocatable: capacity},
			})
			ExpectApplied(ctx, env.Client, nc, n)
			nodeClaims, nodes = append(nodeClaims, nc), append(nodes, n)
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		usage := cluster.NodePoolResourcesFor(nodePool.Name)
		Expect(usage.Cpu().String()).To(Equal("6"))

		replace = func(n *corev1.Node) *planner.Move {
			GinkgoHelper()
			nct := pscheduling.NewNodeClaimTemplate(nodePool)
			nct.InstanceTypeOptions = []*cloudprovider.InstanceType{it}
			// Drift's empty-node replacement: its actions require the sources, budget and limits checks.
			moves, err := generate(&replaceFromTemplate{Drift: plannerMethod[*disruption.Drift](), node: n.Name, nc: &pscheduling.NodeClaim{NodeClaimTemplate: *nct}})
			Expect(err).ToNot(HaveOccurred())
			Expect(moves).To(HaveLen(1))
			return moves[0]
		}
	})
	It("stops the second of two moves whose launches together exceed the NodePool's limits", Label("P3.6"), func() {
		out := disruptionController.Executor().Execute(ctx, []*planner.Move{replace(nodes[1]), replace(nodes[2])})
		Expect(out.Started).To(HaveLen(1))
		Expect(out.Stopped).To(HaveLen(1))
		for _, err := range out.Stopped {
			Expect(planner.StoppedBy(err)).To(Equal(planner.CheckLimits), "%v", err)
		}
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(4))
	})
	// created returns the NodeClaim a move created: the one not among the cluster's at the start.
	created := func() *v1.NodeClaim {
		GinkgoHelper()
		fresh := lo.Filter(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim, _ int) bool {
			return !lo.ContainsBy(nodeClaims, func(old *v1.NodeClaim) bool { return old.Name == nc.Name })
		})
		Expect(fresh).To(HaveLen(1))
		return fresh[0]
	}
	cpu := func(r corev1.ResourceList) string { return r.Cpu().String() }
	It("stops counting a NodeClaim a move created once it is deleted before it launches", func() {
		exec := disruptionController.Executor()
		out := exec.Execute(ctx, []*planner.Move{replace(nodes[1])})
		Expect(out.Started).To(HaveLen(1))
		nc := created()
		// The NodeClaim is deleted before it launches, and cluster state forgets it.
		ExpectDeleted(ctx, env.Client, nc)
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))
		Expect(cluster.NodeClaimExists(nc.Name)).To(BeFalse())
		Expect(cpu(exec.Usage(cluster, nodePool.Name))).To(Equal("6"))
		// The NodePool is at its limit, not over it, so another move's limits check lets it launch.
		out = exec.Execute(ctx, []*planner.Move{replace(nodes[2])})
		Expect(out.Stopped).To(BeEmpty())
		Expect(out.Started).To(HaveLen(1))
	})
	It("counts a NodeClaim a move created exactly once, before and after it launches", func() {
		exec := disruptionController.Executor()
		out := exec.Execute(ctx, []*planner.Move{replace(nodes[1])})
		Expect(out.Started).To(HaveLen(1))
		nc := created()
		// Before it launches, cluster state knows it with no capacity: the executor counts it, at its instance type's
		// capacity.
		Expect(cluster.UnlaunchedNodeClaimExists(nc.Name)).To(BeTrue())
		want := resource.MustParse("6")
		want.Add(*it.Capacity.Cpu())
		Expect(cpu(exec.Usage(cluster, nodePool.Name))).To(Equal(want.String()))
		// It launches: cluster state counts its capacity, and the executor no longer does.
		nc, err := ExpectNodeClaimDeployedNoNode(ctx, env.Client, cloudProvider, nc)
		Expect(err).ToNot(HaveOccurred())
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))
		Expect(cluster.UnlaunchedNodeClaimExists(nc.Name)).To(BeFalse())
		launched := resource.MustParse("6")
		launched.Add(*nc.Status.Capacity.Cpu())
		Expect(cpu(cluster.NodePoolResourcesFor(nodePool.Name))).To(Equal(launched.String()))
		Expect(cpu(exec.Usage(cluster, nodePool.Name))).To(Equal(launched.String()))
	})
})

// replaceFromTemplate is drift, with drift's facts and checks, replacing the one node named with nc.
type replaceFromTemplate struct {
	*disruption.Drift
	node string
	nc   *pscheduling.NodeClaim
}

func (r *replaceFromTemplate) ShouldDisrupt(_ context.Context, c *planner.Candidate) (bool, string) {
	return c.Node.Name == r.node, ""
}

func (r *replaceFromTemplate) Generate(ctx context.Context, p *planner.Plan, candidates []*planner.Candidate) error {
	for _, c := range candidates {
		if p.Allows(ctx, c) {
			p.Add(ctx, planner.ReplaceFromTemplate(c, r.nc, ""))
		}
	}
	return nil
}
