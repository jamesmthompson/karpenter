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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// Two moves that launch in the same NodePool run one after the other (Footprint.SharesLimits), but cluster state
// counts the first one's new NodeClaim only once its informer delivers it. The executor counts it until then, so the
// second move's limits check sees it, as it would if the moves ran in separate passes.
var _ = Describe("NodePool limits across parallel moves", func() {
	It("stops the second of two moves whose launches together exceed the NodePool's limits", func() {
		it, ok := lo.Find(cloudProvider.InstanceTypes, func(it *cloudprovider.InstanceType) bool {
			return it.Capacity.Cpu().Cmp(resource.MustParse("2")) >= 0
		})
		Expect(ok).To(BeTrue())
		// A 4-cpu node and two 1-cpu nodes use the NodePool's whole limit of 6 cpu. Each move replaces a 1-cpu node with
		// a node of it (at least 2 cpu): the first fits under the limit as Provisioner.Create judges it (6 is not over
		// 6), and after it the NodePool is over its limit, so the second must not launch.
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{
			Limits:     v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")}),
			Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "100%"}}},
		}})
		ExpectApplied(ctx, env.Client, nodePool)
		var nodeClaims []*v1.NodeClaim
		var nodes []*corev1.Node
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

		checks := disruption.NewChecks(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, nil)
		drift := disruption.NewDrift(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		replace := func(n *corev1.Node) *disruption.Move {
			nct := pscheduling.NewNodeClaimTemplate(nodePool)
			nct.InstanceTypeOptions = []*cloudprovider.InstanceType{it}
			// Drift's empty-node replacement: its actions require the sources, budget and limits checks.
			return checks.NewMove(drift, nil, nil,
				[]*disruption.Candidate{{StateNode: ExpectStateNodeExists(cluster, n), NodePool: nodePool}},
				[]*disruption.Replacement{{NodeClaim: &pscheduling.NodeClaim{NodeClaimTemplate: *nct}}}, pscheduling.Results{}, "")
		}
		out := disruption.NewExecutor(checks).Execute(ctx, []*disruption.Move{replace(nodes[1]), replace(nodes[2])})
		Expect(out.Started).To(HaveLen(1))
		Expect(out.Stopped).To(HaveLen(1))
		for _, err := range out.Stopped {
			Expect(disruption.PredicateCheck(err)).To(Equal(disruption.CheckLimits), "%v", err)
		}
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(4))
	})
})
