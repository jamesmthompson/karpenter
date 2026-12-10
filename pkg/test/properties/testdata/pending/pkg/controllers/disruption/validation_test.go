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

	"github.com/awslabs/operatorpkg/option"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// Pending: needs drift on the planner (phase 5). The spec builds controllers with the fork's newController.

var _ = Describe("Priority between methods", func() {
	It("ranks the same plan whatever the order of NewMethods: drift beats emptiness on a drifted empty node", Label("P4.1"), func() {
		it := fake.InstanceTypesAssorted()[0]
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: it.Name,
				v1.CapacityTypeLabelKey:        it.Offerings[0].Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       it.Offerings[0].Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: it.Allocatable(), Capacity: it.Capacity},
		})
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

		methods := disruption.NewMethods(ctx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost, disruption.WithDelay(0))
		for _, order := range [][]disruption.Method{methods, lo.Reverse(append([]disruption.Method(nil), methods...))} {
			ExpectSingletonReconciled(ctx, newController(env.Client, prov, queue, false, order...))
			moves := queue.GetMoves()
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Reason()).To(Equal(v1.DisruptionReasonDrifted), "the drift bit outranks the cost bit")
			// Undo the move, so the second order plans against the same cluster.
			queue.Lock()
			delete(queue.ProviderIDToMove, node.Spec.ProviderID)
			queue.Unlock()
			cluster.UnmarkForDeletion(node.Spec.ProviderID)
			ExpectApplied(ctx, env.Client, nodePool)
			for _, nc := range ExpectNodeClaims(ctx, env.Client) {
				if nc.Name != nodeClaim.Name {
					ExpectDeleted(ctx, env.Client, nc)
				}
			}
		}
	})
})
