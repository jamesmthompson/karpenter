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

var _ = Describe("Repair Method Registration", func() {
	var enabledCtx, disabledCtx context.Context

	BeforeEach(func() {
		enabledCtx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
		disabledCtx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: new(false)}}))
	})

	It("registers repair when the feature gate is enabled", func() {
		methods := disruption.NewMethods(enabledCtx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost)
		Expect(repairMethodCount(methods)).To(Equal(1))
	})

	It("panics when repair is enabled on cluster state built without a matcher", func() {
		withoutMatcher := state.NewCluster(env.Clock, env.Client, cloudProvider)
		Expect(func() {
			disruption.NewMethods(enabledCtx, env.Clock, withoutMatcher, env.Client, prov, cloudProvider, recorder, queue, clusterCost)
		}).To(PanicWith("node repair requires cluster state built with a repair policy matcher"))
	})

	It("does not register repair when the feature gate is disabled", func() {
		methods := disruption.NewMethods(disabledCtx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost)
		Expect(repairMethodCount(methods)).To(BeZero())
	})

	It("builds no matcher when the feature gate is disabled", func() {
		cloudProvider.RepairPolicy = nil
		Expect(health.NewRepairPolicyMatcher(disabledCtx, cloudProvider)).To(BeNil())
	})

	It("builds a matcher when the feature gate is enabled and policies are valid", func() {
		Expect(health.NewRepairPolicyMatcher(enabledCtx, cloudProvider)).NotTo(BeNil())
	})

	It("fails when repair is enabled without any policies", func() {
		cloudProvider.RepairPolicy = nil
		_, err := health.NewRepairPolicyMatcher(enabledCtx, cloudProvider)
		Expect(err).To(MatchError("node repair requires the cloud provider to define RepairPolicies, but it defines none"))
	})

	It("fails when the complete policy set is invalid", func() {
		cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "[", Action: cloudprovider.ReplaceNode},
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, Action: cloudprovider.ReplaceNode},
		}
		_, err := health.NewRepairPolicyMatcher(enabledCtx, cloudProvider)
		Expect(err).To(MatchError(ContainSubstring("node repair requires valid RepairPolicies")))
	})
})

func repairMethodCount(methods []disruption.Method) int {
	count := 0
	for _, method := range methods {
		if _, ok := method.(*disruption.Repair); ok {
			count++
		}
	}
	return count
}

// newController builds the disruption controller as the operator does: through a planner, which also becomes the
// provisioner's planner. Unless wait is true, the consolidation methods' moves don't wait before they are checked.
// methods, when given, replace the default methods.
func newController(c client.Client, p *provisioning.Provisioner, q *disruption.Queue, wait bool, methods ...disruption.Method) *disruption.Controller {
	pl := planner.New(env.Clock, c, cluster, p, cloudProvider, recorder, q, clusterCost, planner.DefaultOptions())
	if len(methods) == 0 {
		methods = disruption.NewMethods(ctx, env.Clock, cluster, c, p, cloudProvider, recorder, q, clusterCost,
			lo.Ternary(wait, []option.Function[disruption.MethodOptions]{}, []option.Function[disruption.MethodOptions]{disruption.WithDelay(0)})...)
	}
	return disruption.NewController(ctx, env.Clock, c, p, cloudProvider, recorder, cluster, q, clusterCost, pl.Install(ctx, checkedMethods(methods)...)...)
}

// newSerialController is newController with every method's moves (no wait), and the budgeted methods generating one
// after the other instead of at once.
func newSerialController(c client.Client, p *provisioning.Provisioner, q *disruption.Queue) *disruption.Controller {
	opts := planner.DefaultOptions()
	opts.ParallelGeneration = false
	pl := planner.New(env.Clock, c, cluster, p, cloudProvider, recorder, q, clusterCost, opts)
	methods := disruption.NewMethods(ctx, env.Clock, cluster, c, p, cloudProvider, recorder, q, clusterCost, disruption.WithDelay(0))
	return disruption.NewController(ctx, env.Clock, c, p, cloudProvider, recorder, cluster, q, clusterCost, pl.Install(ctx, checkedMethods(methods)...)...)
}

// plannerMethod returns the default method of type T, whose moves don't wait.
func plannerMethod[T disruption.Method]() T {
	m, ok := lo.Find(disruption.NewMethods(ctx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue, clusterCost, disruption.WithDelay(0)),
		func(m disruption.Method) bool { _, ok := m.(T); return ok })
	Expect(ok).To(BeTrue())
	return m.(T)
}

func churn(nodes []*corev1.Node, nodeClaims []*v1.NodeClaim) {
	var pods []*corev1.Pod
	ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
	rs := test.ReplicaSet()
	ExpectApplied(ctx, env.Client, rs)
	pods = test.Pods(1, test.PodOptions{
		ResourceRequirements: corev1.ResourceRequirements{
			Requests: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("100m"),
			},
		},
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			"app": "test",
		},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion:         "apps/v1",
					Kind:               "ReplicaSet",
					Name:               rs.Name,
					UID:                rs.UID,
					Controller:         new(true),
					BlockOwnerDeletion: new(true),
				},
			}}})
	ExpectApplied(ctx, env.Client, pods[0])
	ExpectManualBinding(ctx, env.Client, pods[0], nodes[0])
	cluster.NominateNodeForPod(ctx, nodes[0].Spec.ProviderID)
	Expect(cluster.UpdateNode(ctx, nodes[0])).To(Succeed())
}

func blockingBudget(nodes []*corev1.Node, nodeClaims []*v1.NodeClaim, nodePool *v1.NodePool) {
	ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
	nodePool.Spec.Disruption.Budgets = []v1.Budget{{
		Nodes: "0%",
	}}
	ExpectApplied(ctx, env.Client, nodePool)
}

func nominated(nodes []*corev1.Node, nodeClaims []*v1.NodeClaim) {
	ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
	for i := range nodes {
		cluster.NominateNodeForPod(ctx, nodes[i].Spec.ProviderID)
		cluster.NominateNodeForPod(ctx, nodes[i].Spec.ProviderID)
		Expect(cluster.UpdateNode(ctx, nodes[i])).To(Succeed())
	}
}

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
