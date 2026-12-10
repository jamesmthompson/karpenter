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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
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
		methods := disruption.NewMethods(enabledCtx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue)
		Expect(repairMethodCount(methods)).To(Equal(1))
	})

	It("panics when repair is enabled on cluster state built without a matcher", func() {
		withoutMatcher := state.NewCluster(env.Clock, env.Client, cloudProvider)
		Expect(func() {
			disruption.NewMethods(enabledCtx, env.Clock, withoutMatcher, env.Client, prov, cloudProvider, recorder, queue)
		}).To(PanicWith("node repair requires cluster state built with a repair policy matcher"))
	})

	It("does not register repair when the feature gate is disabled", func() {
		methods := disruption.NewMethods(disabledCtx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue)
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

func NewMethodsWithRealValidator() []disruption.Method {
	return disruption.NewMethods(ctx, env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue)
}

// NewMethodsWithNopValidator are the methods not yet ported to the planner, which run on upstream's path. The
// consolidation methods are planner methods (NewRounds); upstream drift's moves are validated by upstream's own path.
func NewMethodsWithNopValidator() []disruption.Method {
	return []disruption.Method{
		disruption.NewStaticDrift(cluster, prov, cloudProvider, recorder, nodePoolBackoff),
		disruption.NewDrift(env.Client, cluster, prov, recorder, env.Clock, nodePoolBackoff),
	}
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
