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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("ConsolidationPolicy.IsBalanced", func() {
	It("should be true for Balanced policy", func() {
		Expect(v1.ConsolidationPolicyBalanced.IsBalanced()).To(BeTrue())
	})

	It("should be false for WhenEmptyOrUnderutilized policy", func() {
		Expect(v1.ConsolidationPolicyWhenEmptyOrUnderutilized.IsBalanced()).To(BeFalse())
	})

	It("should be false for WhenEmpty policy", func() {
		Expect(v1.ConsolidationPolicyWhenEmpty.IsBalanced()).To(BeFalse())
	})
})

// The Balanced rule's arithmetic (the fork's ScoreMove specs) is tested in pkg/controllers/planner/balanced_test.go.
var _ = Describe("Balanced Scoring", func() {
	// The candidate rule reads the NodeClaim's instance type, which only a listed candidate has: these specs list them.
	Describe("ShouldDisrupt", func() {
		expectCandidate := func(policy v1.ConsolidationPolicy) {
			GinkgoHelper()
			nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
				ConsolidationPolicy: policy,
				ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			}}})
			it := fake.InstanceTypesAssorted()[0]
			nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: it.Name,
					v1.CapacityTypeLabelKey:        it.Offerings[0].Requirements.Get(v1.CapacityTypeLabelKey).Any(),
					corev1.LabelTopologyZone:       it.Offerings[0].Requirements.Get(corev1.LabelTopologyZone).Any(),
				}},
				Status: v1.NodeClaimStatus{Allocatable: it.Allocatable(), Capacity: it.Capacity},
			})
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
			pod := test.Pod()
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

			Expect(candidatesOf(disruption.NewSingleNodeConsolidation())).To(HaveLen(1))
		}

		It("should accept Balanced candidates", func() {
			expectCandidate(v1.ConsolidationPolicyBalanced)
		})

		It("should accept WhenEmptyOrUnderutilized candidates", func() {
			expectCandidate(v1.ConsolidationPolicyWhenEmptyOrUnderutilized)
		})
	})
})
