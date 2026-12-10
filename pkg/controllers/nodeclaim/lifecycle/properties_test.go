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

package lifecycle_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Lifecycle properties", func() {
	BeforeEach(func() {
		recorder.Reset()
	})

	It("publishes TerminationGracePeriodExpiring on the NodeClaim when it stamps the termination deadline", Label("P0.23"), func() {
		nodePool := test.NodePool()
		nodeClaim := test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Labels:     map[string]string{v1.NodePoolLabelKey: nodePool.Name},
				Finalizers: []string{v1.TerminationFinalizer},
			},
			Spec: v1.NodeClaimSpec{TerminationGracePeriod: &metav1.Duration{Duration: 5 * time.Minute}},
		})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim)
		ExpectObjectReconciled(ctx, env.Client, nodeClaimController, nodeClaim)
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		node := test.NodeClaimLinkedNode(nodeClaim)
		ExpectApplied(ctx, env.Client, node)
		ExpectObjectReconciled(ctx, env.Client, nodeClaimController, nodeClaim)

		Expect(env.Client.Delete(ctx, nodeClaim)).To(Succeed())
		ExpectObjectReconciled(ctx, env.Client, nodeClaimController, nodeClaim)
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		deadline, ok := nodeClaim.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]
		Expect(ok).To(BeTrue())

		var found []events.Event
		for _, e := range recorder.Events() {
			if e.Reason == events.TerminationGracePeriodExpiring {
				found = append(found, e)
			}
		}
		Expect(found).To(HaveLen(1))
		Expect(found[0].Type).To(Equal(corev1.EventTypeWarning))
		Expect(found[0].InvolvedObject).To(BeAssignableToTypeOf(&v1.NodeClaim{}))
		Expect(found[0].Message).To(Equal("All pods will be deleted by " + deadline))
	})
})
