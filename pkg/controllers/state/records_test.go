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

package state_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// Every update to cluster state builds a new record (StateNode) and replaces the old one, so a record read before an
// update is unchanged after it. Each entry makes one kind of update; the spec reads every record before it, keeps a
// deep copy of each, and after it expects every record it read to equal its copy, and some node's record to have changed.
var _ = Describe("Records", func() {
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	var pods []*corev1.Pod

	BeforeEach(func() {
		nodeClaims, nodes, pods = nil, nil, nil
		for range 2 {
			nc, n := test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypes[0].Name,
				}},
				Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
			})
			ExpectApplied(ctx, env.Client, nc, n)
			ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nc))
			ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(n))
			nodeClaims, nodes = append(nodeClaims, nc), append(nodes, n)
		}
		for i := range 2 {
			p := test.Pod(test.PodOptions{
				HostPorts:            []int32{int32(8080 + i)},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}},
			})
			ExpectApplied(ctx, env.Client, p)
			ExpectManualBinding(ctx, env.Client, p, nodes[0])
			ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(p))
			pods = append(pods, p)
		}
		ExpectStateNodeCount("==", 2)
	})

	DescribeTable("a record read before an update is unchanged after it",
		func(update func()) {
			read := map[string]*state.StateNode{}
			kept := map[string]*state.StateNode{}
			for n := range cluster.Nodes() {
				read[n.ProviderID()] = n
				kept[n.ProviderID()] = n.DeepCopy()
			}
			update()
			changed := false
			for id, n := range read {
				Expect(n).To(Equal(kept[id]), "record of %s", id)
				if now := currentRecord(id); now == nil || now != n {
					changed = true
				}
			}
			Expect(changed).To(BeTrue(), "the update replaced no record")
		},
		Entry("Node update", func() {
			nodes[0].Labels["test-label"] = "changed"
			ExpectApplied(ctx, env.Client, nodes[0])
			ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(nodes[0]))
		}),
		Entry("NodeClaim update", func() {
			nodeClaims[0].Labels["test-label"] = "changed"
			ExpectApplied(ctx, env.Client, nodeClaims[0])
			ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaims[0]))
		}),
		Entry("Node deletion", func() {
			ExpectDeleted(ctx, env.Client, nodes[0])
			ExpectReconcileSucceeded(ctx, nodeController, client.ObjectKeyFromObject(nodes[0]))
		}),
		Entry("NodeClaim deletion", func() {
			ExpectDeleted(ctx, env.Client, nodeClaims[0])
			ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaims[0]))
		}),
		Entry("pod binding", func() {
			p := test.Pod(test.PodOptions{HostPorts: []int32{9090}})
			ExpectApplied(ctx, env.Client, p)
			ExpectManualBinding(ctx, env.Client, p, nodes[1])
			ExpectReconcileSucceeded(ctx, podController, client.ObjectKeyFromObject(p))
		}),
		Entry("pod requests change", func() {
			p := pods[0].DeepCopy()
			p.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("200m")
			Expect(cluster.UpdatePod(ctx, p)).To(Succeed())
		}),
		Entry("pod completion", func() {
			p := pods[0].DeepCopy()
			p.Status.Phase = corev1.PodSucceeded
			Expect(cluster.UpdatePod(ctx, p)).To(Succeed())
		}),
		Entry("pod deletion", func() {
			cluster.DeletePod(client.ObjectKeyFromObject(pods[0]))
		}),
		Entry("pod bound again to another node", func() {
			p := pods[0].DeepCopy()
			p.Spec.NodeName = nodes[1].Name
			Expect(cluster.UpdatePod(ctx, p)).To(Succeed())
		}),
		Entry("mark for deletion", func() {
			cluster.MarkForDeletion(nodeClaims[0].Status.ProviderID)
		}),
		Entry("unmark for deletion", func() {
			// The record read before is the marked one.
			cluster.MarkForDeletion(nodeClaims[0].Status.ProviderID)
			marked := currentRecord(nodeClaims[0].Status.ProviderID)
			kept := marked.DeepCopy()
			cluster.UnmarkForDeletion(nodeClaims[0].Status.ProviderID)
			Expect(marked).To(Equal(kept))
		}),
		Entry("nomination", func() {
			cluster.NominateNodeForPod(ctx, nodeClaims[0].Status.ProviderID)
		}),
	)
})

func currentRecord(providerID string) *state.StateNode {
	for n := range cluster.Nodes() {
		if n.ProviderID() == providerID {
			return n
		}
	}
	return nil
}
