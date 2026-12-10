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
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
)

// The cost of cluster state's writers and readers through its public API, so that the same file runs on other trees
// (with their snapshot function, podevent_snapshot_test.go): a pod event on a node with podsPerNode pods, and a
// simulation's read of every node.

const podsPerNode = 30

// benchCluster is cluster state with nodes nodes of podsPerNode pods each, every pod bound and known to cluster state
// (the pods aren't in the client: cluster state reads them only when a Node first arrives).
func benchCluster(b *testing.B, nodes int) (*state.Cluster, [][]*corev1.Pod) {
	ctx := options.ToContext(context.Background(), test.Options())
	kube := crfake.NewClientBuilder().WithScheme(scheme.Scheme).WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string {
		return []string{o.(*corev1.Pod).Spec.NodeName}
	}).Build()
	cluster := state.NewCluster(clock.NewFakeClock(time.Now()), kube, fake.NewCloudProvider())
	pods := make([][]*corev1.Pod, nodes)
	for i := range nodes {
		nc, n := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: "default", corev1.LabelInstanceTypeStable: "small"}},
			Status:     v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
		})
		for j := range podsPerNode {
			p := test.Pod(test.PodOptions{
				NodeName:             n.Name,
				HostPorts:            []int32{int32(8000 + j)},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}},
			})
			pods[i] = append(pods[i], p)
		}
		cluster.UpdateNodeClaim(nc)
		if err := cluster.UpdateNode(ctx, n); err != nil {
			b.Fatal(err)
		}
		for _, p := range pods[i] {
			if err := cluster.UpdatePod(ctx, p); err != nil {
				b.Fatal(err)
			}
		}
	}
	return cluster, pods
}

// BenchmarkPodEvent is one pod update: a changed condition, the most common pod update, which can't change usage, or
// a changed cpu request, which does.
func BenchmarkPodEvent(b *testing.B) {
	ctx := options.ToContext(context.Background(), test.Options())
	for _, update := range []struct {
		name string
		fn   func(*corev1.Pod, int) *corev1.Pod
	}{
		{"conditions", func(p *corev1.Pod, i int) *corev1.Pod {
			p = p.DeepCopy()
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastProbeTime: metav1.NewTime(time.Unix(int64(i), 0))}}
			return p
		}},
		{"resize", func(p *corev1.Pod, i int) *corev1.Pod {
			p = p.DeepCopy()
			p.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(fmt.Sprintf("%dm", 100+100*(i%2)))}
			return p
		}},
	} {
		b.Run(update.name, func(b *testing.B) {
			cluster, pods := benchCluster(b, 1000)
			// Two versions of one pod on each node, applied in turn, so every update differs from the one before.
			var updates [2][]*corev1.Pod
			for i := range 1000 {
				for v := range 2 {
					updates[v] = append(updates[v], update.fn(pods[i][i%podsPerNode], v))
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if err := cluster.UpdatePod(ctx, updates[(i/1000)%2][i%1000]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkSnapshot is a simulation's read of every node.
func BenchmarkSnapshot(b *testing.B) {
	for _, n := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			cluster, _ := benchCluster(b, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if got := snapshot(cluster); got != n {
					b.Fatalf("got %d nodes", got)
				}
			}
		})
	}
}
