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

package scheduling_test

import (
	"context"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// expiringContext reports its deadline as exceeded after its Err has been asked allowed times, standing in for the
// provisioner's 1-minute simulation limit passing part way through a batch.
type expiringContext struct {
	context.Context
	mu      sync.Mutex
	allowed int
	calls   int
	done    chan struct{}
}

func newExpiringContext(parent context.Context, allowed int) *expiringContext {
	return &expiringContext{Context: parent, allowed: allowed, done: make(chan struct{})}
}

func (c *expiringContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.calls > c.allowed {
		select {
		case <-c.done:
		default:
			close(c.done)
		}
		return context.DeadlineExceeded
	}
	return nil
}

func (c *expiringContext) Done() <-chan struct{} { return c.done }

var _ = Describe("Scheduling properties", func() {
	It("keeps the NodeClaims for pods placed before the simulation limit, and records no error for the pods it didn't reach", Label("P1.15"), func() {
		ExpectApplied(ctx, env.Client, test.NodePool())
		// Each pod needs its own NodeClaim, one per zone.
		pods := lo.Map([]string{"test-zone-1", "test-zone-2", "test-zone-3"}, func(zone string, _ int) *corev1.Pod {
			return test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: zone}})
		})
		ExpectApplied(ctx, env.Client, pods[0], pods[1], pods[2])
		s, err := prov.NewScheduler(ctx, pods, nil, nil)
		Expect(err).ToNot(HaveOccurred())
		// The limit passes after the first pod is tried.
		results, err := s.Solve(newExpiringContext(injection.WithControllerName(ctx, "provisioner"), 1), pods)
		Expect(err).To(MatchError(context.DeadlineExceeded))

		placed := lo.FlatMap(results.NewNodeClaims, func(nc *scheduling.NodeClaim, _ int) []*corev1.Pod { return nc.Pods })
		Expect(placed).To(HaveLen(1))
		Expect(results.NewNodeClaims).To(HaveLen(1))
		Expect(results.PodErrors).To(BeEmpty())

		// Simulate drops the deadline error and goes on with these results; the NodeClaims they hold are created.
		names, err := prov.CreateNodeClaims(ctx, results.NewNodeClaims, provisioning.WithReason(metrics.ProvisionedReason))
		Expect(err).ToNot(HaveOccurred())
		Expect(names).To(HaveLen(1))
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))

		// A later batch, with time to finish, places the pods that were left waiting.
		rest := lo.Reject(pods, func(p *corev1.Pod, _ int) bool { return p.UID == placed[0].UID })
		s, err = prov.NewScheduler(ctx, rest, nil, nil)
		Expect(err).ToNot(HaveOccurred())
		results, err = s.Solve(injection.WithControllerName(ctx, "provisioner"), rest)
		Expect(err).ToNot(HaveOccurred())
		Expect(results.PodErrors).To(BeEmpty())
		Expect(lo.FlatMap(results.NewNodeClaims, func(nc *scheduling.NodeClaim, _ int) []*corev1.Pod { return nc.Pods })).To(HaveLen(2))
	})
})
