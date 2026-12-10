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

package terminator_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Eviction queue properties", func() {
	var p *corev1.Pod
	var n *corev1.Node

	BeforeEach(func() {
		p = test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: testLabels}, Phase: corev1.PodRunning})
		n = test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Name: p.Spec.NodeName}, ProviderID: "my-provider"})
		terminator.PodsEvictionRequestsTotal.Reset()
	})

	// expectStillQueued reconciles the queued pod and checks that it is neither evicted nor deleted, and stays queued
	// to be retried.
	expectStillQueued := func() {
		GinkgoHelper()
		result := ExpectObjectReconciled(ctx, env.Client, queue, p)
		//nolint:staticcheck
		Expect(result.Requeue).To(BeTrue())
		Expect(queue.Has(p)).To(BeTrue())
		Expect(ExpectExists(ctx, env.Client, p).DeletionTimestamp.IsZero()).To(BeTrue())
	}

	It("never evicts an active do-not-disrupt pod with no deadline, and keeps it queued", Label("P3.30"), func() {
		p.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "true"}
		ExpectApplied(ctx, env.Client, p, n)
		ExpectManualBinding(ctx, env.Client, p, n)
		queue.Add(nil, p)
		for range 5 {
			expectStillQueued()
			env.Clock.Step(30 * 24 * time.Hour)
		}
		Expect(recorder.Calls(events.Evicted)).To(Equal(0))
		Expect(recorder.Calls(events.Disrupted)).To(Equal(0))
	})

	It("keeps a PDB-blocked pod queued and retries it, publishing FailedDraining on each try", Label("P5.16", "P3.30"), func() {
		pdb := test.PodDisruptionBudget(test.PDBOptions{Labels: testLabels, MaxUnavailable: &intstr.IntOrString{IntVal: 0}})
		ExpectApplied(ctx, env.Client, pdb, p, n)
		ExpectManualBinding(ctx, env.Client, p, n)
		queue.Add(nil, p)
		for i := 1; i <= 5; i++ {
			expectStillQueued()
			ExpectMetricCounterValue(terminator.PodsEvictionRequestsTotal, float64(i), map[string]string{terminator.CodeLabel: "429"})
			Expect(recorder.Calls(events.FailedDraining)).To(Equal(i))
			env.Clock.Step(time.Hour)
		}
		// Once the PDB no longer blocks it (here, it's removed), the next retry evicts the pod and takes it off the queue.
		ExpectDeleted(ctx, env.Client, pdb)
		ExpectObjectReconciled(ctx, env.Client, queue, p)
		Expect(queue.Has(p)).To(BeFalse())
		Expect(recorder.Calls(events.Evicted)).To(Equal(1))
	})

	It("publishes InvalidDoNotDisruptAnnotation for an unparsable do-not-disrupt value and evicts the pod", Label("P0.22"), func() {
		p.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "not-a-duration"}
		ExpectApplied(ctx, env.Client, p, n)
		ExpectManualBinding(ctx, env.Client, p, n)
		queue.Add(nil, p)
		ExpectObjectReconciled(ctx, env.Client, queue, p)
		Expect(recorder.Calls("InvalidDoNotDisruptAnnotation")).To(Equal(1))
		Expect(recorder.Calls(events.Evicted)).To(Equal(1))
		Expect(queue.Has(p)).To(BeFalse())
	})

	It("publishes DoNotDisruptUntil while a do-not-disrupt duration runs, and DoNotDisruptGracePeriodElapsed once it passes", Label("P0.22"), func() {
		p.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "1h"}
		p.Status.StartTime = &metav1.Time{Time: env.Clock.Now()}
		ExpectApplied(ctx, env.Client, p, n)
		ExpectManualBinding(ctx, env.Client, p, n)
		queue.Add(nil, p)

		expectStillQueued()
		Expect(recorder.Calls("DoNotDisruptUntil")).To(Equal(1))
		e, ok := findEvent(recorder.Events(), "DoNotDisruptUntil")
		Expect(ok).To(BeTrue())
		Expect(e.Message).To(ContainSubstring(p.Status.StartTime.Add(time.Hour).Format(time.RFC3339)))
		Expect(recorder.Calls(events.Evicted)).To(Equal(0))

		env.Clock.Step(2 * time.Hour)
		ExpectObjectReconciled(ctx, env.Client, queue, p)
		Expect(recorder.Calls("DoNotDisruptGracePeriodElapsed")).To(Equal(1))
		Expect(recorder.Calls(events.Evicted)).To(Equal(1))
		Expect(queue.Has(p)).To(BeFalse())
	})

	It("publishes Disrupted when it deletes a pod by the node's deadline", Label("P0.22"), func() {
		p.Spec.TerminationGracePeriodSeconds = new(int64(120))
		ExpectApplied(ctx, env.Client, p, n)
		ExpectManualBinding(ctx, env.Client, p, n)
		deadline := env.Clock.Now().Add(time.Minute)
		queue.Add(&deadline, p)
		ExpectObjectReconciled(ctx, env.Client, queue, p)
		Expect(recorder.Calls(events.Disrupted)).To(Equal(1))
		e, ok := findEvent(recorder.Events(), events.Disrupted)
		Expect(ok).To(BeTrue())
		Expect(e.Type).To(Equal(corev1.EventTypeNormal))
		Expect(e.Message).To(ContainSubstring("bypasses the PDB of the pod and the do-not-disrupt annotation"))
	})
})

func findEvent(evts []events.Event, reason string) (events.Event, bool) {
	for _, e := range evts {
		if e.Reason == reason {
			return e, true
		}
	}
	return events.Event{}, false
}
