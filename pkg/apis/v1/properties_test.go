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

package v1_test

import (
	"math"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clock "k8s.io/utils/clock/testing"

	. "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Budget properties", func() {
	var fakeClock *clock.FakeClock
	allReasons := []DisruptionReason{DisruptionReasonEmpty, DisruptionReasonUnderutilized, DisruptionReasonDrifted, DisruptionReasonUnhealthy}

	BeforeEach(func() {
		fakeClock = clock.NewFakeClock(time.Date(2000, time.June, 15, 12, 30, 30, 0, time.UTC))
	})

	It("applies a budget with an empty reasons list to no reason, so nodes: 0 freezes nothing", Label("P7.13"), func() {
		nodePool := test.NodePool()
		nodePool.Spec.Disruption.Budgets = []Budget{{Nodes: "0", Reasons: []DisruptionReason{}}}
		for _, reason := range allReasons {
			allowed, err := nodePool.GetAllowedDisruptionsByReason(fakeClock, 100, reason)
			Expect(err).ToNot(HaveOccurred())
			Expect(allowed).To(Equal(math.MaxInt32), string(reason))
			Expect(nodePool.MustGetAllowedDisruptions(fakeClock, 100, reason)).To(Equal(math.MaxInt32), string(reason))
		}
	})

	It("applies a budget with nil reasons to every reason, including Unhealthy", Label("P7.13"), func() {
		nodePool := test.NodePool()
		nodePool.Spec.Disruption.Budgets = []Budget{{Nodes: "0", Reasons: nil}}
		for _, reason := range allReasons {
			Expect(nodePool.MustGetAllowedDisruptions(fakeClock, 100, reason)).To(Equal(0), string(reason))
		}
	})

	It("returns zero allowed disruptions for every reason when an unparsable Drifted budget sits beside a valid one", Label("P7.14"), func() {
		nodePool := test.NodePool()
		nodePool.Spec.Disruption.Budgets = []Budget{
			{Nodes: "10"},
			// Passes the CRD's five-field pattern but cron can't parse it.
			{Nodes: "5", Reasons: []DisruptionReason{DisruptionReasonDrifted}, Schedule: new("a b c d e"), Duration: &metav1.Duration{Duration: time.Hour}},
		}
		for _, reason := range allReasons {
			Expect(nodePool.MustGetAllowedDisruptions(fakeClock, 100, reason)).To(Equal(0), string(reason))
		}
		// The underlying per-reason value for a reason the broken budget doesn't list is the valid budget's,
		// but the error from the broken budget comes with it, and MustGetAllowedDisruptions turns that into 0.
		allowed, err := nodePool.GetAllowedDisruptionsByReason(fakeClock, 100, DisruptionReasonEmpty)
		Expect(err).To(HaveOccurred())
		Expect(allowed).To(Equal(10))
		allowed, err = nodePool.GetAllowedDisruptionsByReason(fakeClock, 100, DisruptionReasonDrifted)
		Expect(err).To(HaveOccurred())
		Expect(allowed).To(Equal(0))
	})
})
