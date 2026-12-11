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

package disruption

import (
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
)

var _ = Describe("RebootHistory", func() {
	result := func(action cloudprovider.RepairAction) health.RepairResult {
		return health.RepairResult{Action: action, Condition: "AcceleratorReady", Reason: "XID48"}
	}

	It("escalates after two committed reboots", func() {
		history := NewRebootHistory()
		candidate, ok := history.Resolve("nodeclaim-uid", result(cloudprovider.RebootNode))
		Expect(ok).To(BeTrue())
		Expect(candidate.Action).To(Equal(cloudprovider.RebootNode))

		history.RecordCommittedReboot("nodeclaim-uid")
		candidate, ok = history.Resolve("nodeclaim-uid", result(cloudprovider.RebootNode))
		Expect(ok).To(BeTrue())
		Expect(candidate.Action).To(Equal(cloudprovider.RebootNode))
		Expect(candidate.escalated).To(BeFalse())

		history.RecordCommittedReboot("nodeclaim-uid")
		candidate, ok = history.Resolve("nodeclaim-uid", result(cloudprovider.RebootNode))
		Expect(ok).To(BeTrue())
		Expect(candidate.Action).To(Equal(cloudprovider.ReplaceNode))
		Expect(candidate.Condition).To(Equal(corev1.NodeConditionType("AcceleratorReady")))
		Expect(candidate.escalated).To(BeTrue())
	})

	It("does not record reboots while resolving", func() {
		history := NewRebootHistory()
		for range 3 {
			candidate, ok := history.Resolve("nodeclaim-uid", result(cloudprovider.RebootNode))
			Expect(ok).To(BeTrue())
			Expect(candidate.Action).To(Equal(cloudprovider.RebootNode))
		}
	})

	It("keys history by NodeClaim UID", func() {
		history := NewRebootHistory()
		history.RecordCommittedReboot("original-uid")
		history.RecordCommittedReboot("original-uid")

		successor, ok := history.Resolve("successor-uid", result(cloudprovider.RebootNode))
		Expect(ok).To(BeTrue())
		Expect(successor.Action).To(Equal(cloudprovider.RebootNode))
	})

	It("preserves replacement action and requires a current decision", func() {
		history := NewRebootHistory()
		history.RecordCommittedReboot("nodeclaim-uid")
		history.RecordCommittedReboot("nodeclaim-uid")

		replacement, ok := history.Resolve("nodeclaim-uid", result(cloudprovider.ReplaceNode))
		Expect(ok).To(BeTrue())
		Expect(replacement.Action).To(Equal(cloudprovider.ReplaceNode))
		Expect(replacement.escalated).To(BeFalse())

		healthy, ok := history.Resolve("nodeclaim-uid", result(""))
		Expect(ok).To(BeFalse())
		Expect(healthy.escalated).To(BeFalse())
	})

	It("uses a sliding window", func() {
		clk := clocktesting.NewFakeClock(time.Unix(1, 0))
		history := newRebootHistory(clk)

		history.RecordCommittedReboot("nodeclaim-uid")
		clk.Step(13 * time.Hour)
		history.RecordCommittedReboot("nodeclaim-uid")

		clk.Step(12 * time.Hour)
		candidate, ok := history.Resolve("nodeclaim-uid", result(cloudprovider.RebootNode))
		Expect(ok).To(BeTrue())
		Expect(candidate.Action).To(Equal(cloudprovider.RebootNode))

		history.RecordCommittedReboot("nodeclaim-uid")
		candidate, ok = history.Resolve("nodeclaim-uid", result(cloudprovider.RebootNode))
		Expect(ok).To(BeTrue())
		Expect(candidate.Action).To(Equal(cloudprovider.ReplaceNode))
	})

	It("bounds concurrent commits at the escalation threshold", func() {
		history := NewRebootHistory()
		const commits = 32

		var wg sync.WaitGroup
		start := make(chan struct{})
		for range commits {
			wg.Go(func() {
				<-start
				history.RecordCommittedReboot("nodeclaim-uid")
			})
		}
		close(start)
		wg.Wait()

		Expect(history.recentReboots("nodeclaim-uid", history.clock.Now()).count).To(Equal(rebootsBeforeReplacement))
	})

	It("marks an escalated reboot, which the selected repair policy log line reports, and no replacement", func() {
		history := NewRebootHistory()
		history.RecordCommittedReboot("nodeclaim-uid")
		history.RecordCommittedReboot("nodeclaim-uid")

		escalated, ok := history.Resolve("nodeclaim-uid", result(cloudprovider.RebootNode))
		Expect(ok).To(BeTrue())
		Expect(escalated.escalated).To(BeTrue())
		replaced, ok := history.Resolve("other-uid", result(cloudprovider.ReplaceNode))
		Expect(ok).To(BeTrue())
		Expect(replaced.escalated).To(BeFalse())
	})
})
