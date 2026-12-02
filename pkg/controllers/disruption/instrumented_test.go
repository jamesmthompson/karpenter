//go:build test_instrument || test_performance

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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
)

// With -tags test_instrument the suite runs in shadow mode, and specs assert the disruption package's counters.

var shadowCompared, shadowFailed int64

var _ = BeforeEach(func() { disruption.EnableShadowMode(true) })

// Every spec fails if shadow mode found a check that failed where a fresh check passes, or kept budget counts that
// differ from a recount.
var _ = AfterEach(func() {
	mismatches, n := disruption.ShadowMismatches()
	shadowCompared += n
	if len(mismatches) > 0 {
		shadowFailed++
	}
	Expect(mismatches).To(BeEmpty(), "shadow mode: a check or budget count differs from a fresh one")
})

var _ = ReportAfterSuite("shadow mode", func(Report) {
	fmt.Printf("shadow mode: %d comparisons with fresh checks and recounts, %d specs with mismatches\n", shadowCompared, shadowFailed)
})

func resetCounters() { disruption.ResetCounters() }

// expectCounter asserts a counter's value.
func expectCounter(name string, n int) {
	ExpectWithOffset(1, disruption.Counters()[name]).To(BeEquivalentTo(n), "%v", disruption.Counters())
}

func expectCounterAtLeast(name string, n int) {
	ExpectWithOffset(1, disruption.Counters()[name]).To(BeNumerically(">=", n), "%v", disruption.Counters())
}
