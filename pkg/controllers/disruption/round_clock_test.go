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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/karpenter/pkg/controllers/state"
)

var _ = Describe("Check snapshots' clock", func() {
	It("reads the clock as it is now, not as it was when the snapshot was taken", func() {
		clk := clocktesting.NewFakeClock(time.Unix(1000, 0))
		ch := Checks{clock: clk, cluster: &state.Cluster{}}
		s := ch.Snapshot()
		clk.Step(time.Minute)
		Expect(s.now()).To(Equal(time.Unix(1060, 0)))
	})
})
