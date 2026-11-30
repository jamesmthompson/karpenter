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
	"github.com/samber/lo"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("generationOrder", func() {
	types := func(c *Controller) []string {
		return lo.Map(c.generationOrder(), func(m Method, _ int) string {
			return lo.Ternary(m.ConsolidationType() == "", "drift", m.ConsolidationType())
		})
	}
	methods := []Method{&Drift{}, &Emptiness{}, &Joint{}, &MultiNodeConsolidation{}, &SingleNodeConsolidation{}}

	It("runs the methods without a budget first, then emptiness, then the other budgeted methods in order", func() {
		Expect(types(&Controller{methods: methods})).To(Equal([]string{"drift", "empty", "joint", "multi", "single"}))
	})
	It("runs the methods the last pass's budget stopped or didn't reach right after emptiness", func() {
		c := &Controller{methods: methods, lastGeneration: GenerationOutcome{BudgetHit: true, StoppedIn: []string{"multi"}, NotReached: []string{"single"}}}
		Expect(types(c)).To(Equal([]string{"drift", "empty", "multi", "single", "joint"}))
		c.lastGeneration = GenerationOutcome{BudgetHit: true, NotReached: []string{"single"}}
		Expect(types(c)).To(Equal([]string{"drift", "empty", "single", "joint", "multi"}))
	})
})
