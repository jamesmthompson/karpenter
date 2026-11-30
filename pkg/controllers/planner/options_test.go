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

package planner_test

import (
	"os"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"sigs.k8s.io/karpenter/pkg/controllers/planner"
)

var _ = Describe("OptionsFromEnv", func() {
	allVars := []string{planner.EnvMaxJointSources, planner.EnvConsolidationBudget, planner.EnvJointReadyAllowance,
		planner.EnvParallelGeneration}
	setenv := func(name, value string) {
		Expect(os.Setenv(name, value)).To(Succeed())
	}

	BeforeEach(func() {
		for _, name := range allVars {
			if v, ok := os.LookupEnv(name); ok {
				DeferCleanup(os.Setenv, name, v)
			} else {
				DeferCleanup(os.Unsetenv, name)
			}
			Expect(os.Unsetenv(name)).To(Succeed())
		}
	})

	It("keeps the base options when nothing is set", func() {
		base := planner.DefaultOptions()
		Expect(planner.OptionsFromEnv(base)).To(Equal(base))
	})

	It("keeps the base value for a variable set to the empty string", func() {
		setenv(planner.EnvMaxJointSources, "")
		Expect(planner.OptionsFromEnv(planner.DefaultOptions())).To(Equal(planner.DefaultOptions()))
	})

	It("overrides every option that is set", func() {
		setenv(planner.EnvMaxJointSources, "3")
		setenv(planner.EnvConsolidationBudget, "5s")
		setenv(planner.EnvJointReadyAllowance, "10s")
		setenv(planner.EnvParallelGeneration, "false")
		Expect(planner.OptionsFromEnv(planner.DefaultOptions())).To(Equal(planner.Options{
			MaxJointSources:         3,
			JointReadyAllowance:     10 * time.Second,
			ConsolidationTimeBudget: 5 * time.Second,
			ParallelGeneration:      false,
		}))
	})

	It("overrides only the options that are set", func() {
		setenv(planner.EnvMaxJointSources, "4")
		want := planner.DefaultOptions()
		want.MaxJointSources = 4
		Expect(planner.OptionsFromEnv(planner.DefaultOptions())).To(Equal(want))
	})

	DescribeTable("rejects an invalid value and returns the base options", func(name, value string) {
		setenv(planner.EnvJointReadyAllowance, "1s")
		setenv(name, value)
		base := planner.DefaultOptions()
		got, err := planner.OptionsFromEnv(base)
		Expect(err).To(MatchError(ContainSubstring(name)))
		Expect(got).To(Equal(base))
	},
		Entry("duration without a unit", planner.EnvJointReadyAllowance, "2"),
		Entry("negative duration", planner.EnvConsolidationBudget, "-1s"),
		Entry("consolidation budget without a unit", planner.EnvConsolidationBudget, "2"),
		Entry("negative ready allowance", planner.EnvJointReadyAllowance, "-5s"),
		Entry("integer", planner.EnvMaxJointSources, "eight"),
		Entry("boolean", planner.EnvParallelGeneration, "sometimes"),
		Entry("one source: a joint move deletes an in-flight NodeClaim and a node", planner.EnvMaxJointSources, "1"),
	)

	It("reports every invalid value at once", func() {
		setenv(planner.EnvConsolidationBudget, "soon")
		setenv(planner.EnvMaxJointSources, "eight")
		_, err := planner.OptionsFromEnv(planner.DefaultOptions())
		Expect(err).To(MatchError(And(ContainSubstring(planner.EnvConsolidationBudget), ContainSubstring(planner.EnvMaxJointSources))))
	})
})
