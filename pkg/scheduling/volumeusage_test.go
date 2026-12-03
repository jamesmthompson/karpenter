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

package scheduling

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
)

var _ = Describe("VolumeUsage", func() {
	It("should only use fallback limits until the driver is published", func() {
		const driver = "fake.csi.provider"
		usage := NewVolumeUsage()
		volumes := Volumes{driver: sets.New("volume-a", "volume-b")}

		usage.AddFallbackLimit(driver, 1)
		Expect(usage.ExceedsLimits(volumes)).To(HaveOccurred())

		usage.AddLimit(driver, 2)
		usage.AddFallbackLimit(driver, 1)
		Expect(usage.ExceedsLimits(volumes)).To(Succeed())

		usage.AddUnbounded(driver)
		usage.AddFallbackLimit(driver, 1)
		Expect(usage.ExceedsLimits(Volumes{driver: sets.New("volume-a", "volume-b", "volume-c")})).To(Succeed())
	})
	It("should count added volumes and use fallback limits only for unpublished drivers, without changing the usage", func() {
		const driver = "fake.csi.provider"
		usage := NewVolumeUsage()
		fallback := map[string]int{driver: 2}
		added := Volumes{driver: sets.New("volume-a")}
		Expect(usage.ExceedsLimitsWith(fallback, added, Volumes{driver: sets.New("volume-b")})).To(Succeed())
		Expect(usage.ExceedsLimitsWith(fallback, added, Volumes{driver: sets.New("volume-b", "volume-c")})).To(HaveOccurred())
		Expect(usage.ExceedsLimits(Volumes{driver: sets.New("volume-a", "volume-b", "volume-c")})).To(Succeed())

		usage.AddLimit(driver, 3)
		Expect(usage.ExceedsLimitsWith(fallback, added, Volumes{driver: sets.New("volume-b", "volume-c")})).To(Succeed())
		usage.AddUnbounded(driver)
		Expect(usage.ExceedsLimitsWith(fallback, added, Volumes{driver: sets.New("volume-b", "volume-c", "volume-d")})).To(Succeed())
	})
	It("Clone() is changed apart from the original", func() {
		const driver = "fake.csi.provider"
		a, b := &v1.Pod{}, &v1.Pod{}
		a.Name, b.Name = "a", "b"
		u := NewVolumeUsage()
		u.AddLimit(driver, 2)
		u.Add(a, Volumes{driver: sets.New("volume-a")})
		c := u.Clone()
		c.DeletePod(types.NamespacedName{Name: "a"})
		c.Add(b, Volumes{driver: sets.New("volume-b")})
		c.AddLimit(driver, 1)
		Expect(u.ExceedsLimits(Volumes{driver: sets.New("volume-c")})).To(Succeed())
		Expect(u.ExceedsLimits(Volumes{driver: sets.New("volume-b", "volume-c")})).To(HaveOccurred())
		Expect(c.ExceedsLimits(Volumes{driver: sets.New("volume-a")})).To(HaveOccurred())
		Expect(c.ExceedsLimits(Volumes{driver: sets.New("volume-b")})).To(Succeed())
	})
})
