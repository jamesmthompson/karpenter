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
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
)

// Counters for the benchmark and tests: how often checks run, how often the destinations check's conditions kept its
// pass and which condition made it simulate again, and how often a view computed each kind of value it keeps. They are
// process-wide.
//
//   - check-runs/<check>: a check ran in full (for destinations, a simulation ran).
//   - check-kept/destinations: the destinations pass's conditions held, and the simulation didn't run.
//   - destinations-rerun/<condition>: the condition that failed and ran the simulation again.
//   - view-computes/<kind>: a frozen view computed a value of kind, or the shared view a per-round one.
var counters sync.Map // string -> *atomic.Int64

func count(name string) {
	c, ok := counters.Load(name)
	if !ok {
		c, _ = counters.LoadOrStore(name, &atomic.Int64{})
	}
	c.(*atomic.Int64).Add(1)
}

func countf(format string, args ...any) { count(fmt.Sprintf(format, args...)) }

// Counters returns the counters' values.
func Counters() map[string]int64 {
	out := map[string]int64{}
	counters.Range(func(k, v any) bool {
		out[k.(string)] = v.(*atomic.Int64).Load()
		return true
	})
	return out
}

// CounterNames returns the counters' names, sorted.
func CounterNames() []string {
	var out []string
	counters.Range(func(k, _ any) bool {
		out = append(out, k.(string))
		return true
	})
	sort.Strings(out)
	return out
}

// ResetCounters sets every counter to 0.
func ResetCounters() {
	counters.Range(func(k, _ any) bool {
		counters.Delete(k)
		return true
	})
}
