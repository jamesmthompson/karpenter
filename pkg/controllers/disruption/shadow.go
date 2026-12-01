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
	"sync"
	"sync/atomic"
)

// Shadow mode is for tests only. With it on, every value the view reuses and every check result a move reuses is also
// recomputed fresh, and a mismatch is recorded. A test suite turns it on (EnableShadowMode) and fails a spec that
// recorded a mismatch (ShadowMismatches). A recomputation that races with a change to what it reads is not compared.
var (
	shadowOn         atomic.Bool
	shadowMu         sync.Mutex
	shadowMismatches []string
	shadowCompared   atomic.Int64
)

// EnableShadowMode turns shadow mode on or off. Tests only.
func EnableShadowMode(on bool) { shadowOn.Store(on) }

func shadowEnabled() bool { return shadowOn.Load() }

func shadowMismatch(format string, args ...any) {
	shadowMu.Lock()
	defer shadowMu.Unlock()
	shadowMismatches = append(shadowMismatches, fmt.Sprintf(format, args...))
}

// ShadowMismatches returns the mismatches recorded since the last call, and how many reused values and results were
// compared, and clears both.
func ShadowMismatches() ([]string, int64) {
	shadowMu.Lock()
	defer shadowMu.Unlock()
	out := shadowMismatches
	shadowMismatches = nil
	return out, shadowCompared.Swap(0)
}

// shadowBudgetRead recounts every NodePool's nodes at a budget read and records a mismatch with the kept counts.
func shadowBudgetRead(s *Reader) {
	if !shadowEnabled() {
		return
	}
	shadowCompared.Add(1)
	if err := s.ch.cluster.VerifyBudgetCounts(); err != nil {
		shadowMismatch("budget counts: %v", err)
	}
}
