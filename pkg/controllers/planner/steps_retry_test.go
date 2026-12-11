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

package planner

import (
	"fmt"
	"testing"
)

// TestRetryDurationCountsMoves: the wait for a move's launches scales with the moves in flight, not their sources, so
// one 10,000-source move waits as one move does.
// Properties: P7.11
func TestRetryDurationCountsMoves(t *testing.T) {
	s := &Steps{byKey: map[string]*Move{}, byName: map[string]*Move{}}
	m := &Move{}
	for i := range 10000 {
		s.byKey[fmt.Sprint("node-", i)] = m
	}
	s.byName["node-0"] = m
	if got, want := s.maxRetryDuration(), RetryDurationFor(1); got != want {
		t.Errorf("maxRetryDuration() = %v with one move of 10,000 sources, want %v", got, want)
	}
}
