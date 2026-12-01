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
	"context"

	"github.com/samber/lo"
)

// Check evaluates the move's predicate before a step: the checks that run before that step, in order, each against the
// cluster as it is now. s is the execution round's snapshot; if it is nil, the first check that runs takes one. The
// first failing check stops the move with a *PredicateError naming it.
func (m *Move) Check(ctx context.Context, s *Reader, step Step) error {
	for _, c := range m.Predicate {
		if !lo.Contains(c.Steps, step) {
			continue
		}
		if s == nil && c.from != nil {
			s = c.from.Reader()
		}
		if err := m.runCheck(ctx, s, c, step); err != nil {
			return err
		}
	}
	return nil
}

// runCheck runs one check.
func (m *Move) runCheck(ctx context.Context, s *Reader, c Check, step Step) error {
	countf("check-runs/%s", c.Name)
	if err := c.Run(ctx, s, m, step); err != nil {
		if f, ok := lo.ErrorsAs[*checkFailure](err); ok {
			shadowCheckFailed(ctx, s, m, c, step, f.err)
			return &PredicateError{Check: c.Name, Step: step, Err: f.err}
		}
		return err
	}
	return nil
}
