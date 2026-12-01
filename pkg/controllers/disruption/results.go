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

// destinationsPass is the move's last destinations pass, or nil.
func (m *Move) destinationsPass() *destinationsPass {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.destinations
}

func (m *Move) setDestinationsPass(p *destinationsPass) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.destinations = p
}

func (m *Move) setCheckedScore(score float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checkedScore = &score
}

// CheckedScore is the lowest Balanced score the move's balanced check last found. It is false before the check has run,
// or when the move has no checked NodePool.
func (m *Move) CheckedScore() (float64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return lo.FromPtr(m.checkedScore), m.checkedScore != nil
}

// Check evaluates the move's predicate before a step: the checks that run before that step, in order, each against the
// cluster as it is now. s is the execution round's snapshot; if it is nil, the first check that runs takes one. The
// first failing check stops the move with a *PredicateError naming it.
func (m *Move) Check(ctx context.Context, s *Snapshot, step Step) error {
	for _, c := range m.Predicate {
		if !lo.Contains(c.Steps, step) {
			continue
		}
		if s == nil && c.from != nil {
			s = c.from.Snapshot()
			s.v.sync(ctx, c.from.kubeClient)
		}
		if err := m.runCheck(ctx, s, c, step); err != nil {
			return err
		}
	}
	return nil
}

// runCheck runs one check. The destinations check counts its own runs: those that simulate (check-runs) and those its
// conditions kept (check-kept).
func (m *Move) runCheck(ctx context.Context, s *Snapshot, c Check, step Step) error {
	if c.Name != CheckDestinations {
		countf("check-runs/%s", c.Name)
	}
	if err := c.Run(ctx, s, m, step); err != nil {
		if f, ok := lo.ErrorsAs[*checkFailure](err); ok {
			return &PredicateError{Check: c.Name, Step: step, Err: f.err}
		}
		return err
	}
	return nil
}
