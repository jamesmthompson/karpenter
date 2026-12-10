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
	"context"
	"errors"
	"fmt"
	"slices"

	"sigs.k8s.io/karpenter/pkg/events"
)

// Step is a stage of executing a move. Step 1 closes the sources, creates the launches, marks the sources deleting
// and nominates the existing nodes the move binds pods to. Step 2 waits for the launches to initialize, then drains
// each source. Step 3 removes each source once it is empty.
type Step int

const (
	Step1 Step = iota + 1
	Step2
	Step3
)

func (s Step) String() string { return fmt.Sprintf("step %d", int(s)) }

// Check is a named condition, evaluated again against the cluster as it is then, before the steps it lists. A
// failing check stops the move.
type Check struct {
	Name string
	// Steps are the steps the check runs before; nil means before step 1 only.
	Steps []Step
	// Run returns nil, a *Failure, or an error reading the cluster.
	Run func(ctx context.Context, r *Reader, m *Move) error
}

// RunsBefore reports whether the check runs before step s.
func (c Check) RunsBefore(s Step) bool {
	if len(c.Steps) == 0 {
		return s == Step1
	}
	return slices.Contains(c.Steps, s)
}

// Failure is a check's verdict that the move must not go on. Any other error from a check is an error reading the
// cluster.
type Failure struct {
	msg    string
	events []events.Event
}

// Fail is a failed check, with its reason in plain words.
func Fail(format string, args ...any) *Failure { return &Failure{msg: fmt.Sprintf(format, args...)} }

func (f *Failure) Error() string { return f.msg }

// Publish attaches events published when the check fails at planning only; before a step, a failing check stops the
// move and publishes the move's own events.
func (f *Failure) Publish(evts ...events.Event) *Failure {
	f.events = append(f.events, evts...)
	return f
}

// Events are the events Publish attached.
func (f *Failure) Events() []events.Event { return f.events }

// IsFailure reports whether err is a check's Failure, not an error reading the cluster.
func IsFailure(err error) bool {
	var f *Failure
	return errors.As(err, &f)
}
