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

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/events"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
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
	// claim marks a destinations failure that comes from the claim, not from the cluster: another move holds the
	// nodes. A check run again without claiming (shadow mode) doesn't see it.
	claim bool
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

// The names of the checks a move's actions require. They label FailedValidationsTotal and ConsolidationRejected
// events.
const (
	CheckSources      = "sources"
	CheckBudget       = "budget"
	CheckLimits       = "limits"
	CheckDestinations = "destinations"
	CheckBalanced     = "balanced"
	CheckEmpty        = "empty"
)

// Checks are the move's checks: those its actions require, then its method's, then the required checks that cost a
// simulation or a read of every node (destinations, balanced, empty), so that the cheaper ones stop a move first.
func (m *Move) Checks() []Check {
	first, last := lo.FilterReject(requiredChecks(m), func(c Check, _ int) bool {
		return c.Name == CheckSources || c.Name == CheckBudget || c.Name == CheckLimits
	})
	return slices.Concat(first, m.Facts.Checks, last)
}

// requiredChecks are the checks a move's actions require, the same for every method (the table in the design's
// section 1):
//   - a source: sources and budget;
//   - add-node and a source: limits;
//   - unbind-pod: destinations, before steps 1 and 2;
//   - unbind-pod under the Underutilized budget: balanced;
//   - remove-node: empty, before steps 2 and 3.
//
// A move with no source (provisioning) requires none.
func requiredChecks(m *Move) []Check {
	var out []Check
	if len(m.Sources()) > 0 {
		out = append(out, sourcesCheck, budgetCheck)
		if len(m.Launches()) > 0 {
			out = append(out, limitsCheck)
		}
	}
	if len(m.Of(UnbindPod)) > 0 {
		out = append(out, destinationsCheck)
	}
	if isBalanced(m) {
		out = append(out, balancedCheck)
	}
	if len(m.Of(RemoveNode)) > 0 {
		out = append(out, emptyCheck)
	}
	return out
}

// sources: each of the move's sources is still a candidate of its class (Reader.Sources), and its method still
// accepts it.
var sourcesCheck = Check{Name: CheckSources, Run: func(ctx context.Context, r *Reader, m *Move) error {
	current, err := r.Sources(ctx, m.Sources(), m.Facts.Class)
	if err != nil {
		return err
	}
	if m.method == nil {
		return nil
	}
	for _, c := range current {
		if ok, why := m.method.ShouldDisrupt(ctx, c); !ok {
			return Fail("node %s is no longer a candidate%s", c.Name(), lo.Ternary(why == "", "", ": "+why))
		}
	}
	return nil
}}

// budget: the NodePools' budgets for the move's budget reason still cover its sources (Budgets.covers).
var budgetCheck = Check{Name: CheckBudget, Run: func(ctx context.Context, r *Reader, m *Move) error {
	budgets, err := r.Budgets(ctx, m.Facts.Budget())
	if err != nil {
		return err
	}
	if err := budgets.covers(m.Sources(), m.Facts.Budget()); err != nil {
		return Fail("%s", err)
	}
	return nil
}}

// limits: no NodePool the move launches in is over its limits (launchesWithinLimits).
var limitsCheck = Check{Name: CheckLimits, Run: func(ctx context.Context, r *Reader, m *Move) error {
	return launchesWithinLimits(ctx, r, m)
}}

// launchesWithinLimits is provisioning.LimitsAllow for each NodePool the move launches in: it is not over its limits,
// the check Provisioner.Create makes before it creates each NodeClaim, and a static NodePool has room under its node
// limit for every static NodeClaim the move launches. The usage includes what the reader's Launched adds, so moves
// that launch in parallel don't each see the room before the other's launch.
func launchesWithinLimits(ctx context.Context, r *Reader, m *Move) error {
	for pool, launches := range lo.GroupBy(m.Launches(), func(l *Launch) string { return l.NodePoolName }) {
		np, err := r.NodePool(ctx, pool)
		if err != nil {
			return err
		}
		if np == nil {
			return Fail("NodePool %s was deleted", pool)
		}
		usage, used := r.poolUsage(pool)
		static := int64(lo.CountBy(launches, func(l *Launch) bool { return l.IsStaticNodeClaim }))
		if err := provisioning.LimitsAllow(np, usage, used, static); err != nil {
			return Fail("NodePool %s, %s", pool, err)
		}
	}
	return nil
}

// balanced: the move's savings, from current prices, still pass the Balanced rule against the NodePools' current
// totals, with its sources' current disruption cost (balancedNow).
var balancedCheck = Check{Name: CheckBalanced, Run: func(ctx context.Context, r *Reader, m *Move) error {
	approved, lowest, err := balancedNow(ctx, r, m)
	if err != nil {
		return err
	}
	if !approved {
		return Fail("the move scores %.3f, below the Balanced threshold", lowest)
	}
	return nil
}}

// empty: the move's sources hold nothing the drain would wait for (Terminator.WaitingPods, DaemonSet pods left out).
// Before step 2, a move that unbinds nothing needs every source empty already, not counting pods already terminating
// (step 3 waits for them), and a move whose drain has no deadline needs every pod on its sources evictable now
// (evictable); a repair move needs neither. Before step 3, the source about to be removed must be empty.
var emptyCheck = Check{Name: CheckEmpty, Steps: []Step{Step2, Step3}, Run: func(ctx context.Context, r *Reader, m *Move) error {
	var sources []*Candidate
	switch {
	case r.Step() == Step3 && r.Removing() != nil:
		sources = []*Candidate{r.Removing()}
	case r.Step() == Step2 && len(m.Of(UnbindPod)) == 0:
		sources = m.ActiveSources()
	case r.Step() == Step2 && m.Facts.Class != Repair:
		return evictable(ctx, r, m)
	}
	for _, src := range sources {
		node := &corev1.Node{}
		if err := r.KubeClient.Get(ctx, types.NamespacedName{Name: src.Node.Name}, node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		waiting, err := r.Terminator.WaitingPods(ctx, node, terminator.SkipDaemonSets())
		if err != nil {
			return err
		}
		if r.Step() == Step2 {
			waiting = lo.Reject(waiting, func(p *corev1.Pod, _ int) bool { return podutils.IsTerminating(p) })
		}
		if len(waiting) > 0 {
			return Fail("node %s isn't empty: pod %s is on it", node.Name, klog.KObj(waiting[0]))
		}
	}
	return nil
}}

// evictable fails when a move whose drain has no deadline couldn't empty a source now: a pod on it has do-not-disrupt,
// or a PodDisruptionBudget allows none of its evictions. The drain would wait for it with no deadline.
func evictable(ctx context.Context, r *Reader, m *Move) error {
	pdbs, err := r.PDBs(ctx)
	if err != nil {
		return err
	}
	for _, src := range m.ActiveSources() {
		if m.DrainBound(src) != nil {
			continue
		}
		sn := r.Node(src.Key())
		if sn == nil {
			continue
		}
		if _, err := sn.ValidatePodsDisruptable(ctx, r.KubeClient, pdbs, r.Clock, discardEvents{}); err != nil {
			return Fail("node %s can't be emptied now, %s", src.Name(), err)
		}
	}
	return nil
}

// StopError says which check stopped a move, before which step.
type StopError struct {
	// Check is the failing check's name; it labels metrics and events.
	Check string
	Step  Step
	Err   error
}

func (e *StopError) Error() string {
	return fmt.Sprintf("check %q failed before %s, %s", e.Check, e.Step, e.Err)
}
func (e *StopError) Unwrap() error { return e.Err }

// IsStop reports whether a check stopped the move, rather than an error carrying it out.
func IsStop(err error) bool {
	_, ok := lo.ErrorsAs[*StopError](err)
	return ok
}

// StoppedBy is the name of the check that stopped the move, or "".
func StoppedBy(err error) string {
	if e, ok := lo.ErrorsAs[*StopError](err); ok {
		return e.Check
	}
	return ""
}

// RunChecks runs the move's checks before step s, reading through r, and returns a *StopError for the first that
// fails, or the error of one that couldn't read the cluster.
func RunChecks(ctx context.Context, r *Reader, m *Move, s Step) error {
	for _, c := range m.Checks() {
		if !c.RunsBefore(s) {
			continue
		}
		countf("check-runs/%s", c.Name)
		if err := c.Run(ctx, r, m); err != nil {
			if IsFailure(err) {
				shadowCheckFailed(ctx, r, m, c, s, err)
				return &StopError{Check: c.Name, Step: s, Err: err}
			}
			return err
		}
	}
	return nil
}

// rechecked reports whether a move has a check before step 1: every move with a source.
func rechecked(m *Move) bool {
	return lo.SomeBy(m.Checks(), func(c Check) bool { return c.RunsBefore(Step1) })
}
