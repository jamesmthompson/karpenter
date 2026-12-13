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

// This file is how the framework holds every move to its rules. A rule that holds for every move it applies to is a
// moveRule, written in a file of its own and listed in moveRules: what it checks before each step, and what planning
// applies of it. A rule that moves executing together could break also keeps a state in the executor (ruleStates,
// executor.go). The file also has the mechanism of the checks: running them before a step (RunChecks), the delay
// before the first, and what follows a check that stops a move (checkStopped).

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

	"sigs.k8s.io/controller-runtime/pkg/log"

	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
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

// runsBefore reports whether the check runs before step s.
func (c Check) runsBefore(s Step) bool {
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

// IsFailure reports whether err is a check's Failure, not an error reading the cluster.
func IsFailure(err error) bool {
	var f *Failure
	return errors.As(err, &f)
}

// The names of the checks of the rules in this file. Each other rule names its check in its own file. A check's name
// labels FailedValidationsTotal and ConsolidationRejected events.
const (
	CheckSources = "sources"
	CheckEmpty   = "empty"
)

// moveRule is a rule every move it applies to is held to. Each is written in a file of its own and listed in
// moveRules; the framework calls its hooks, and a rule leaves out those it doesn't need:
//   - applies says whether a move is held to the rule, from its actions and facts, so a method never lists a rule.
//   - check is its check, run before each step in steps (nil: step 1). A late check costs a simulation or a read of
//     every node, so it runs after the method's own checks, and the cheaper ones stop a move first.
//   - At planning: read, once in the pass for each budget reason, before the first round executes; start, as a plan
//     starts, against the moves before it, where false means the method doesn't generate; allows, on deleting
//     sources, before any simulation (Plan.Allows, with m the delete); judge, on a move (Plan.Add, and Takes with
//     publish false); took, on a move Plan.Add took.
type moveRule struct {
	name    string
	applies func(m *Move) bool
	check   func(ctx context.Context, r *Reader, m *Move) error
	steps   []Step
	late    bool
	read    func(ctx context.Context, ps *Pass, f Facts) error
	start   func(ctx context.Context, p *Plan, before []*Move) (bool, error)
	allows  func(ctx context.Context, p *Plan, m *Move) bool
	judge   func(ctx context.Context, p *Plan, m *Move, publish bool) bool
	took    func(p *Plan, m *Move)
}

// moveRules are the rules every move is held to, in the order their checks run (the table in the design's section 1):
//   - a source: sources, then each counted rule (counts.go: the budget, ...);
//   - a cap on what the move launches: launch-price (launchprice.go);
//   - add-node and a source: limits (limits.go);
//   - unbind-pod: destinations, before steps 1 and 2 (destinations.go);
//   - unbind-pod under the Underutilized budget: balanced (balanced.go);
//   - remove-node: empty, before steps 2 and 3.
//
// A move with no source (provisioning) is held to none. A test that changes countedRules builds them again.
var moveRules = buildMoveRules()

func buildMoveRules() []moveRule {
	return slices.Concat([]moveRule{sourcesRule}, lo.Map(countedRules, countedMoveRule), []moveRule{launchPriceRule, limitsRule, destinationsRule, balancedRule, emptyRule})
}

// hasSources applies a rule to a move with a source.
func hasSources(m *Move) bool { return len(m.Sources()) > 0 }

// Checks are the move's checks: those of the rules it is held to, then its method's, then the late ones.
func (m *Move) Checks() []Check {
	var early, late []Check
	for _, r := range moveRules {
		if r.check == nil || !r.applies(m) {
			continue
		}
		c := Check{Name: r.name, Steps: r.steps, Run: r.check}
		if r.late {
			late = append(late, c)
		} else {
			early = append(early, c)
		}
	}
	return slices.Concat(early, m.Facts.Checks, late)
}

// sourcesRule: each of the move's sources is still a candidate of its class (Reader.Sources), and its method still
// accepts it.
var sourcesRule = moveRule{name: CheckSources, applies: hasSources, check: func(ctx context.Context, r *Reader, m *Move) error {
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

// Sources returns the current candidate of each of a move's sources, in order, or a Failure saying why the first
// that no longer is one isn't. Like a listing, it reads the NodePools, PDBs and time once for all of them.
func (r *Reader) Sources(ctx context.Context, sources []*Candidate, class Class) ([]*Candidate, error) {
	in, err := r.listing(ctx)
	if err != nil {
		return nil, err
	}
	return r.sourcesIn(ctx, sources, class, in)
}

// sourcesIn is Sources against a listing already read.
func (r *Reader) sourcesIn(ctx context.Context, sources []*Candidate, class Class, in *listing) ([]*Candidate, error) {
	out := make([]*Candidate, 0, len(sources))
	for _, src := range sources {
		sn := r.Node(src.Key())
		if sn == nil {
			return nil, Fail("node %s no longer exists", src.Key())
		}
		c, why := r.candidate(ctx, sn, class, in)
		if c == nil {
			return nil, Fail("%s", why)
		}
		out = append(out, c)
	}
	return out, nil
}

// emptyRule: the move's sources hold nothing the drain would wait for (Terminator.WaitingPods, DaemonSet pods left out).
// Before step 2, a move that unbinds nothing needs every source empty already, not counting pods already terminating
// (step 3 waits for them), and a move whose drain has no deadline needs every pod on its sources evictable now
// (evictable, blocked.go); a repair move needs neither. Before step 3, the source about to be removed must be empty.
var emptyRule = moveRule{name: CheckEmpty, applies: func(m *Move) bool { return len(m.Of(RemoveNode)) > 0 }, steps: []Step{Step2, Step3},
	late: true, check: emptyCheck}

func emptyCheck(ctx context.Context, r *Reader, m *Move) error {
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
}

// stopError says which check stopped a move, before which step.
type stopError struct {
	// Check is the failing check's name; it labels metrics and events.
	Check string
	Step  Step
	Err   error
}

func (e *stopError) Error() string {
	return fmt.Sprintf("check %q failed before %s, %s", e.Check, e.Step, e.Err)
}
func (e *stopError) Unwrap() error { return e.Err }

// IsStop reports whether a check stopped the move, rather than an error carrying it out.
func IsStop(err error) bool {
	_, ok := lo.ErrorsAs[*stopError](err)
	return ok
}

// StoppedBy is the name of the check that stopped the move, or "".
func StoppedBy(err error) string {
	if e, ok := lo.ErrorsAs[*stopError](err); ok {
		return e.Check
	}
	return ""
}

// RunChecks runs the move's checks before step s, reading through r, and returns a *StopError for the first that
// fails, or the error of one that couldn't read the cluster.
func RunChecks(ctx context.Context, r *Reader, m *Move, s Step) error {
	for _, c := range m.Checks() {
		if !c.runsBefore(s) {
			continue
		}
		countf("check-runs/%s", c.Name)
		if err := c.Run(ctx, r, m); err != nil {
			if IsFailure(err) {
				shadowCheckFailed(ctx, r, m, c, s, err)
				return &stopError{Check: c.Name, Step: s, Err: err}
			}
			return err
		}
	}
	return nil
}

// rechecked reports whether a move has a check before step 1: every move with a source.
func rechecked(m *Move) bool {
	return lo.SomeBy(m.Checks(), func(c Check) bool { return c.runsBefore(Step1) })
}

// Before returns a reader for the checks before step s; for step 3, src is the source about to be removed.
func (r *Reader) Before(s Step, src *Candidate) *Reader {
	b := *r
	b.step, b.removing = s, src
	return &b
}

// Step is the step the checks reading through the reader run before: Step1 at planning.
func (r *Reader) Step() Step { return r.step }

// Removing is the source step 3 is about to remove, or nil before any other step.
func (r *Reader) Removing() *Candidate { return r.removing }

// ownChecksPass runs the method's checks before step 1 on m at planning, publishing a failing check's events if
// publish.
func (p *Plan) ownChecksPass(ctx context.Context, m *Move, publish bool) bool {
	for _, c := range p.facts.Checks {
		if !c.runsBefore(Step1) {
			continue
		}
		err := c.Run(ctx, p.pass.reader, m)
		if err == nil {
			continue
		}
		if f, ok := lo.ErrorsAs[*Failure](err); ok {
			if publish {
				p.pass.recorder.Publish(f.events...)
			}
			log.FromContext(ctx).V(1).Info("not proposing a move, a check failed", "check", c.Name, "move", m.String(), "reason", err)
		} else {
			log.FromContext(ctx).Error(err, "failed running a check", "check", c.Name)
		}
		return false
	}
	return true
}

// waitDelay waits until the move's delay has passed since it was generated, or the context ends. The delay is a check
// that the cluster has settled: the move's first check runs after it. The move's creation time is then when its wait
// ended.
func (e *Executor) waitDelay(ctx context.Context, m *Move) error {
	clk := e.base.Clock
	start := lo.Ternary(m.CreatedAt.IsZero(), clk.Now(), m.CreatedAt)
	if d := start.Add(m.Facts.Delay).Sub(clk.Now()); d > 0 {
		select {
		case <-ctx.Done():
		case <-clk.After(d):
		}
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("interrupted while waiting, %w", err)
	}
	m.CreatedAt = clk.Now()
	return nil
}

// checkStopped is what follows a check stopping a move, before any step: the stop is reported (reportStopped), the
// move's method is told, and sources yield the next pass to the other candidates.
func (s *Steps) checkStopped(ctx context.Context, m *Move, err error, sources []*Candidate) {
	reportStopped(s.recorder, m, err)
	s.finished(ctx, m, Stopped)
	s.yieldNextPass(sources)
}

// yieldNextPass keeps the sources of a move a check stopped out of the next pass. Methods list their candidates in a
// fixed order, so without it a source whose move a check stops on every pass would head its NodePool's list for good,
// and the budget would never reach the others.
func (s *Steps) yieldNextPass(sources []*Candidate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range sources {
		h := s.held[c.Key()]
		h.throughPass = s.pass + 1
		s.held[c.Key()] = h
	}
}

// reportStopped reports a consolidation move a check stopped, before step 1, 2 or 3: it is counted in
// FailedValidationsTotal, and its sources get ConsolidationRejected events naming the failing check.
func reportStopped(recorder events.Recorder, m *Move, err error) {
	if m.Facts.Metric == "" {
		return
	}
	disruptionmetrics.FailedValidationsTotal.Inc(map[string]string{disruptionmetrics.ConsolidationTypeLabel: m.Facts.Metric})
	for _, c := range m.Sources() {
		recorder.Publish(disruptionevents.ConsolidationRejected(c.Node, c.NodeClaim, m.stringForNode(c), StoppedBy(err), m.Savings())...)
	}
}
