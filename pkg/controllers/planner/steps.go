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
	goerrors "errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"go.uber.org/multierr"
	"golang.org/x/time/rate"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	terminatorevents "sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator/events"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	operatorlogging "sigs.k8s.io/karpenter/pkg/operator/logging"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// The steps of a move that removes nodes:
//
//   - Step 1 closes the sources (the disruption taint), creates the launches, marks the sources deleting and nominates
//     the existing nodes the move binds pods to. The executor runs it, after the checks before step 1.
//   - Step 2 is the unbind-pod actions: once the launches are initialized, and at least MinDrainTime after the taint,
//     each source is drained through the terminator, without deleting it.
//   - Step 3 is the remove-node actions: each source's NodeClaim is deleted as soon as the source is empty. The
//     termination controller then removes its DaemonSet pods, waits for its volumes and terminates its instance.
//
// A stop before step 1 writes nothing. A failure in step 1 removes the taints and DisruptionReason. A stop before or
// during step 2 reopens every source not yet removed: its pods come off the eviction queue, the drain's record comes
// off its NodeClaim, and the taint, DisruptionReason and deletion mark come off. Launches and evicted pods stay.

const (
	stepsBaseDelay     = 1 * time.Second
	stepsMaxDelay      = 10 * time.Second
	minRetryDuration   = 10 * time.Minute
	maxRetryDuration   = 1 * time.Hour
	retryDurationScale = 80 * time.Millisecond
	// drainingReason is the reason of the Drained=Unknown condition step 2 sets when it starts draining a source.
	drainingReason = "Draining"
)

// unrecoverable ends a move: it is stopped and its sources reopened, instead of polled again.
type unrecoverable struct{ error }

func (u *unrecoverable) Unwrap() error { return u.error }

func isUnrecoverable(err error) bool {
	_, ok := lo.ErrorsAs[*unrecoverable](err)
	return ok
}

// errDraining says a move is still in step 2: it is polled again.
var errDraining = fmt.Errorf("draining")

// errAwaitingAdmission says a move waits before step 2 while a rule holds it there (Executor.admitted): it is polled
// again. For a graceful move the wait counts against the wait for its launches (waitOrDrain).
var errAwaitingAdmission = fmt.Errorf("waiting for admission to step 2")

// CheckAdmission names the stop of a graceful move that waited for admission to step 2 (Executor.admitted) longer
// than the wait for its launches allows: it labels FailedValidationsTotal and ConsolidationRejected events as a
// check's name does.
const CheckAdmission = "admission"

// admissionTimedOut is the stop of a graceful move that has waited for admission to step 2 since its creation, for
// waited, longer than the wait for its launches allows.
func admissionTimedOut(m *Move, waited time.Duration) error {
	return &stopError{Check: CheckAdmission, Step: Step2, Err: Fail("waited %s for another move's drain under a PodDisruptionBudget", waited.Round(time.Second))}
}

// drainAbandonedError says a graceful move gave up draining its sources: its drain ran past the drain timeout
// (options.DisruptionDrainTimeout).
type drainAbandonedError struct{ timeout time.Duration }

func (e *drainAbandonedError) Error() string {
	return fmt.Sprintf("gave up draining after %s", e.timeout)
}

// Rebooter is implemented by a method whose moves hand nodes to the reboot controller (repair): step 1 of a reboot
// move calls it.
type Rebooter interface {
	Reboot(ctx context.Context, m *Move) error
}

// Steps carries out the moves the executor starts: step 1 at once, then steps 2 and 3 as a controller that polls each
// move until it completes or stops. It also names the nodes that are no method's candidates (Busy): the sources of
// moves in flight, and nodes held back.
type Steps struct {
	Clients
	recorder events.Recorder
	// reader reads for the checks before steps 2 and 3. Their destinations check claims nothing through the executor:
	// a move in step 2 is no longer executing step 1, and only moves in step 1 can count the same free capacity twice.
	reader *Reader
	// exec is the executor that starts the moves (NewExecutor sets it). It admits each move's drain; nil admits every
	// drain at once.
	exec *Executor

	mu sync.RWMutex
	// byKey maps each source of a move in flight to the move; byName maps the name of a move's first source's
	// NodeClaim, which the move is reconciled under, to the move.
	byKey   map[string]*Move
	byName  map[string]*Move
	source  chan event.TypedGenericEvent[*v1.NodeClaim]
	held    map[string]hold
	pass    uint64
	waiting map[*Move]bool
}

// NewSteps returns the steps of the moves, carried out with c.
func NewSteps(c Clients, recorder events.Recorder) *Steps {
	s := &Steps{Clients: c, recorder: recorder, byKey: map[string]*Move{}, byName: map[string]*Move{},
		source: make(chan event.TypedGenericEvent[*v1.NodeClaim], 10000), held: map[string]hold{}, waiting: map[*Move]bool{}}
	s.reader = NewReader(c, s, nil)
	return s
}

func (s *Steps) Name() string { return "planner.steps" }

func (s *Steps) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(s.Name()).
		WatchesRawSource(source.Channel(s.source, &handler.TypedEnqueueRequestForObject[*v1.NodeClaim]{})).
		WithOptions(controller.Options{
			RateLimiter: workqueue.NewTypedMaxOfRateLimiter[reconcile.Request](
				workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](stepsBaseDelay, stepsMaxDelay),
				&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(100), 1000)},
			),
			MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 100, 1000),
		}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			// The move is reconciled under its first source's NodeClaim, by name: the move may have deleted that
			// NodeClaim while it drains its other sources.
			s.mu.RLock()
			m, ok := s.byName[req.Name]
			s.mu.RUnlock()
			if !ok {
				return reconcile.Result{}, nil
			}
			return s.Reconcile(ctx, m)
		}))
}

// HasAny reports whether a move in flight has any of the nodes.
func (s *Steps) HasAny(keys ...string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return lo.SomeBy(keys, func(k string) bool { _, ok := s.byKey[k]; return ok })
}

// Moves are the moves in flight. They are shared: read them only.
func (s *Steps) Moves() []*Move {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return lo.UniqValues(s.byKey)
}

// isEmpty reports whether no move is in flight.
func (s *Steps) isEmpty() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.byKey) == 0
}

// StartPass records that a disruption pass starts, and picks up after a restart: of the nodes that no move in flight
// owns and that aren't being deleted or rebooted, it resumes those whose drain a restart interrupted (resume.go), with
// the facts of the methods of the drain's reason, and returns the others. The caller reopens those: it removes their
// disruption taint, DisruptionReason condition and drain record (ClearDrainRecords). A rebooting node keeps its
// DisruptionReason through its drain.
func (s *Steps) StartPass(ctx context.Context, nodes []*state.StateNode, methods []Method) (reopen []*state.StateNode) {
	s.mu.Lock()
	s.pass++
	s.mu.Unlock()
	left := lo.Reject(nodes, func(n *state.StateNode, _ int) bool {
		return s.HasAny(NodeKey(n)) || n.MarkedForDeletion() || n.RebootInProgress()
	})
	resumed, reopen := lo.FilterReject(left, func(n *state.StateNode, _ int) bool { return draining(n) })
	s.resume(ctx, methods, resumed...)
	return reopen
}

// maxRetryDuration bounds the wait for a move's launches: 80 ms per move in flight, between 10 minutes and an hour.
// It counts moves, as upstream documents, not their sources (P7.11): one 100-node move is one move.
func (s *Steps) maxRetryDuration() time.Duration {
	s.mu.RLock()
	n := len(s.byName)
	s.mu.RUnlock()
	return RetryDurationFor(n)
}

// RetryDurationFor is how long a move waits for its launches with n moves in flight (maxRetryDuration).
func RetryDurationFor(n int) time.Duration {
	return lo.Clamp(retryDurationScale*time.Duration(n), minRetryDuration, maxRetryDuration)
}

// MaxRetryDuration is how long a move now waits for its launches (maxRetryDuration).
func (s *Steps) MaxRetryDuration() time.Duration { return s.maxRetryDuration() }

// Start carries out step 1 of a move whose checks before step 1 passed, and queues it for steps 2 and 3:
//
//   - a move with no source (provisioning) records its bind-pod actions as scheduling decisions and creates its
//     NodeClaims, nominating its pods;
//   - a reboot move hands its node to its method (Rebooter);
//   - any other closes its sources, reserves static node counts, creates its launches, marks its sources deleting
//     and nominates its destinations.
//
// exec is told the NodeClaims the move creates (Executor.created); nil is told nothing.
func (s *Steps) Start(ctx context.Context, m *Move, exec *Executor) error {
	sources := m.Sources()
	if len(sources) == 0 {
		results := m.results()
		s.Provisioner.RecordDecisions(ctx, results)
		if len(results.NewNodeClaims) == 0 {
			return nil
		}
		names, err := s.Provisioner.CreateNodeClaims(ctx, results.NewNodeClaims,
			provisioning.WithReason(metrics.ProvisionedReason), provisioning.RecordPodNomination)
		exec.created(names, results.NewNodeClaims)
		return err
	}
	log.FromContext(ctx).WithValues(append([]any{"command", m.String()}, m.logValues()...)...).Info("disrupting node(s)")
	if m.IsReboot() {
		r, ok := m.method.(Rebooter)
		if !ok {
			return fmt.Errorf("move %s reboots a node, but its method doesn't hand nodes to the reboot controller", m.ID)
		}
		if err := r.Reboot(ctx, m); err != nil {
			return err
		}
		for _, c := range sources {
			recordDisrupted(m, c)
		}
		recordDecision(m)
		return nil
	}
	closed, err := s.close(ctx, lo.Map(m.Of(CloseNode), func(a Action, _ int) *Candidate { return a.Source }), m.Facts.Reason)
	// A move that launches goes on only if every source closed; a delete goes on with those that did. Either way a
	// source left out is opened again at once, rather than left tainted until the next pass's cleanup (P7.7).
	if err != nil && (len(m.Launches()) > 0 || len(closed) == 0) {
		return s.unclose(ctx, m, serrors.Wrap(fmt.Errorf("marking disrupted, %w", err), "command-id", m.ID))
	}
	if err != nil {
		left := lo.Reject(m.Sources(), func(c *Candidate, _ int) bool { return lo.Contains(closed, c) })
		if uerr := s.uncloseSources(ctx, left); uerr != nil {
			log.FromContext(ctx).Error(uerr, "opening the sources a delete left out")
		}
	}
	exec.withLock(func() { m.keepSources(closed) })
	m.progress.closedAt = s.Clock.Now()
	if err := s.reserveStaticNodes(ctx, m); err != nil {
		return s.unclose(ctx, m, err)
	}
	if err := s.createLaunches(ctx, m, exec); err != nil {
		// A launch that fails may be permanent: the move doesn't disrupt workloads with nowhere to go.
		s.finished(ctx, m, LaunchFailed)
		return s.unclose(ctx, m, fmt.Errorf("launching replacement nodeclaim, %w", err))
	}
	deleting := m.Sources()
	// The sources are marked deleting after the launches are created, not before: provisioning would otherwise launch
	// capacity for their pods as well.
	s.Cluster.MarkForDeletion(lo.Map(deleting, func(c *Candidate, _ int) string { return c.ProviderID() })...)
	// Nominate the existing nodes the move's bind-pod actions place pods on, so that later moves in the pass and
	// provisioning respect them.
	m.results().Record(log.IntoContext(ctx, operatorlogging.NopLogger), s.recorder, s.Cluster)
	defer recordDecision(m)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range deleting {
		s.byKey[c.Key()] = m
	}
	// The move is reconciled under its first source's NodeClaim; nothing else relies on that.
	s.byName[deleting[0].NodeClaim.Name] = m
	s.source <- event.TypedGenericEvent[*v1.NodeClaim]{Object: deleting[0].NodeClaim}
	return nil
}

// Reconcile carries out steps 2 and 3 of a move in flight, until it completes or stops.
func (s *Steps) Reconcile(ctx context.Context, m *Move) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, s.Name())
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues(m.logValues()...))
	// A move that stopped and couldn't give its sources back retries that, and nothing else.
	if m.progress.stopped {
		return s.finishStop(ctx, m)
	}
	err := s.waitOrDrain(ctx, m)
	if err == nil || isUnrecoverable(err) {
		// The drain ended, or the move stops: the rules that held it to step 2 let it go.
		s.exec.ended(m, Step2)
	}
	if err != nil && !isUnrecoverable(err) {
		return reconcile.Result{RequeueAfter: stepsBaseDelay}, nil
	}
	if err == nil {
		log.FromContext(ctx).V(1).Info("command succeeded")
		s.finished(ctx, m, Completed)
		s.complete(m)
		return reconcile.Result{}, nil
	}
	failed := lo.CountBy(m.Launches(), func(l *Launch) bool { return !l.Initialized })
	disruptionmetrics.DisruptionQueueFailuresTotal.Add(float64(failed), map[string]string{
		disruptionmetrics.DecisionLabel:          string(m.Decision()),
		metrics.ReasonLabel:                      strings.ToLower(string(m.Facts.Reason)),
		disruptionmetrics.ConsolidationTypeLabel: m.Facts.Metric,
	})
	// A source whose drain was given up stays out of disruption for as long as the drain ran, or the next pass could
	// plan it, evict a few more pods and give up again.
	if abandoned, ok := lo.ErrorsAs[*drainAbandonedError](err); ok {
		s.holdBack(m.ActiveSources(), abandoned.timeout)
		for _, c := range m.ActiveSources() {
			disruptionmetrics.DrainsAbandonedTotal.Inc(map[string]string{metrics.ReasonLabel: strings.ToLower(string(m.Facts.Reason)), metrics.NodePoolLabel: c.NodePool.Name})
		}
	}
	switch {
	case IsStop(err):
		// A check before step 2 or 3 stopped it: as a stop before step 1.
		s.checkStopped(ctx, m, err, m.ActiveSources())
	case m.launchFailed():
		s.finished(ctx, m, LaunchFailed)
	default:
		s.finished(ctx, m, Failed)
	}
	log.FromContext(ctx).Error(err, "failed terminating nodes while executing a disruption command")
	m.progress.stopped = true
	return s.finishStop(ctx, m)
}

// launchFailed reports whether the move stopped while it waited for its launches: one was deleted, or they weren't
// initialized in time.
func (m *Move) launchFailed() bool { return len(m.Launches()) > 0 && m.progress.drainStart.IsZero() }

// finished tells the move's method what became of it.
func (s *Steps) finished(ctx context.Context, m *Move, o Outcome) {
	if f, ok := m.method.(Finisher); ok {
		f.Finished(ctx, m, o)
	}
}

// finishStop gives back the sources of a move that stopped (reopen), then completes it. If reopening fails, the move
// stays in flight and is retried.
func (s *Steps) finishStop(ctx context.Context, m *Move) (reconcile.Result, error) {
	if err := s.reopen(ctx, m, m.ActiveSources()...); err != nil {
		log.FromContext(ctx).Error(err, "reopening the sources of a stopped move, retrying")
		return reconcile.Result{RequeueAfter: stepsBaseDelay}, nil
	}
	s.complete(m)
	return reconcile.Result{}, nil
}

// complete forgets a move. A move that stopped, or completed having removed nothing, unmarks the sources it didn't
// remove; those it removed, or another controller is deleting, stay marked.
func (s *Steps) complete(m *Move) {
	if m.progress.stopped || !m.RemovedAny() {
		s.Cluster.UnmarkForDeletion(lo.Map(m.ActiveSources(), func(c *Candidate, _ int) string { return c.ProviderID() })...)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range m.Sources() {
		delete(s.byKey, c.Key())
		if s.byName[c.NodeClaim.Name] == m {
			delete(s.byName, c.NodeClaim.Name)
		}
	}
}

// waitOrDrain waits until the move's launches are initialized, then drains its sources and removes each once it is
// empty (drainAndRemove).
func (s *Steps) waitOrDrain(ctx context.Context, m *Move) (err error) {
	launches := m.Launches()
	// The number of sources in flight stands for the cloud provider's traffic: the more, the longer the wait.
	retryDuration := s.maxRetryDuration()
	defer func() {
		// The retry duration bounds the wait for the launches, counted from the move's creation, as upstream bounds a
		// command until it deletes its candidates. It doesn't bound the drain. A graceful move's wait for admission to
		// step 2 counts against it too: once it runs out, the move stops (admissionTimedOut), as upstream abandons a
		// command whose validation fails. An eventual or repair move waits for admission as long as the drains it
		// waits on, as upstream's termination would wait on the PDB.
		if s.Clock.Since(m.CreatedAt) <= retryDuration {
			return
		}
		switch {
		case goerrors.Is(err, errAwaitingAdmission):
			if m.Facts.Class == Graceful {
				err = &unrecoverable{admissionTimedOut(m, s.Clock.Since(m.CreatedAt))}
			}
		case m.progress.drainStart.IsZero():
			err = &unrecoverable{serrors.Wrap(fmt.Errorf("command reached timeout, %w", err), "duration", s.Clock.Since(m.CreatedAt))}
		}
	}()
	waitErrs := make([]error, len(launches))
	for i, l := range launches {
		if l.Initialized {
			continue
		}
		nc := &v1.NodeClaim{}
		if err := s.KubeClient.Get(ctx, types.NamespacedName{Name: l.Name}, nc); err != nil {
			// The NodeClaim was deleted after an initial eventual consistency delay: it failed to launch (an
			// insufficient capacity error, or the initialization TTL expired).
			if errors.IsNotFound(err) && !s.Cluster.NodeClaimExists(l.Name) {
				return &unrecoverable{fmt.Errorf("replacement was deleted, %w", err)}
			}
			waitErrs[i] = fmt.Errorf("getting node claim, %w", err)
			continue
		}
		s.recorder.Publish(disruptionevents.Launching(nc, string(m.Facts.Reason)))
		if !nc.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeInitialized).IsTrue() {
			s.recorder.Publish(disruptionevents.WaitingOnReadiness(nc))
			waitErrs[i] = serrors.Wrap(fmt.Errorf("nodeclaim not initialized"), "NodeClaim", klog.KRef("", nc.Name))
			continue
		}
		l.Initialized = true
	}
	if err := multierr.Combine(waitErrs...); err != nil {
		return fmt.Errorf("waiting for replacement initialization, %w", err)
	}
	return s.drainAndRemove(ctx, m)
}

// drainAndRemove runs steps 2 and 3 of a move whose launches are initialized. It returns nil once no source is left to
// drain or remove, an unrecoverable error to stop the move, or another error to poll again.
func (s *Steps) drainAndRemove(ctx context.Context, m *Move) error {
	// A resumed drain runs the checks before step 2 again before it evicts more: the cluster may have changed.
	if m.progress.drainStart.IsZero() || m.progress.resumed {
		// Pods kube-scheduler bound before it saw the taint are on the node by now, as the termination controller
		// assumes after its own taint.
		if wait := termination.MinDrainTime - s.Clock.Since(m.progress.closedAt); wait > 0 {
			return fmt.Errorf("waiting %s after closing the sources", wait)
		}
		if ok, err := s.exec.admitted(ctx, m, Step2); err != nil {
			return fmt.Errorf("%w, %w", errAwaitingAdmission, err)
		} else if !ok {
			return errAwaitingAdmission
		}
		if err := RunChecks(ctx, s.reader.Before(Step2, nil), m, Step2); err != nil {
			return &unrecoverable{err}
		}
		m.progress.resumed = false
	}
	if m.progress.drainStart.IsZero() {
		if err := s.startDrain(ctx, m); err != nil {
			return err
		}
	}
	active := m.ActiveSources()
	states := make([]sourceState, len(active))
	errs := make([]error, len(active))
	workqueue.ParallelizeUntil(ctx, len(active), len(active), func(i int) {
		states[i], errs[i] = s.drainSource(ctx, m, active[i])
	})
	for i, src := range active {
		m.setSourceState(src, states[i])
		if states[i] == sourceReopened {
			s.Cluster.UnmarkForDeletion(src.ProviderID())
		}
	}
	draining := lo.CountBy(errs, func(err error) bool { return err == errDraining })
	errs = lo.Reject(errs, func(err error, _ int) bool { return err == nil || err == errDraining })
	if err := multierr.Combine(errs...); err != nil {
		if lo.SomeBy(errs, isUnrecoverable) {
			return &unrecoverable{err}
		}
		return err
	}
	if draining > 0 {
		// A graceful drain has no deadline and can wait on a PodDisruptionBudget forever, so the move gives up after the
		// timeout. An eventual or repair drain never gives up, as upstream's termination doesn't: it ends at its
		// deadline, or waits for as long as it takes if it has none.
		timeout := options.FromContext(ctx).DisruptionDrainTimeout
		if timeout > 0 && m.Facts.Class == Graceful && s.Clock.Since(m.progress.drainStart) > timeout {
			return &unrecoverable{&drainAbandonedError{timeout: timeout}}
		}
		return errDraining
	}
	disruptionmetrics.DrainDurationSeconds.Observe(s.Clock.Since(m.progress.drainStart).Seconds(), map[string]string{metrics.ReasonLabel: strings.ToLower(string(m.Facts.Reason))})
	return nil
}

// startDrain starts step 2. Each source is labeled to be excluded from external load balancers first
// (excludeFromLoadBalancers), before anything is evicted from it. A move that evicts marks each source's NodeClaim Drained=Unknown, as the termination
// controller does when it starts a drain. Then the sources are being disrupted, so their events and metrics are
// published, and the existing nodes the move places pods on are nominated again for the time the pods take to move.
func (s *Steps) startDrain(ctx context.Context, m *Move) error {
	if err := s.excludeFromLoadBalancers(ctx, m); err != nil {
		return err
	}
	if err := s.stampDeadlines(ctx, m); err != nil {
		return err
	}
	if len(m.Of(UnbindPod)) > 0 {
		sources := m.Sources()
		errs := make([]error, len(sources))
		workqueue.ParallelizeUntil(ctx, len(errs), len(errs), func(i int) { errs[i] = s.markDraining(ctx, sources[i]) })
		if err := multierr.Combine(errs...); err != nil {
			return err
		}
	}
	m.progress.drainStart = s.Clock.Now()
	for _, src := range m.Sources() {
		s.recorder.Publish(disruptionevents.Terminating(src.Node, src.NodeClaim, string(m.Facts.Reason), m.TerminateFirst.explanation())...)
		recordDisrupted(m, src)
	}
	pscheduling.Results{ExistingNodes: m.results().ExistingNodes}.Record(log.IntoContext(ctx, operatorlogging.NopLogger), s.recorder, s.Cluster)
	log.FromContext(ctx).V(1).Info("draining sources")
	return nil
}

// stampDeadlines stamps each bounded source's drain deadline, now plus its bound, on its NodeClaim's
// termination-timestamp annotation, unless the annotation is already earlier, and keeps it for the drain. The
// lifecycle controller keeps the annotation when the NodeClaim is deleted, so the deletion, or a forced deletion that
// takes over, has the same deadline. A move that stops removes it (clearDrain).
func (s *Steps) stampDeadlines(ctx context.Context, m *Move) error {
	for _, src := range m.ActiveSources() {
		bound := m.DrainBound(src)
		if bound == nil {
			continue
		}
		var deadline *time.Time
		if err := retry.OnError(retry.DefaultBackoff, errors.IsConflict, func() error {
			nc := &v1.NodeClaim{}
			if err := s.KubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
				return client.IgnoreNotFound(err)
			}
			if err := nodeclaimutils.TightenTerminationTimestampAnnotation(ctx, s.KubeClient, nc, s.Clock.Now().Add(*bound)); err != nil {
				return err
			}
			t, err := time.Parse(time.RFC3339, nc.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey])
			if err != nil {
				return err
			}
			deadline = &t
			return nil
		}); err != nil {
			return err
		}
		m.mu.Lock()
		if m.progress.deadlines == nil {
			m.progress.deadlines = map[string]*time.Time{}
		}
		m.progress.deadlines[src.Key()] = deadline
		m.mu.Unlock()
		if deadline != nil {
			s.recorder.Publish(terminatorevents.NodeTerminationGracePeriodExpiring(src.Node, deadline.Format(time.RFC3339)))
		}
	}
	return nil
}

// markDraining sets Drained=Unknown on a source's NodeClaim, unless it is already set.
func (s *Steps) markDraining(ctx context.Context, src *Candidate) error {
	return retry.OnError(retry.DefaultBackoff, errors.IsConflict, func() error {
		nc := &v1.NodeClaim{}
		if err := s.KubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
			return client.IgnoreNotFound(err)
		}
		if !nc.DeletionTimestamp.IsZero() || nc.StatusConditions().Get(v1.ConditionTypeDrained) != nil { // owned: read just now
			return nil
		}
		stored := nc.DeepCopy()
		nc.StatusConditions(status.WithClock(s.Clock)).SetUnknownWithReason(v1.ConditionTypeDrained, drainingReason, drainingReason)
		return client.IgnoreNotFound(s.KubeClient.Status().Patch(ctx, nc, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})))
	})
}

// drainSource drains one source, and removes it once it is empty. It returns the source's state, and errDraining while
// the source isn't empty. It runs for each source at once, so it changes nothing in the move.
func (s *Steps) drainSource(ctx context.Context, m *Move, src *Candidate) (sourceState, error) {
	nc := &v1.NodeClaim{}
	if err := s.KubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
		if !errors.IsNotFound(err) {
			return sourceActive, err
		}
		return sourceTakenOver, nil
	}
	// Whoever deleted the NodeClaim owns the drain: another controller did, so the move leaves the node to it.
	if !nc.DeletionTimestamp.IsZero() {
		log.FromContext(ctx).V(1).Info("another controller is deleting a source, leaving its drain to it", "NodeClaim", klog.KObj(nc))
		return sourceTakenOver, nil
	}
	if len(m.Of(UnbindPod)) > 0 {
		gone, err := s.unbind(ctx, m, src)
		if err != nil {
			return sourceActive, err
		}
		// A source whose instance is gone is removed at once, as the termination controller removes it: its pods
		// can't be evicted.
		if gone {
			if err := s.removeSource(ctx, nc); err != nil {
				return sourceActive, err
			}
			return sourceRemoved, nil
		}
	} else if leaving, err := s.onlyLeaving(ctx, src); err != nil || leaving {
		// A move that evicts nothing waits for pods that are already terminating: they are leaving on their own.
		return sourceActive, lo.Ternary(err != nil, err, errDraining)
	}
	if err := RunChecks(ctx, s.reader.Before(Step3, src), m, Step3); err != nil {
		if !IsStop(err) {
			return sourceActive, err
		}
		if len(m.Of(UnbindPod)) > 0 {
			// Only a pod that bound before kube-scheduler saw the taint can be there: the drain evicts it.
			return sourceActive, errDraining
		}
		// A move that evicts nothing doesn't evict a pod that bound before the taint: it gives the source back.
		log.FromContext(ctx).Info("source isn't empty, reopening it", "Node", klog.KObj(src.Node), "reason", err)
		if err := s.reopen(ctx, m, src); err != nil {
			return sourceActive, err
		}
		return sourceReopened, nil
	}
	if err := s.removeSource(ctx, nc); err != nil {
		return sourceActive, err
	}
	return sourceRemoved, nil
}

// unbind carries out a source's unbind-pod actions, and reports whether the source's instance is gone: it calls the
// drain, which evicts the pods one priority group at a time through the eviction queue, until the drain has nothing
// left to wait for, in upstream's order: non-critical pods, non-critical DaemonSet pods, critical pods. Critical
// DaemonSet pods, upstream's last group, are left for the termination controller after the deletion. A drain that
// would never empty the source stops the move (neverEmpties).
func (s *Steps) unbind(ctx context.Context, m *Move, src *Candidate) (bool, error) {
	node := &corev1.Node{}
	if err := s.KubeClient.Get(ctx, types.NamespacedName{Name: src.Node.Name}, node); err != nil {
		return errors.IsNotFound(err), client.IgnoreNotFound(err)
	}
	if gone, err := s.instanceGone(ctx, node); err != nil || gone {
		return gone, err
	}
	deadline := m.deadline(src)
	if err := s.neverEmpties(ctx, m, node, deadline); err != nil {
		return false, err
	}
	if err := s.Terminator.Drain(ctx, node, deadline, terminator.LeaveCriticalDaemonSets()); err != nil {
		if !terminator.IsNodeDrainError(err) {
			return false, fmt.Errorf("draining node, %w", err)
		}
		s.recorder.Publish(terminatorevents.NodeFailedToDrain(node, err))
		return false, errDraining
	}
	return false, nil
}

// instanceGone reports whether a node is not Ready and the cloud provider no longer has its instance: the termination
// controller removes such a node without draining it.
func (s *Steps) instanceGone(ctx context.Context, node *corev1.Node) (bool, error) {
	if nodeutils.GetCondition(node, corev1.NodeReady).Status == corev1.ConditionTrue {
		return false, nil
	}
	if _, err := s.CloudProvider.Get(ctx, node.Spec.ProviderID); err != nil {
		if cloudprovider.IsNodeClaimNotFoundError(err) {
			return true, nil
		}
		return false, fmt.Errorf("getting instance, %w", err)
	}
	return false, nil
}

// onlyLeaving reports whether every pod the drain would wait for on a source is already terminating, and there is one.
func (s *Steps) onlyLeaving(ctx context.Context, src *Candidate) (bool, error) {
	node := &corev1.Node{}
	if err := s.KubeClient.Get(ctx, types.NamespacedName{Name: src.Node.Name}, node); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	waiting, err := s.Terminator.WaitingPods(ctx, node, terminator.SkipDaemonSets())
	if err != nil {
		return false, err
	}
	return len(waiting) > 0 && lo.EveryBy(waiting, podutils.IsTerminating), nil
}

// removeSource is a remove-node action: it records that the source is drained and deletes its NodeClaim.
func (s *Steps) removeSource(ctx context.Context, nc *v1.NodeClaim) error {
	if !nc.StatusConditions().IsTrue(v1.ConditionTypeDrained) { // owned: read just now (drainSource)
		stored := nc.DeepCopy()
		nc.StatusConditions(status.WithClock(s.Clock)).SetTrue(v1.ConditionTypeDrained)
		if err := s.KubeClient.Status().Patch(ctx, nc, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
			return client.IgnoreNotFound(err)
		}
		// The termination controller counts only the transitions it makes, so the steps count their own.
		termination.NodesDrainedTotal.Inc(map[string]string{metrics.NodePoolLabel: nc.Labels[v1.NodePoolLabelKey]})
	}
	if err := retry.OnError(retry.DefaultBackoff, func(err error) bool { return client.IgnoreNotFound(err) != nil }, func() error {
		return s.KubeClient.Delete(ctx, nc)
	}); client.IgnoreNotFound(err) != nil {
		return err
	}
	return nil
}

// reopen gives sources back after a move stops before removing them: the load-balancer exclusion label the move added
// comes off, their pods come off the eviction queue, the drain's record comes off their NodeClaims, and the taint and
// DisruptionReason come off. A source whose NodeClaim
// another controller is deleting keeps everything: that controller owns its drain now.
func (s *Steps) reopen(ctx context.Context, m *Move, sources ...*Candidate) error {
	var open []*state.StateNode
	var errs []error
	for _, src := range sources {
		nc := &v1.NodeClaim{}
		if err := s.KubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
			errs = append(errs, client.IgnoreNotFound(err))
			continue
		}
		if !nc.DeletionTimestamp.IsZero() {
			continue
		}
		if !m.progress.drainStart.IsZero() {
			pods, err := nodeutils.GetPods(ctx, s.KubeClient, src.Node.Name)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			s.Terminator.Queue().Remove(pods...)
		}
		open = append(open, src.StateNode)
	}
	// The label goes first: a node that still has the taint is reopened again after a restart, label included.
	errs = append(errs,
		includeInLoadBalancers(ctx, s.KubeClient, lo.Reject(open, func(n *state.StateNode, _ int) bool { return m.lbLabelFound(n) })...),
		clearDrain(ctx, s.KubeClient, s.Clock, open...),
		state.RequireNoScheduleTaint(ctx, s.KubeClient, false, open...),
		state.ClearNodeClaimsCondition(ctx, s.KubeClient, s.Clock, v1.ConditionTypeDisruptionReason, open...))
	return multierr.Combine(errs...)
}

// excludedBy is the value of the load-balancer exclusion label a move adds, the termination controller's
// (Terminator.Taint).
const excludedBy = "karpenter"

// excludeFromLoadBalancers labels each source's node with node.kubernetes.io/exclude-from-external-load-balancers, as
// the termination controller does when it taints a node it deletes (Terminator.Taint), so that load balancers stop
// sending the node traffic before its pods are evicted. A node that already has the label keeps it as it is, and the
// move records that, so that reopening the node leaves the label on (includeInLoadBalancers).
func (s *Steps) excludeFromLoadBalancers(ctx context.Context, m *Move) error {
	sources := lo.Filter(m.ActiveSources(), func(c *Candidate, _ int) bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		_, recorded := m.progress.lbLabelFound[c.Key()]
		return !recorded
	})
	found := make([]*bool, len(sources))
	errs := make([]error, len(sources))
	workqueue.ParallelizeUntil(ctx, len(sources), len(sources), func(i int) {
		node := &corev1.Node{}
		if err := s.KubeClient.Get(ctx, types.NamespacedName{Name: sources[i].Node.Name}, node); err != nil {
			errs[i] = client.IgnoreNotFound(err)
			return
		}
		if _, ok := node.Labels[corev1.LabelNodeExcludeBalancers]; ok {
			found[i] = lo.ToPtr(true)
			return
		}
		stored := node.DeepCopy()
		node.Labels = lo.Assign(node.Labels, map[string]string{corev1.LabelNodeExcludeBalancers: excludedBy})
		if err := s.KubeClient.Patch(ctx, node, client.MergeFrom(stored)); err != nil {
			errs[i] = client.IgnoreNotFound(err)
			return
		}
		found[i] = lo.ToPtr(false)
	})
	m.mu.Lock()
	if m.progress.lbLabelFound == nil {
		m.progress.lbLabelFound = map[string]bool{}
	}
	for i, c := range sources {
		if found[i] != nil {
			m.progress.lbLabelFound[c.Key()] = *found[i]
		}
	}
	m.mu.Unlock()
	return multierr.Combine(errs...)
}

// lbLabelFound reports whether a source's node had the load-balancer exclusion label before the move's drain started.
func (m *Move) lbLabelFound(n *state.StateNode) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.progress.lbLabelFound[NodeKey(n)]
}

// includeInLoadBalancers removes the load-balancer exclusion label a move added from nodes that are reopened: the
// label with the value a move gives it (excludedBy). A node being deleted keeps it: its termination owns it.
func includeInLoadBalancers(ctx context.Context, kubeClient client.Client, nodes ...*state.StateNode) error {
	nodes = lo.Filter(nodes, func(n *state.StateNode, _ int) bool { return n.Node != nil })
	errs := make([]error, len(nodes))
	workqueue.ParallelizeUntil(ctx, len(nodes), len(nodes), func(i int) {
		node := &corev1.Node{}
		if err := kubeClient.Get(ctx, types.NamespacedName{Name: nodes[i].Node.Name}, node); err != nil {
			errs[i] = client.IgnoreNotFound(err)
			return
		}
		if node.Labels[corev1.LabelNodeExcludeBalancers] != excludedBy || !node.DeletionTimestamp.IsZero() {
			return
		}
		stored := node.DeepCopy()
		delete(node.Labels, corev1.LabelNodeExcludeBalancers)
		errs[i] = client.IgnoreNotFound(kubeClient.Patch(ctx, node, client.MergeFrom(stored)))
	})
	return multierr.Combine(errs...)
}

// close taints the sources and sets their NodeClaims' DisruptionReason, and returns those it closed. A static
// NodePool's NodeClaims are marked pending disruption in its state.
func (s *Steps) close(ctx context.Context, sources []*Candidate, reason v1.DisruptionReason) ([]*Candidate, error) {
	errs := make([]error, len(sources))
	workqueue.ParallelizeUntil(ctx, len(sources), len(sources), func(i int) {
		if err := state.RequireNoScheduleTaint(ctx, s.KubeClient, true, sources[i].StateNode); err != nil {
			errs[i] = serrors.Wrap(fmt.Errorf("tainting nodes, %w", err), "taint", pretty.Taint(v1.DisruptedNoScheduleTaint))
			return
		}
		nc := &v1.NodeClaim{}
		if err := retry.OnError(retry.DefaultBackoff, func(err error) bool { return client.IgnoreNotFound(err) != nil }, func() error {
			if err := s.KubeClient.Get(ctx, client.ObjectKeyFromObject(sources[i].NodeClaim), nc); err != nil {
				return err
			}
			stored := nc.DeepCopy()
			nc.StatusConditions(status.WithClock(s.Clock)).SetTrueWithReason(v1.ConditionTypeDisruptionReason, string(reason), string(reason))
			return s.KubeClient.Status().Patch(ctx, nc, client.MergeFrom(stored))
		}); err != nil {
			errs[i] = client.IgnoreNotFound(err)
		}
	})
	var closed []*Candidate
	for i, c := range sources {
		if errs[i] != nil {
			continue
		}
		closed = append(closed, c)
		if c.OwnedByStaticNodePool() {
			s.Cluster.NodePoolState.MarkNodeClaimPendingDisruption(c.NodePool.Name, c.NodeClaim.Name)
		}
	}
	return closed, multierr.Combine(errs...)
}

// unclose removes the taints and DisruptionReason conditions step 1 added, when step 1 fails after closing.
func (s *Steps) unclose(ctx context.Context, m *Move, err error) error {
	return serrors.Wrap(multierr.Combine(err, s.uncloseSources(ctx, m.Sources())), "command-id", m.ID)
}

// uncloseSources removes the sources' taint and DisruptionReason.
func (s *Steps) uncloseSources(ctx context.Context, sources []*Candidate) error {
	nodes := lo.Map(sources, func(c *Candidate, _ int) *state.StateNode { return c.StateNode })
	return multierr.Combine(state.RequireNoScheduleTaint(ctx, s.KubeClient, false, nodes...),
		state.ClearNodeClaimsCondition(ctx, s.KubeClient, s.Clock, v1.ConditionTypeDisruptionReason, nodes...))
}

// createLaunches creates the move's NodeClaims, and tells exec (Executor.created).
func (s *Steps) createLaunches(ctx context.Context, m *Move, exec *Executor) error {
	launches := m.Launches()
	ncs := lo.Map(launches, func(l *Launch, _ int) *pscheduling.NodeClaim { return l.NodeClaim })
	names, err := s.Provisioner.CreateNodeClaims(ctx, ncs, provisioning.WithReason(strings.ToLower(string(m.Facts.Reason))))
	exec.created(names, ncs)
	if err != nil {
		return err
	}
	if len(names) != len(launches) {
		return serrors.Wrap(fmt.Errorf("expected replacement count did not equal actual replacement count"), "expected-count", len(launches), "actual-count", len(names))
	}
	for i, name := range names {
		launches[i].Name = name
	}
	return nil
}

// clearDrain removes what draining a source writes on its NodeClaim, the termination-timestamp annotation and the
// Drained condition, from the NodeClaims of nodes that are reopened. A NodeClaim that is being deleted keeps both: its
// deletion owns the drain, and the termination controller reads them.
func clearDrain(ctx context.Context, kubeClient client.Client, clk clock.Clock, nodes ...*state.StateNode) error {
	nodes = lo.Filter(nodes, func(n *state.StateNode, _ int) bool { return n.NodeClaim != nil })
	errs := make([]error, len(nodes))
	workqueue.ParallelizeUntil(ctx, len(nodes), len(nodes), func(i int) {
		errs[i] = retry.OnError(retry.DefaultBackoff, errors.IsConflict, func() error {
			nc := &v1.NodeClaim{}
			if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(nodes[i].NodeClaim), nc); err != nil {
				return client.IgnoreNotFound(err)
			}
			if !nc.DeletionTimestamp.IsZero() {
				return nil
			}
			if _, ok := nc.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]; ok {
				stored := nc.DeepCopy()
				delete(nc.Annotations, v1.NodeClaimTerminationTimestampAnnotationKey)
				if err := kubeClient.Patch(ctx, nc, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
					return client.IgnoreNotFound(err)
				}
			}
			stored := nc.DeepCopy()
			_ = nc.StatusConditions(status.WithClock(clk)).Clear(v1.ConditionTypeDrained)
			if !equality.Semantic.DeepEqual(stored, nc) {
				return client.IgnoreNotFound(kubeClient.Status().Patch(ctx, nc, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})))
			}
			return nil
		})
	})
	return multierr.Combine(errs...)
}

// recordDisrupted records the per-NodeClaim and per-pod disruption metrics for a source the move is disrupting.
func recordDisrupted(m *Move, c *Candidate) {
	policy := ""
	if m.Facts.Metric != "" {
		policy = pretty.ToSnakeCase(string(c.NodePool.Spec.Disruption.ConsolidationPolicy))
	}
	labels := map[string]string{
		metrics.ReasonLabel:              strings.ToLower(string(m.Facts.Reason)),
		metrics.NodePoolLabel:            c.NodeClaim.Labels[v1.NodePoolLabelKey],
		metrics.CapacityTypeLabel:        c.NodeClaim.Labels[v1.CapacityTypeLabelKey],
		metrics.ConsolidationPolicyLabel: policy,
		metrics.TerminationModeLabel:     nodeclaimutils.DisruptionTerminationMode(c.NodeClaim),
	}
	metrics.NodeClaimsDisruptedTotal.Inc(labels)
	metrics.PodsDisruptionInitiatedTotal.Add(float64(len(c.reschedulablePods)), labels)
	if r, ok := m.method.(Reporter); ok {
		r.Disrupted(m, c)
	}
}

// recordDecision counts a move whose step 1 is done.
func recordDecision(m *Move) {
	for _, pool := range lo.Uniq(lo.Map(m.Sources(), func(c *Candidate, _ int) string { return c.NodePool.Name })) {
		disruptionmetrics.NodepoolDecisionsPerformed.Inc(map[string]string{metrics.NodePoolLabel: pool, disruptionmetrics.DecisionLabel: string(m.Decision()),
			metrics.ReasonLabel: strings.ToLower(string(m.Facts.Reason)), disruptionmetrics.ConsolidationTypeLabel: m.Facts.Metric})
		if m.TerminateFirst != "" {
			disruptionmetrics.TerminateFirstDecisionsTotal.Inc(map[string]string{metrics.NodePoolLabel: pool, metrics.ReasonLabel: strings.ToLower(string(m.Facts.Reason)),
				disruptionmetrics.TerminateFirstReasonLabel: string(m.TerminateFirst)})
		}
	}
	disruptionmetrics.DecisionsPerformedTotal.Inc(map[string]string{disruptionmetrics.DecisionLabel: string(m.Decision()), metrics.ReasonLabel: strings.ToLower(string(m.Facts.Reason)),
		disruptionmetrics.ConsolidationTypeLabel: m.Facts.Metric})
}
