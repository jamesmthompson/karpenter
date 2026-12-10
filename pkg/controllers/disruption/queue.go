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
	stderrors "errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"go.uber.org/multierr"
	"golang.org/x/time/rate"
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

	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	operatorlogging "sigs.k8s.io/karpenter/pkg/operator/logging"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

const (
	queueBaseDelay          = 1 * time.Second
	queueMaxDelay           = 10 * time.Second
	minRetryDuration        = 10 * time.Minute
	maxRetryDuration        = 1 * time.Hour
	maxConcurrentReconciles = 100
	retryDurationScale      = 80 * time.Millisecond
)

type UnrecoverableError struct {
	error
}

func NewUnrecoverableError(err error) *UnrecoverableError {
	return &UnrecoverableError{error: err}
}

func IsUnrecoverableError(err error) bool {
	if err == nil {
		return false
	}
	var unrecoverableError *UnrecoverableError
	return stderrors.As(err, &unrecoverableError)
}

func (q *Queue) GetMaxRetryDuration() time.Duration {
	q.RLock()
	numCommands := len(q.ProviderIDToMove)
	q.RUnlock()
	retryDuration := retryDurationScale * time.Duration(numCommands)
	return lo.Clamp(retryDuration, minRetryDuration, maxRetryDuration)
}

// hold is how long a node is held back: until a time, and through a pass.
type hold struct {
	until       time.Time
	throughPass uint64
}

type Queue struct {
	sync.RWMutex
	ProviderIDToMove map[string]*Move // providerID -> move, maps a source node to the move disrupting it
	// moveByName maps the name of each move's first source's NodeClaim, which the move is reconciled under, to the move.
	moveByName  map[string]*Move
	source      chan event.TypedGenericEvent[*v1.NodeClaim]
	kubeClient  client.Client
	recorder    events.Recorder
	cluster     *state.Cluster
	clock       clock.Clock
	provisioner *provisioning.Provisioner
	backoff     *nodepoolbackoff.State
	// rebootHistory records the reboots the queue hands off. Repair reads it to escalate repeated reboots.
	rebootHistory *RebootHistory
	// terminator drains a move's sources before they are deleted, through the eviction queue the termination
	// controller shares.
	terminator *terminator.Terminator
	// cloudProvider tells whether a source's instance is gone, in which case it isn't drained.
	cloudProvider cloudprovider.CloudProvider
	// heldBack are the nodes, by provider ID, that are not candidates for a while: a move gave up their drain, or a
	// check stopped their move.
	heldBack map[string]hold
	// pass counts the disruption passes.
	pass uint64
}

// NewQueue creates a queue that will asynchronously orchestrate disruption commands
func NewQueue(kubeClient client.Client, recorder events.Recorder, cluster *state.Cluster, clock clock.Clock,
	provisioner *provisioning.Provisioner, backoff *nodepoolbackoff.State, terminator *terminator.Terminator,
	cloudProvider cloudprovider.CloudProvider,
) *Queue {
	queue := &Queue{
		// nolint:staticcheck
		// We need to implement a deprecated interface since Move currently doesn't implement "comparable"
		source:           make(chan event.TypedGenericEvent[*v1.NodeClaim], 10000),
		ProviderIDToMove: map[string]*Move{},
		moveByName:       map[string]*Move{},
		heldBack:         map[string]hold{},
		kubeClient:       kubeClient,
		recorder:         recorder,
		cluster:          cluster,
		clock:            clock,
		provisioner:      provisioner,
		backoff:          backoff,
		rebootHistory:    newRebootHistory(clock),
		terminator:       terminator,
		cloudProvider:    cloudProvider,
	}
	return queue
}

func (q *Queue) Name() string {
	return "disruption.queue"
}

func (q *Queue) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(q.Name()).
		WatchesRawSource(source.Channel(q.source, &handler.TypedEnqueueRequestForObject[*v1.NodeClaim]{})).
		WithOptions(controller.Options{
			RateLimiter: workqueue.NewTypedMaxOfRateLimiter[reconcile.Request](
				workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](queueBaseDelay, queueMaxDelay),
				&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(100), 1000)},
			),
			MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 100, 1000),
		}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			// The move is reconciled under its first source's NodeClaim, by name: the move may have deleted that
			// NodeClaim while it drains its other sources.
			q.RLock()
			m, exists := q.moveByName[req.Name]
			q.RUnlock()
			if !exists {
				log.FromContext(ctx).Error(fmt.Errorf("no command found"), "")
				return reconcile.Result{}, nil
			}
			return q.reconcileMove(ctx, m)
		}))
}

// Reconcile reconciles the move that has nodeClaim as a source.
func (q *Queue) Reconcile(ctx context.Context, nodeClaim *v1.NodeClaim) (reconcile.Result, error) {
	q.RLock()
	m, exists := q.ProviderIDToMove[nodeClaim.Status.ProviderID]
	q.RUnlock()
	if !exists {
		log.FromContext(ctx).Error(fmt.Errorf("no command found"), "")
		return reconcile.Result{}, nil
	}
	return q.reconcileMove(ctx, m)
}

func (q *Queue) reconcileMove(ctx context.Context, m *Move) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, q.Name())
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues(m.LogValues()...))

	// A move that stopped and couldn't give its sources back retries that, and nothing else: its sources stay in the
	// queue, so the pass cleanup doesn't take them for a drain a restart interrupted and resume it.
	if m.progress.stopped {
		return q.finishStop(ctx, m)
	}
	err := q.waitOrTerminate(ctx, m)
	if err != nil {
		// If recoverable, re-queue and try again.
		if !IsUnrecoverableError(err) {
			return reconcile.Result{RequeueAfter: queueBaseDelay}, nil
		}
		// If the command failed, bail on the action.
		// 1. Emit metrics for launch failures
		// 2. Ensure cluster state no longer thinks these nodes are deleting
		// 3. Remove it from the Queue's internal data structure
		failedLaunches := lo.Filter(m.Launches(), func(r *Replacement, _ int) bool {
			return !r.Initialized
		})
		DisruptionQueueFailuresTotal.Add(float64(len(failedLaunches)), map[string]string{
			decisionLabel:          string(m.Decision()),
			metrics.ReasonLabel:    strings.ToLower(string(m.Reason())),
			ConsolidationTypeLabel: m.ConsolidationType(),
		})
		// The sources the move hasn't deleted are reopened. A source whose drain was given up stays out of disruption
		// for as long as the drain ran, or the next pass could plan it, evict a few more pods and give up again.
		if abandoned, ok := abandonedDrain(err); ok {
			q.holdBack(m.activeSources(), abandoned.timeout)
			for _, c := range m.activeSources() {
				DrainsAbandonedTotal.Inc(map[string]string{metrics.ReasonLabel: strings.ToLower(string(m.Reason())), metrics.NodePoolLabel: c.NodePool.Name})
			}
		}
		// A check before step 2 (or the empty check) stopped it: report it as a stop before step 1 is reported, and
		// its sources yield the next pass to the other candidates, as at a stop before step 1.
		if u, ok := lo.ErrorsAs[*UnrecoverableError](err); ok && IsPredicateError(u.error) {
			reportStopped(q.recorder, m, u.error)
			q.yieldNextPass(m.activeSources())
		}
		log.FromContext(ctx).Error(err, "failed terminating nodes while executing a disruption command")
	} else {
		log.FromContext(ctx).V(1).Info("command succeeded")
		// A move succeeds if it removed a source; it may have given back every source instead.
		m.succeeded = m.removedAny()
	}
	// Record the outcome against per-NodePool drift back-off. A successful drift replacement resets the pool; a
	// replacement that failed to launch (deleted by an ICE or the initialization TTL, or not initialized by the timeout)
	// arms or escalates its back-off. Any other stop (a check before step 2, a do-not-disrupt pod, a drain given up)
	// isn't a launch failure and records nothing.
	if m.Reason() == v1.DisruptionReasonDrifted && (err == nil || launchFailed(m, err)) {
		q.observeDriftOutcome(ctx, m, m.succeeded)
	}
	if err != nil {
		m.progress.stopped = true
		return q.finishStop(ctx, m)
	}
	q.completeMove(m)
	return reconcile.Result{}, nil
}

// finishStop gives back the sources of a move that stopped (reopen), and then completes the move. If reopening fails,
// the move stays in the queue and the queue tries again.
func (q *Queue) finishStop(ctx context.Context, m *Move) (reconcile.Result, error) {
	if err := q.reopen(ctx, m, m.activeSources()...); err != nil {
		log.FromContext(ctx).Error(err, "reopening the sources of a stopped move, retrying")
		return reconcile.Result{RequeueAfter: queueBaseDelay}, nil
	}
	q.completeMove(m)
	return reconcile.Result{}, nil
}

// launchFailed reports whether an unrecoverable error stopped a move while it waited for its replacements: one was
// deleted, or they weren't initialized by the timeout. Its checks before step 2 run only after they are initialized.
func launchFailed(m *Move, err error) bool {
	u, ok := lo.ErrorsAs[*UnrecoverableError](err)
	return ok && len(m.Launches()) > 0 && m.progress.drainStart.IsZero() && !IsPredicateError(u.error)
}

// observeDriftOutcome updates the per-NodePool drift back-off tracker for a completed drift
// move. Per the single-NodePool-per-move invariant, the key is the move's source NodePool.
func (q *Queue) observeDriftOutcome(ctx context.Context, m *Move, succeeded bool) {
	if !options.FromContext(ctx).FeatureGates.NodePoolDriftBackoff || q.backoff == nil {
		return
	}
	sources := m.Sources()
	if len(sources) == 0 || sources[0].NodePool == nil {
		panic(fmt.Sprintf("drift move %s has no source NodePool", m.ID))
	}
	nodePool := sources[0].NodePool
	if succeeded {
		// A delete-only drift move can succeed by placing pods on existing capacity, which
		// doesn't demonstrate that replacement capacity has recovered.
		if len(m.Launches()) > 0 {
			q.backoff.Reset(nodePool.Name)
		}
		return
	}
	if !q.backoff.Fail(nodePool, m.CreatedAt) {
		return
	}
	DriftBackoffsTotal.Inc(map[string]string{metrics.NodePoolLabel: nodePool.Name})
	level, until, _ := q.backoff.GetBackoff(nodePool)
	log.FromContext(ctx).V(1).Info("backing off drift disruption for nodepool", "NodePool", klog.KObj(nodePool), "level", level, "until", until)
}

// waitOrTerminate waits until the move's new NodeClaims are initialized, then drains its sources and removes each
// once it is empty (drainAndRemove).
func (q *Queue) waitOrTerminate(ctx context.Context, m *Move) (err error) {
	launches := m.Launches()
	// We use the number of commands in the queue as a proxy for cloud provider traffic.
	// As the number of commands increase, we expect more delays and scale the retry duration accordingly.
	retryDuration := q.GetMaxRetryDuration()
	// Wrap an error in an unrecoverable error if it timed out
	defer func() {
		// The retry duration bounds the wait for the replacements, not the drain.
		if m.progress.drainStart.IsZero() && q.clock.Since(m.CreatedAt) > retryDuration {
			err = NewUnrecoverableError(serrors.Wrap(fmt.Errorf("command reached timeout, %w", err), "duration", q.clock.Since(m.CreatedAt)))
		}
	}()
	waitErrs := make([]error, len(launches))
	for i := range launches {
		// If we know the node claim is Initialized, no need to check again.
		if launches[i].Initialized {
			continue
		}
		// Get the nodeclaim
		nodeClaim := &v1.NodeClaim{}
		if err := q.kubeClient.Get(ctx, types.NamespacedName{Name: launches[i].Name}, nodeClaim); err != nil {
			// The NodeClaim got deleted after an initial eventual consistency delay
			// This means that there was an ICE error or the Node initializationTTL expired
			// In this case, the error is unrecoverable, so don't requeue.
			if errors.IsNotFound(err) && !q.cluster.NodeClaimExists(launches[i].Name) {
				return NewUnrecoverableError(fmt.Errorf("replacement was deleted, %w", err))
			}
			waitErrs[i] = fmt.Errorf("getting node claim, %w", err)
			continue
		}
		// We emitted this event when disruption was blocked on launching/termination.
		// This does not block other forms of deprovisioning, but we should still emit this.
		q.recorder.Publish(disruptionevents.Launching(nodeClaim, string(m.Reason())))
		initializedStatus := nodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeInitialized)
		if !initializedStatus.IsTrue() {
			q.recorder.Publish(disruptionevents.WaitingOnReadiness(nodeClaim))
			waitErrs[i] = serrors.Wrap(fmt.Errorf("nodeclaim not initialized"), "NodeClaim", klog.KRef("", nodeClaim.Name))
			continue
		}
		launches[i].Initialized = true
	}
	// If we have any errors, don't continue
	if err := multierr.Combine(waitErrs...); err != nil {
		return fmt.Errorf("waiting for replacement initialization, %w", err)
	}
	// Steps 2 and 3: drain each source, and remove it once it is empty.
	return q.drainAndRemove(ctx, m)
}

// recordCandidateDisrupted records the per-NodeClaim and per-pod disruption metrics for a source the move is
// disrupting.
func recordCandidateDisrupted(m *Move, candidate *Candidate) {
	// Drift also flows through this queue, so only report a policy for consolidation.
	consolidationPolicy := ""
	if m.ConsolidationType() != "" {
		consolidationPolicy = pretty.ToSnakeCase(string(candidate.NodePool.Spec.Disruption.ConsolidationPolicy))
	}
	labels := map[string]string{
		metrics.ReasonLabel:              strings.ToLower(string(m.Reason())),
		metrics.NodePoolLabel:            candidate.NodeClaim.Labels[v1.NodePoolLabelKey],
		metrics.CapacityTypeLabel:        candidate.NodeClaim.Labels[v1.CapacityTypeLabelKey],
		metrics.ConsolidationPolicyLabel: consolidationPolicy,
		metrics.TerminationModeLabel:     nodeclaimutils.DisruptionTerminationMode(candidate.NodeClaim),
	}
	metrics.NodeClaimsDisruptedTotal.Inc(labels)
	metrics.PodsDisruptionInitiatedTotal.Add(float64(len(candidate.reschedulablePods)), labels)
	// Repair records the policy result on the candidate; emit the per-condition/per-image unhealthy-disrupted metric
	// when the disruption is carried out, not when the move is generated, so an abandoned move doesn't over-count.
	if condition := candidate.RepairPolicyResult.Condition; m.Reason() == v1.DisruptionReasonUnhealthy && condition != "" {
		// Termination mode reflects the drain bound repair actually applied (candidate.TerminationGracePeriod),
		// not the NodeClaim's own Spec.TGP — a forceful (0) or bounded policy overrides it. nil means repair
		// inherited the NodeClaim's mode.
		mode := nodeclaimutils.DisruptionTerminationMode(candidate.NodeClaim)
		if tgp := candidate.TerminationGracePeriod; tgp != nil {
			mode = lo.Ternary(*tgp <= 0, metrics.TerminationModeForceful, metrics.TerminationModeEventual)
		}
		NodeClaimsUnhealthyDisruptedTotal.Inc(map[string]string{
			conditionLabel:               pretty.ToSnakeCase(string(condition)),
			metrics.NodePoolLabel:        candidate.NodeClaim.Labels[v1.NodePoolLabelKey],
			metrics.CapacityTypeLabel:    candidate.NodeClaim.Labels[v1.CapacityTypeLabelKey],
			imageIDLabel:                 candidate.NodeClaim.Status.ImageID,
			metrics.TerminationModeLabel: mode,
		})
	}
}

// markDisrupted taints the node and adds the Disrupted condition to the NodeClaim for a candidate that is about to be disrupted
// For static NodeClaims, we mark NodeClaims as pendingdisruption in statenodepool
func (q *Queue) markDisrupted(ctx context.Context, sources []*Candidate, reason v1.DisruptionReason) ([]*Candidate, error) {
	errs := make([]error, len(sources))
	workqueue.ParallelizeUntil(ctx, len(sources), len(sources), func(i int) {
		if err := state.RequireNoScheduleTaint(ctx, q.kubeClient, true, sources[i].StateNode); err != nil {
			errs[i] = serrors.Wrap(fmt.Errorf("tainting nodes, %w", err), "taint", pretty.Taint(v1.DisruptedNoScheduleTaint))
			return
		}
		// refresh nodeclaim before updating status
		nodeClaim := &v1.NodeClaim{}
		if err := retry.OnError(retry.DefaultBackoff, func(err error) bool { return client.IgnoreNotFound(err) != nil }, func() error {
			if e := q.kubeClient.Get(ctx, client.ObjectKeyFromObject(sources[i].NodeClaim), nodeClaim); e != nil {
				return e
			}
			stored := nodeClaim.DeepCopy()
			nodeClaim.StatusConditions(status.WithClock(q.clock)).SetTrueWithReason(v1.ConditionTypeDisruptionReason, string(reason), string(reason))
			return q.kubeClient.Status().Patch(ctx, nodeClaim, client.MergeFrom(stored))
		}); err != nil {
			errs[i] = client.IgnoreNotFound(err)
			return
		}
	})
	var markedCandidates []*Candidate
	for i := range errs {
		if errs[i] != nil {
			continue
		}
		markedCandidates = append(markedCandidates, sources[i])

		// Mark all StaticNodeClaims as pendingdisruption in nodepoolstate
		if sources[i].OwnedByStaticNodePool() {
			q.cluster.NodePoolState.MarkNodeClaimPendingDisruption(sources[i].NodePool.Name, sources[i].NodeClaim.Name)
		}
	}
	return markedCandidates, multierr.Combine(errs...)
}

// reserveStaticNodes reserves the node count of the move's static NodePools for its static add-node actions, just
// before they are created. The move's limits check has already seen the room. CreateNodeClaims releases each
// reservation once its NodeClaim is created or fails, as it does for the static provisioning controller, so a
// reservation never outlives this step. If a NodePool can't grant every node (another controller took the room since
// the check), nothing is reserved for it and the move fails.
func (q *Queue) reserveStaticNodes(ctx context.Context, m *Move) error {
	static := lo.GroupBy(lo.Filter(m.Launches(), func(r *Replacement, _ int) bool { return r.IsStaticNodeClaim }),
		func(r *Replacement) string { return r.NodePoolName })
	reserved := map[string]int64{}
	for pool, launches := range static {
		np := &v1.NodePool{}
		if err := q.kubeClient.Get(ctx, types.NamespacedName{Name: pool}, np); err != nil {
			q.releaseStaticNodes(reserved)
			return err
		}
		want := int64(len(launches))
		granted := q.cluster.NodePoolState.ReserveNodeCount(pool, provisioning.NodeLimit(np), want)
		reserved[pool] = granted
		if granted < want {
			q.releaseStaticNodes(reserved)
			return fmt.Errorf("static NodePool %s has room for %d more nodes, the move launches %d", pool, granted, want)
		}
	}
	return nil
}

func (q *Queue) releaseStaticNodes(reserved map[string]int64) {
	for pool, n := range reserved {
		if n > 0 {
			q.cluster.NodePoolState.ReleaseNodeCount(pool, n)
		}
	}
}

// createReplacementNodeClaims creates the move's NodeClaims, and has exec count them against their NodePools' limits
// until cluster state does.
func (q *Queue) createReplacementNodeClaims(ctx context.Context, m *Move, exec *Executor) error {
	launches := m.Launches()
	ncs := lo.Map(launches, func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim })
	nodeClaimNames, err := q.provisioner.CreateNodeClaims(ctx, ncs, provisioning.WithReason(strings.ToLower(string(m.Reason()))))
	exec.recordLaunched(nodeClaimNames, ncs)
	if err != nil {
		return err
	}
	if len(nodeClaimNames) != len(launches) {
		// shouldn't ever occur since a partially failed CreateNodeClaims should return an error
		return serrors.Wrap(fmt.Errorf("expected replacement count did not equal actual replacement count"), "expected-count", len(launches), "actual-count", len(nodeClaimNames))
	}
	for i, name := range nodeClaimNames {
		launches[i].Name = name
	}
	return nil
}

// unmarkDisrupted removes the taints and DisruptionReason conditions step 1 added, when a move stops after it.
func (q *Queue) unmarkDisrupted(ctx context.Context, m *Move, err error) error {
	stateNodes := lo.Map(m.Sources(), func(c *Candidate, _ int) *state.StateNode { return c.StateNode })
	return serrors.Wrap(multierr.Combine(err,
		state.RequireNoScheduleTaint(ctx, q.kubeClient, false, stateNodes...),
		state.ClearNodeClaimsCondition(ctx, q.kubeClient, q.clock, v1.ConditionTypeDisruptionReason, stateNodes...)), "command-id", m.ID)
}

// Start executes step 1 of a move by reading its actions, and hands steps 2 and 3 to the queue:
//
//   - a move with no remove-node actions is a provisioning move: it records its scheduling decisions and creates its
//     NodeClaims, nominating its pods;
//   - a reboot-node action hands the node to the reboot controller;
//   - otherwise, step 1 closes the sources (close-node), reserves static node counts, creates the NodeClaims
//     (add-node), marks the sources deleting and nominates the destinations; then the move is queued to wait for its
//     new nodes, drain its sources and delete them (steps 2 and 3).
//
// The executor exec has already checked the predicate before step 1; with a nil exec (specs) nothing has.
//
//nolint:gocyclo
func (q *Queue) Start(ctx context.Context, m *Move, exec *Executor) error {
	sources := m.Sources()
	if len(sources) == 0 {
		// A provisioning move: record its bind-pod actions as scheduling decisions, nominate their existing nodes, and
		// create its add-node actions' NodeClaims.
		results := m.Results()
		q.provisioner.RecordDecisions(ctx, results)
		if len(results.NewNodeClaims) == 0 {
			return nil
		}
		names, err := q.provisioner.CreateNodeClaims(ctx, results.NewNodeClaims,
			provisioning.WithReason(metrics.ProvisionedReason), provisioning.RecordPodNomination)
		exec.recordLaunched(names, results.NewNodeClaims)
		return err
	}

	log.FromContext(ctx).WithValues(append([]any{"command", m.String()}, m.LogValues()...)...).Info("disrupting node(s)")

	// A reboot is handed to its controller, so only record the decision and metrics here.
	if m.IsReboot() {
		if err := q.commitReboot(ctx, sources[0]); err != nil {
			return err
		}
		for _, candidate := range sources {
			recordCandidateDisrupted(m, candidate)
		}
		q.recordDecisionPerformed(m)
		return nil
	}

	// Step 1 of a move: its close-node actions taint the sources before it launches the replacements, so that
	// kube-scheduler binds no new pods to them; then its add-node actions create the replacements, and the sources are
	// marked deleting. The move's checks ran once, just before (the executor's check).
	markedCandidates, markDisruptedErr := q.markDisrupted(ctx, lo.Map(m.Of(CloseNode), func(a Action, _ int) *Candidate { return a.Source }), m.Reason())
	// If we get a failure marking some nodes as disrupted, if we are launching replacements, we shouldn't continue
	// with disrupting the candidates. If it's just a delete operation, we can proceed
	if markDisruptedErr != nil && (len(m.Launches()) > 0 || len(markedCandidates) == 0) {
		return serrors.Wrap(fmt.Errorf("marking disrupted, %w", markDisruptedErr), "command-id", m.ID)
	}
	// Update the move to only consider the successfully marked sources.
	// The move is executing: other moves' goroutines read its footprint under the executor's lock, so its actions
	// change under that lock.
	exec.withLock(func() { m.keepSources(markedCandidates) })
	m.progress.closedAt = q.clock.Now()

	if err := q.reserveStaticNodes(ctx, m); err != nil {
		return q.unmarkDisrupted(ctx, m, err)
	}
	if err := q.createReplacementNodeClaims(ctx, m, exec); err != nil {
		// If we failed to launch the replacement, don't disrupt.  If this is some permanent failure,
		// we don't want to disrupt workloads with no way to provision new nodes for them.
		// The move never enters the queue, so no success/failure will be observed later; arm
		// drift back-off here so a launch failure is treated like any other unrecoverable failure.
		if m.Reason() == v1.DisruptionReasonDrifted {
			q.observeDriftOutcome(ctx, m, false)
		}
		// As for the other step-2 failures, the sources' taints and DisruptionReason conditions come off now.
		return q.unmarkDisrupted(ctx, m, fmt.Errorf("launching replacement nodeclaim, %w", err))
	}
	deleting := m.Sources()
	// IMPORTANT
	// We must MarkForDeletion AFTER we launch the replacements and not before
	// The reason for this is to avoid producing double-launches
	// If we MarkForDeletion before we create replacements, it's possible for the provisioner
	// to recognize that it needs to launch capacity for terminating pods, causing us to launch
	// capacity for these pods twice instead of just once
	q.cluster.MarkForDeletion(lo.Map(deleting, func(c *Candidate, _ int) string { return c.ProviderID() })...)

	// Nominate the existing nodes the move's bind-pod actions place pods on, and emit pod nomination events
	// We emit all nominations before we exit the disruption loop as
	// we want to ensure that nodes that are nominated are respected in the subsequent
	// disruption reconciliation. This is essential in correctly modeling multiple
	// disruption moves in parallel.
	// This will only nominate nodes for 2 * batchingWindow. Once the candidates are
	// tainted with the Karpenter taint, the provisioning controller will continue
	// to do scheduling simulations and nominate the pods on the candidate nodes until
	// the node is cleaned up.
	m.Results().Record(log.IntoContext(ctx, operatorlogging.NopLogger), q.recorder, q.cluster)

	// An action is only performed and pods/nodes are only disrupted after a successful add to the queue
	defer q.recordDecisionPerformed(m)
	q.Lock()
	for _, c := range deleting {
		q.ProviderIDToMove[c.ProviderID()] = m
	}
	// IMPORTANT
	// We are adding the first nodeclaim in the list of sources into the reconciliation queue
	// This invariant SHOULD NOT be relied on anywhere else besides within this file.
	q.moveByName[deleting[0].NodeClaim.Name] = m
	q.source <- event.TypedGenericEvent[*v1.NodeClaim]{Object: deleting[0].NodeClaim}
	q.Unlock()
	return nil
}

func (q *Queue) recordDecisionPerformed(m *Move) {
	nodePools := lo.Uniq(lo.Map(m.Sources(), func(c *Candidate, _ int) string {
		return c.NodePool.Name
	}))
	for _, nodePool := range nodePools {
		NodepoolDecisionsPerformed.Inc(map[string]string{
			metrics.NodePoolLabel:  nodePool,
			decisionLabel:          string(m.Decision()),
			metrics.ReasonLabel:    strings.ToLower(string(m.Reason())),
			ConsolidationTypeLabel: m.ConsolidationType(),
		})
		if m.TerminateFirstReason != "" {
			TerminateFirstDecisionsTotal.Inc(map[string]string{
				metrics.NodePoolLabel:     nodePool,
				metrics.ReasonLabel:       strings.ToLower(string(m.Reason())),
				terminateFirstReasonLabel: string(m.TerminateFirstReason),
			})
		}
	}
	DecisionsPerformedTotal.Inc(map[string]string{
		decisionLabel:          string(m.Decision()),
		metrics.ReasonLabel:    strings.ToLower(string(m.Reason())),
		ConsolidationTypeLabel: m.ConsolidationType(),
	})
}

// HasAny checks to see if the candidate is part of an currently executing command.
func (q *Queue) HasAny(ids ...string) bool {
	q.RLock()
	defer q.RUnlock()

	// If the mapping has at least one of the candidates' providerIDs, return true.
	for _, id := range ids {
		if _, exists := q.ProviderIDToMove[id]; exists {
			return true
		}
	}
	return false
}

// For TESTING ONLY
// This function is not thread safe as it returns pointers to moves.
// If you edit these moves returned, you can create race conditions.
func (q *Queue) GetMoves() []*Move {
	q.RLock()
	defer q.RUnlock()
	return lo.UniqValues(q.ProviderIDToMove)
}

// completeMove fully clears the queue of all references of a move
func (q *Queue) completeMove(m *Move) {
	sources := m.Sources()
	if !m.succeeded {
		// The sources the move deleted, or another controller is deleting, stay marked.
		q.cluster.UnmarkForDeletion(lo.Map(m.activeSources(), func(c *Candidate, _ int) string { return c.ProviderID() })...)
	}
	// Remove all candidates linked to the move
	q.Lock()
	defer q.Unlock()
	for _, c := range sources {
		delete(q.ProviderIDToMove, c.ProviderID())
		if q.moveByName[c.NodeClaim.Name] == m {
			delete(q.moveByName, c.NodeClaim.Name)
		}
	}
}

// holdBack keeps sources out of disruption for d, or longer if they are already held back for longer.
func (q *Queue) holdBack(sources []*Candidate, d time.Duration) {
	q.Lock()
	defer q.Unlock()
	for _, c := range sources {
		h := q.heldBack[c.ProviderID()]
		if until := q.clock.Now().Add(d); until.After(h.until) {
			h.until = until
		}
		q.heldBack[c.ProviderID()] = h
	}
}

// yieldNextPass keeps the sources of a move a check stopped out of the next pass. Methods list their candidates in a
// fixed order, so without it a source whose move a check stops on every pass (a static drift move's pod with nowhere
// to go, say) would head its NodePool's list for good, and the budget would never reach the others. One pass is
// enough for the others to take the budget, and a source whose move stopped because the cluster changed is planned
// again in the pass after.
func (q *Queue) yieldNextPass(sources []*Candidate) {
	q.Lock()
	defer q.Unlock()
	for _, c := range sources {
		h := q.heldBack[c.ProviderID()]
		h.throughPass = q.pass + 1
		q.heldBack[c.ProviderID()] = h
	}
}

// startPass records that a disruption pass starts.
func (q *Queue) startPass() {
	q.Lock()
	defer q.Unlock()
	q.pass++
}

// HeldBack reports whether a move gave up draining the node recently, or a check stopped a move of the node in this
// pass or the last, so that it is not a candidate.
func (q *Queue) HeldBack(providerID string) bool {
	q.RLock()
	h, ok := q.heldBack[providerID]
	pass := q.pass
	q.RUnlock()
	if !ok {
		return false
	}
	if q.clock.Now().Before(h.until) || pass <= h.throughPass {
		return true
	}
	q.Lock()
	delete(q.heldBack, providerID)
	q.Unlock()
	return false
}

func (q *Queue) IsEmpty() bool {
	q.RLock()
	defer q.RUnlock()
	return len(q.ProviderIDToMove) == 0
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

// drainRecorded reports whether cluster state's NodeClaim of a node that isn't being deleted carries a drain's record,
// which clearDrain removes.
func drainRecorded(n *state.StateNode) bool {
	if n.NodeClaim == nil || !n.NodeClaim.DeletionTimestamp.IsZero() {
		return false
	}
	_, annotated := n.NodeClaim.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]
	return annotated || lo.ContainsBy(n.NodeClaim.Status.Conditions, func(c status.Condition) bool { return c.Type == v1.ConditionTypeDrained })
}
