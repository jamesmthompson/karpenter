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
	"fmt"
	"strings"
	"time"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"go.uber.org/multierr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	terminatorevents "sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator/events"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
	operatorlogging "sigs.k8s.io/karpenter/pkg/operator/logging"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// The steps of a move that removes nodes, once it drains them itself (drainsFirst):
//
//   - Step 1 closes the sources (the disruption taint), adds the replacements and marks the sources deleting.
//   - Step 2 is the unbind-pod actions: once the replacements are initialized, or MinDrainTime after the taint for a
//     move that launches nothing, the queue drains each source through the terminator, without deleting it.
//   - Step 3 is the remove-node actions: each source's NodeClaim is deleted as soon as the source is empty. The
//     termination controller then removes its DaemonSet pods, waits for its volumes and terminates its instance.
//
// A move that stops before a source's step 3 reopens it: its pods come off the eviction queue, the drain's record
// comes off its NodeClaim, and the taint and DisruptionReason come off as at any other stop.

// sourceState is how far a move has got with one of its sources.
type sourceState int

const (
	// sourceActive: the move still owns the source, and hasn't deleted it.
	sourceActive sourceState = iota
	// sourceRemoved: the move deleted the source's NodeClaim.
	sourceRemoved
	// sourceTakenOver: another controller deleted the source's NodeClaim first, and owns its drain.
	sourceTakenOver
	// sourceReopened: the move gave the source back (it wasn't empty at step 3, and the move evicts nothing).
	sourceReopened
)

// progress is how far the queue has got with a move: when it closed the sources, when it started draining them, and
// each source's state. Only the queue's reconcile of the move reads and writes it, one at a time.
type progress struct {
	closedAt   time.Time
	drainStart time.Time
	sources    map[string]sourceState
	// deadlines are the drain deadlines the queue stamped on the sources' NodeClaims when step 2 started, by provider
	// ID; a source without one has no deadline.
	deadlines map[string]*time.Time
}

// deadline is the drain deadline of a source, or nil.
func (p *progress) deadline(src *Candidate) *time.Time { return p.deadlines[src.ProviderID()] }

func (m *Move) sourceState(c *Candidate) sourceState {
	return m.progress.sources[c.ProviderID()]
}

func (m *Move) setSourceState(c *Candidate, s sourceState) {
	if m.progress.sources == nil {
		m.progress.sources = map[string]sourceState{}
	}
	m.progress.sources[c.ProviderID()] = s
}

// activeSources are the sources the move still owns.
func (m *Move) activeSources() []*Candidate {
	return lo.Filter(m.Sources(), func(c *Candidate, _ int) bool { return m.sourceState(c) == sourceActive })
}

// removedAny reports whether the move deleted any of its sources.
func (m *Move) removedAny() bool {
	return lo.SomeBy(m.Sources(), func(c *Candidate) bool { return m.sourceState(c) == sourceRemoved })
}

// drainsFirst reports whether the queue drains the move's sources before it deletes them (steps 2 and 3 above), or
// deletes them and leaves the drain to the termination controller, as before. The methods move to the first path one
// at a time.
func drainsFirst(m *Move) bool {
	switch {
	case m.ConsolidationType() == EmptyConsolidationType.Name:
		return true
	case m.Kind() == ConsolidationMove && m.TerminateFirstReason == "":
		return true
	case m.Reason() == v1.DisruptionReasonDrifted, m.Reason() == v1.DisruptionReasonUnhealthy && !m.IsReboot():
		return true
	default:
		return false
	}
}

// errDraining says a move is still in step 2: the queue polls it again.
var errDraining = fmt.Errorf("draining")

// drainAbandonedError says a move gave up draining its sources: their drain had no deadline and ran past the drain
// timeout (options.DisruptionDrainTimeout).
type drainAbandonedError struct{ timeout time.Duration }

func (e *drainAbandonedError) Error() string {
	return fmt.Sprintf("gave up draining after %s", e.timeout)
}

// abandonedDrain returns the drainAbandonedError inside an unrecoverable error, if there is one.
func abandonedDrain(err error) (*drainAbandonedError, bool) {
	if u, ok := lo.ErrorsAs[*UnrecoverableError](err); ok {
		err = u.error
	}
	return lo.ErrorsAs[*drainAbandonedError](err)
}

// drainAndRemove runs steps 2 and 3 of a move whose replacements are initialized. It returns nil once no source is
// left to drain or remove, an unrecoverable error to stop the move, or another error to poll again.
func (q *Queue) drainAndRemove(ctx context.Context, m *Move) error {
	if m.progress.drainStart.IsZero() {
		// Pods kube-scheduler bound before it saw the taint are on the node by now, as the termination controller
		// assumes after its own taint.
		if wait := termination.MinDrainTime - q.clock.Since(m.progress.closedAt); wait > 0 {
			return fmt.Errorf("waiting %s after closing the sources", wait)
		}
		if err := m.Check(ctx, nil, StepUnbind); err != nil {
			return NewUnrecoverableError(err)
		}
		if err := q.startDrain(ctx, m); err != nil {
			return err
		}
	}
	active := m.activeSources()
	states := make([]sourceState, len(active))
	errs := make([]error, len(active))
	workqueue.ParallelizeUntil(ctx, len(active), len(active), func(i int) {
		states[i], errs[i] = q.drainSource(ctx, m, active[i])
	})
	for i, src := range active {
		m.setSourceState(src, states[i])
		if states[i] == sourceReopened {
			q.cluster.UnmarkForDeletion(src.ProviderID())
		}
	}
	draining := lo.Filter(errs, func(err error, _ int) bool { return err == errDraining })
	errs = lo.Reject(errs, func(err error, _ int) bool { return err == nil || err == errDraining })
	if err := multierr.Combine(errs...); err != nil {
		if _, ok := lo.Find(errs, IsUnrecoverableError); ok {
			return NewUnrecoverableError(err)
		}
		return err
	}
	if len(draining) > 0 {
		// A drain with no deadline can wait on a PodDisruptionBudget forever, so the move gives up after the timeout.
		timeout := options.FromContext(ctx).DisruptionDrainTimeout
		unbounded := lo.SomeBy(m.activeSources(), func(c *Candidate) bool { return m.progress.deadline(c) == nil })
		if timeout > 0 && unbounded && q.clock.Since(m.progress.drainStart) > timeout {
			return NewUnrecoverableError(&drainAbandonedError{timeout: timeout})
		}
		return errDraining
	}
	DrainDurationSeconds.Observe(q.clock.Since(m.progress.drainStart).Seconds(), map[string]string{metrics.ReasonLabel: strings.ToLower(string(m.Reason()))})
	return nil
}

// startDrain starts step 2. A move that evicts marks each source's NodeClaim Drained=Unknown, as the termination
// controller does when it starts a drain. Then the sources are being disrupted, so their events and metrics are
// published, and the existing nodes the move places pods on are nominated again for the time the pods take to move.
func (q *Queue) startDrain(ctx context.Context, m *Move) error {
	if err := q.stampDeadlines(ctx, m); err != nil {
		return err
	}
	if len(m.Of(UnbindPod)) > 0 {
		errs := make([]error, len(m.Sources()))
		workqueue.ParallelizeUntil(ctx, len(errs), len(errs), func(i int) {
			errs[i] = q.markDraining(ctx, m.Sources()[i])
		})
		if err := multierr.Combine(errs...); err != nil {
			return err
		}
	}
	m.progress.drainStart = q.clock.Now()
	for _, src := range m.Sources() {
		q.recorder.Publish(disruptionevents.Terminating(src.Node, src.NodeClaim, string(m.Reason()), m.TerminateFirstReason.Explanation())...)
		recordCandidateDisrupted(m, src)
	}
	pscheduling.Results{ExistingNodes: m.Results().ExistingNodes}.Record(log.IntoContext(ctx, operatorlogging.NopLogger), q.recorder, q.cluster)
	log.FromContext(ctx).V(1).Info("draining sources")
	return nil
}

// drainBound is how long a source's drain may take before the drain deletes the pods still on it, or nil for no
// bound. A graceful move has none: the NodeClaim's terminationGracePeriod applies to its deletion, and the move gives
// up after the drain timeout instead. An eventual move is bounded by the NodeClaim's terminationGracePeriod, and a
// repair move by its candidate's bound (Candidate.TerminationGracePeriod), whichever is shorter.
func drainBound(m *Move, src *Candidate) *time.Duration {
	if m.Class() == GracefulDisruptionClass {
		return nil
	}
	var bound *time.Duration
	if src.NodeClaim.Spec.TerminationGracePeriod != nil {
		bound = lo.ToPtr(src.NodeClaim.Spec.TerminationGracePeriod.Duration)
	}
	if b := src.TerminationGracePeriod; b != nil && (bound == nil || *b < *bound) {
		bound = b
	}
	return bound
}

// stampDeadlines stamps each bounded source's drain deadline, now plus its bound, on its NodeClaim's
// termination-timestamp annotation, unless the annotation is already earlier, and keeps it for the drain. The
// lifecycle controller keeps the annotation when the NodeClaim is deleted, so the deletion, or a forced deletion that
// takes over, has the same deadline. A move that stops removes it (clearDrain).
func (q *Queue) stampDeadlines(ctx context.Context, m *Move) error {
	for _, src := range m.activeSources() {
		bound := drainBound(m, src)
		if bound == nil {
			continue
		}
		var deadline *time.Time
		if err := retry.OnError(retry.DefaultBackoff, errors.IsConflict, func() error {
			nc := &v1.NodeClaim{}
			if err := q.kubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
				return client.IgnoreNotFound(err)
			}
			if err := nodeclaimutils.TightenTerminationTimestampAnnotation(ctx, q.kubeClient, nc, q.clock.Now().Add(*bound)); err != nil {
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
		if m.progress.deadlines == nil {
			m.progress.deadlines = map[string]*time.Time{}
		}
		m.progress.deadlines[src.ProviderID()] = deadline
		q.recorder.Publish(terminatorevents.NodeTerminationGracePeriodExpiring(src.Node, deadline.Format(time.RFC3339)))
	}
	return nil
}

// drainingReason is the reason of the Drained=Unknown condition the queue sets when it starts draining a source.
const drainingReason = "Draining"

// markDraining sets Drained=Unknown on a source's NodeClaim, unless it is already set.
func (q *Queue) markDraining(ctx context.Context, src *Candidate) error {
	return retry.OnError(retry.DefaultBackoff, errors.IsConflict, func() error {
		nc := &v1.NodeClaim{}
		if err := q.kubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
			return client.IgnoreNotFound(err)
		}
		if !nc.DeletionTimestamp.IsZero() || nc.StatusConditions().Get(v1.ConditionTypeDrained) != nil { // owned: read just now
			return nil
		}
		stored := nc.DeepCopy()
		nc.StatusConditions(status.WithClock(q.clock)).SetUnknownWithReason(v1.ConditionTypeDrained, drainingReason, drainingReason)
		return client.IgnoreNotFound(q.kubeClient.Status().Patch(ctx, nc, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})))
	})
}

// drainSource drains one source, and removes it once it is empty. It returns the source's state, and errDraining while
// the source isn't empty. It runs for each source at once, so it changes nothing in the move.
func (q *Queue) drainSource(ctx context.Context, m *Move, src *Candidate) (sourceState, error) {
	nc := &v1.NodeClaim{}
	if err := q.kubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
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
		gone, err := q.unbind(ctx, m, src)
		if err != nil {
			return sourceActive, err
		}
		// A source whose instance is gone is removed at once, as the termination controller removes it: its pods
		// can't be evicted.
		if gone {
			if err := q.removeSource(ctx, src, nc); err != nil {
				return sourceActive, err
			}
			return sourceRemoved, nil
		}
	} else if leaving, err := q.onlyLeaving(ctx, src); err != nil || leaving {
		// A move that evicts nothing waits for pods that are already terminating: they are leaving on their own.
		return sourceActive, lo.Ternary(err != nil, err, errDraining)
	}
	if err := m.Check(withRemoving(ctx, src), nil, StepRemove); err != nil {
		if !IsPredicateError(err) {
			return sourceActive, err
		}
		if len(m.Of(UnbindPod)) > 0 {
			// Only a pod that bound before kube-scheduler saw the taint can be there: the drain evicts it.
			return sourceActive, errDraining
		}
		// A move that evicts nothing doesn't evict a pod that bound before the taint: it gives the source back. The
		// source stays in the queue's map until the move completes, since the queue reconciles the move under its
		// first source.
		log.FromContext(ctx).Info("source isn't empty, reopening it", "Node", klog.KObj(src.Node), "reason", err)
		if err := q.reopen(ctx, m, src); err != nil {
			return sourceActive, err
		}
		return sourceReopened, nil
	}
	if err := q.removeSource(ctx, src, nc); err != nil {
		return sourceActive, err
	}
	return sourceRemoved, nil
}

// unbind carries out a source's unbind-pod actions, and reports whether the source's instance is gone: it calls the drain, which evicts the pods one priority group at a
// time through the eviction queue, until the drain has nothing left to wait for. DaemonSet pods are left for the
// termination controller after the deletion. A source whose instance is gone isn't drained, as the termination
// controller doesn't drain it. A move whose drain has no deadline stops when a pod with do-not-disrupt is on the
// source, since the source would never empty; a repair move doesn't honor the annotation.
func (q *Queue) unbind(ctx context.Context, m *Move, src *Candidate) (bool, error) {
	node := &corev1.Node{}
	if err := q.kubeClient.Get(ctx, types.NamespacedName{Name: src.Node.Name}, node); err != nil {
		return errors.IsNotFound(err), client.IgnoreNotFound(err)
	}
	if gone, err := q.instanceGone(ctx, node); err != nil || gone {
		return gone, err
	}
	deadline := m.progress.deadline(src)
	if deadline == nil && m.Class() != RepairDisruptionClass {
		waiting, err := q.terminator.WaitingPods(ctx, node, terminator.SkipDaemonSets())
		if err != nil {
			return false, err
		}
		if po, ok := lo.Find(waiting, func(p *corev1.Pod) bool { return !podutils.IsDisruptable(p, q.clock, discardEvents{}) }); ok {
			return false, NewUnrecoverableError(fmt.Errorf("pod %s has the %q annotation, so node %s would never be empty", klog.KObj(po), v1.DoNotDisruptAnnotationKey, node.Name))
		}
	}
	if err := q.terminator.Drain(ctx, node, deadline, terminator.SkipDaemonSets()); err != nil {
		if !terminator.IsNodeDrainError(err) {
			return false, fmt.Errorf("draining node, %w", err)
		}
		q.recorder.Publish(terminatorevents.NodeFailedToDrain(node, err))
		return false, errDraining
	}
	return false, nil
}

// instanceGone reports whether a node is not Ready and the cloud provider no longer has its instance: the termination
// controller removes such a node without draining it.
func (q *Queue) instanceGone(ctx context.Context, node *corev1.Node) (bool, error) {
	if nodeutils.GetCondition(node, corev1.NodeReady).Status == corev1.ConditionTrue {
		return false, nil
	}
	if _, err := q.cloudProvider.Get(ctx, node.Spec.ProviderID); err != nil {
		if cloudprovider.IsNodeClaimNotFoundError(err) {
			return true, nil
		}
		return false, fmt.Errorf("getting instance, %w", err)
	}
	return false, nil
}

type removingKey struct{}

// withRemoving is ctx with the source step 3's empty check judges.
func withRemoving(ctx context.Context, src *Candidate) context.Context {
	return context.WithValue(ctx, removingKey{}, src)
}

func removing(ctx context.Context) *Candidate {
	src, _ := ctx.Value(removingKey{}).(*Candidate)
	return src
}

// onlyLeaving reports whether every pod the drain would wait for on a source is already terminating, and there is one.
func (q *Queue) onlyLeaving(ctx context.Context, src *Candidate) (bool, error) {
	node := &corev1.Node{}
	if err := q.kubeClient.Get(ctx, types.NamespacedName{Name: src.Node.Name}, node); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	waiting, err := q.terminator.WaitingPods(ctx, node, terminator.SkipDaemonSets())
	if err != nil {
		return false, err
	}
	return len(waiting) > 0 && lo.EveryBy(waiting, podutils.IsTerminating), nil
}

// removeSource is a remove-node action: it records that the source is drained and deletes its NodeClaim.
func (q *Queue) removeSource(ctx context.Context, src *Candidate, nc *v1.NodeClaim) error {
	if !nc.StatusConditions().IsTrue(v1.ConditionTypeDrained) { // owned: read just now
		stored := nc.DeepCopy()
		nc.StatusConditions(status.WithClock(q.clock)).SetTrue(v1.ConditionTypeDrained)
		if err := q.kubeClient.Status().Patch(ctx, nc, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
			return client.IgnoreNotFound(err)
		}
		// The termination controller counts only the transitions it makes, so the queue counts its own.
		termination.NodesDrainedTotal.Inc(map[string]string{metrics.NodePoolLabel: nc.Labels[v1.NodePoolLabelKey]})
	}
	if err := retry.OnError(retry.DefaultBackoff, func(err error) bool { return client.IgnoreNotFound(err) != nil }, func() error {
		return q.kubeClient.Delete(ctx, nc)
	}); client.IgnoreNotFound(err) != nil {
		return err
	}
	return nil
}

// reopen gives sources back after a move stops before deleting them: their pods come off the eviction queue, the
// drain's record comes off their NodeClaims, and the taint and DisruptionReason come off. A source whose NodeClaim
// another controller is deleting keeps everything: that controller owns its drain now.
func (q *Queue) reopen(ctx context.Context, m *Move, sources ...*Candidate) error {
	var open []*state.StateNode
	var errs []error
	for _, src := range sources {
		nc := &v1.NodeClaim{}
		if err := q.kubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
			errs = append(errs, client.IgnoreNotFound(err))
			continue
		}
		if !nc.DeletionTimestamp.IsZero() {
			continue
		}
		if !m.progress.drainStart.IsZero() {
			pods, err := nodeutils.GetPods(ctx, q.kubeClient, src.Node.Name)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			q.terminator.Queue().Remove(pods...)
		}
		open = append(open, src.StateNode)
	}
	errs = append(errs,
		clearDrain(ctx, q.kubeClient, q.clock, open...),
		state.RequireNoScheduleTaint(ctx, q.kubeClient, false, open...),
		state.ClearNodeClaimsCondition(ctx, q.kubeClient, q.clock, v1.ConditionTypeDisruptionReason, open...))
	return multierr.Combine(errs...)
}

// evictable fails when a move whose drain has no deadline couldn't empty its sources now: a pod on one has do-not-disrupt, or a
// PodDisruptionBudget allows none of its evictions (StateNode.ValidatePodsDisruptable). The drain would wait for it
// with no deadline.
func (ch Checks) evictable(ctx context.Context, m *Move) error {
	pdbs, err := ch.Reader().PDBs(ctx)
	if err != nil {
		return err
	}
	for _, src := range m.activeSources() {
		// A drain with a deadline deletes what it can't evict by then.
		if drainBound(m, src) != nil {
			continue
		}
		sn := ch.cluster.Node(src.ProviderID())
		if sn == nil {
			continue
		}
		if _, err := sn.ValidatePodsDisruptable(ctx, ch.kubeClient, *pdbs, ch.clock, discardEvents{}); err != nil {
			return fail("node %s can't be emptied now, %w", src.Name(), err)
		}
	}
	return nil
}

// Empty: the move's sources hold nothing the drain would wait for (Terminator.WaitingPods, with DaemonSet pods left
// out): every pod is terminal, a mirror pod, a DaemonSet pod, tolerates the disruption taint, or is stuck terminating
// past its grace period. Before step 2, a move that evicts nothing needs every source empty already, and a move whose
// drain has no deadline needs every pod on its sources evictable now (evictable). Before step 3, the
// source the queue is about to remove must be empty; a move that evicts nothing then gives that source back, and one
// that evicts goes on draining it. A move that evicts nothing doesn't count pods that are already terminating before
// step 2, and waits for them to leave before step 3.
func (ch Checks) Empty() Check {
	return ch.check(CheckEmpty, []Step{StepUnbind, StepRemove}, func(ctx context.Context, _ *Reader, m *Move, step Step) error {
		var sources []*Candidate
		switch {
		case step == StepRemove && removing(ctx) != nil:
			sources = []*Candidate{removing(ctx)}
		case step == StepUnbind && len(m.Of(UnbindPod)) == 0:
			sources = m.activeSources()
		case step == StepUnbind && m.Class() != RepairDisruptionClass:
			return ch.evictable(ctx, m)
		}
		for _, src := range sources {
			node := &corev1.Node{}
			if err := ch.kubeClient.Get(ctx, types.NamespacedName{Name: src.Node.Name}, node); err != nil {
				if errors.IsNotFound(err) {
					continue
				}
				return err
			}
			waiting, err := ch.queue.terminator.WaitingPods(ctx, node, terminator.SkipDaemonSets())
			if err != nil {
				return err
			}
			// Before step 2, a pod that is already terminating is leaving on its own: step 3 waits for it.
			if step == StepUnbind {
				waiting = lo.Reject(waiting, func(p *corev1.Pod, _ int) bool { return podutils.IsTerminating(p) })
			}
			if len(waiting) > 0 {
				return fail("node %s isn't empty: pod %s is on it", node.Name, klog.KObj(waiting[0]))
			}
		}
		return nil
	})
}
