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
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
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
	// removing is the source step 3's empty check is judging.
	removing *Candidate
}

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
	return m.ConsolidationType() == EmptyConsolidationType.Name
}

// errDraining says a move is still in step 2: the queue polls it again.
var errDraining = fmt.Errorf("draining")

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
		q.startDrain(ctx, m)
	}
	active := m.activeSources()
	errs := make([]error, len(active))
	workqueue.ParallelizeUntil(ctx, len(active), len(active), func(i int) {
		errs[i] = q.drainSource(ctx, m, active[i])
	})
	if err := multierr.Combine(errs...); err != nil {
		if _, ok := lo.Find(errs, IsUnrecoverableError); ok {
			return NewUnrecoverableError(err)
		}
		return err
	}
	if len(m.activeSources()) > 0 {
		return errDraining
	}
	return nil
}

// startDrain starts step 2: the move's sources are now being disrupted, so their events and metrics are published.
func (q *Queue) startDrain(ctx context.Context, m *Move) {
	m.progress.drainStart = q.clock.Now()
	for _, src := range m.Sources() {
		q.recorder.Publish(disruptionevents.Terminating(src.Node, src.NodeClaim, string(m.Reason()), m.TerminateFirstReason.Explanation())...)
		recordCandidateDisrupted(m, src)
	}
	log.FromContext(ctx).V(1).Info("draining sources")
}

// drainSource drains one source, and removes it once it is empty. It returns errDraining while the source isn't empty.
func (q *Queue) drainSource(ctx context.Context, m *Move, src *Candidate) error {
	nc := &v1.NodeClaim{}
	if err := q.kubeClient.Get(ctx, client.ObjectKeyFromObject(src.NodeClaim), nc); err != nil {
		if !errors.IsNotFound(err) {
			return err
		}
		m.setSourceState(src, sourceTakenOver)
		return nil
	}
	// Whoever deleted the NodeClaim owns the drain: another controller did, so the move leaves the node to it.
	if !nc.DeletionTimestamp.IsZero() {
		log.FromContext(ctx).V(1).Info("another controller is deleting a source, leaving its drain to it", "NodeClaim", klog.KObj(nc))
		m.setSourceState(src, sourceTakenOver)
		return nil
	}
	// A move that evicts nothing waits for pods that are already terminating: they are leaving on their own.
	if len(m.Of(UnbindPod)) == 0 {
		if leaving, err := q.onlyLeaving(ctx, src); err != nil || leaving {
			return lo.Ternary(err != nil, err, errDraining)
		}
	}
	m.progress.removing = src
	err := m.Check(ctx, nil, StepRemove)
	m.progress.removing = nil
	if err != nil {
		if !IsPredicateError(err) {
			return err
		}
		// A move that evicts nothing doesn't evict a pod that bound before the taint: it gives the source back.
		log.FromContext(ctx).Info("source isn't empty, reopening it", "Node", klog.KObj(src.Node), "reason", err)
		if err := q.reopen(ctx, m, src); err != nil {
			return err
		}
		// The source stays in the queue's map until the move completes: the queue reconciles the move under its first
		// source.
		m.setSourceState(src, sourceReopened)
		q.cluster.UnmarkForDeletion(src.ProviderID())
		return nil
	}
	return q.removeSource(ctx, m, src, nc)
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
func (q *Queue) removeSource(ctx context.Context, m *Move, src *Candidate, nc *v1.NodeClaim) error {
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
	m.setSourceState(src, sourceRemoved)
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

// Empty: the move's sources hold nothing the drain would wait for (Terminator.WaitingPods, with DaemonSet pods left
// out): every pod is terminal, a mirror pod, a DaemonSet pod, tolerates the disruption taint, or is stuck terminating
// past its grace period. Before step 2, a move that evicts nothing needs every source empty already. Before step 3, the
// source the queue is about to remove must be empty; a move that evicts nothing then gives that source back, and one
// that evicts goes on draining it. A move that evicts nothing doesn't count pods that are already terminating before
// step 2, and waits for them to leave before step 3.
func (ch Checks) Empty() Check {
	return ch.check(CheckEmpty, []Step{StepUnbind, StepRemove}, func(ctx context.Context, _ *Reader, m *Move, step Step) error {
		var sources []*Candidate
		switch {
		case step == StepRemove && m.progress.removing != nil:
			sources = []*Candidate{m.progress.removing}
		case step == StepUnbind && len(m.Of(UnbindPod)) == 0:
			sources = m.activeSources()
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
