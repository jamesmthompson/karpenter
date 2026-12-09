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
	"time"

	"github.com/awslabs/operatorpkg/status"
	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// A move lives in the queue's memory, so a restart loses it. A source it was draining keeps the record of the drain on
// its NodeClaim: the disruption taint on its node, the Drained=Unknown condition the queue set when the drain started
// (drainingReason), the DisruptionReason condition, and the termination-timestamp annotation if the drain has a
// deadline. The pass cleanup resumes the drain of such a node, if its taint is still there, as a move of its own; it
// reopens the other tainted nodes.

// draining reports whether a node is the source of a drain the queue started and that no move in the queue owns: its
// node still has the disruption taint, and its NodeClaim, not being deleted, has Drained=Unknown with the queue's
// reason.
func draining(n *state.StateNode) bool {
	if n.Node == nil || n.NodeClaim == nil || !n.NodeClaim.DeletionTimestamp.IsZero() {
		return false
	}
	if !lo.ContainsBy(n.Node.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) }) {
		return false
	}
	return lo.ContainsBy(n.NodeClaim.Status.Conditions, func(c status.Condition) bool {
		return c.Type == v1.ConditionTypeDrained && c.Status == "Unknown" && c.Reason == drainingReason
	})
}

// resume queues a move for each node whose drain a restart interrupted (draining), at step 2: it is marked deleting
// again, before the pass counts budgets, and the queue goes on draining it and removes it once it is empty. The drain
// keeps its start (the Drained condition's transition), so the drain timeout counts from it, and its deadline (the
// annotation). The checks before step 2 (empty and destinations) run again before it evicts more, since the cluster may
// have changed while no move owned the drain; if one fails, the node is reopened as at any other stop.
func (q *Queue) resume(ctx context.Context, nodes ...*state.StateNode) {
	for _, n := range nodes {
		np := &v1.NodePool{}
		if err := q.kubeClient.Get(ctx, types.NamespacedName{Name: n.Labels()[v1.NodePoolLabelKey]}, np); err != nil {
			log.FromContext(ctx).Error(client.IgnoreNotFound(err), "resuming a drain, getting its NodePool", "Node", n.Name())
			continue
		}
		reason := v1.DisruptionReason(lo.FindOrElse(n.NodeClaim.Status.Conditions, status.Condition{}, func(c status.Condition) bool {
			return c.Type == v1.ConditionTypeDisruptionReason
		}).Reason)
		src := &Candidate{StateNode: n, NodePool: np}
		gen := resumedDrain{reason: reason}
		m := &Move{ID: uuid.New(), CreatedAt: q.clock.Now(), Generator: gen, Actions: []Action{{Kind: CloseNode, Source: src}, {Kind: RemoveNode, Source: src}}}
		pods, err := n.SharedPods(ctx, q.kubeClient)
		if err != nil {
			log.FromContext(ctx).Error(err, "resuming a drain, listing its pods", "Node", n.Name())
			continue
		}
		for _, p := range lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return podutils.IsReschedulable(p) }) {
			m.Actions = append(m.Actions, Action{Kind: UnbindPod, Pod: p, Node: NodeKey(n)})
		}
		// The checks the move's actions require; those before step 2 run again before the drain evicts more.
		m.Predicate = NewChecks(q.clock, q.cluster, q.kubeClient, q.provisioner, q.cloudProvider, q.recorder, q, nil).predicate(m, nil, nil)
		m.progress.resumed = true
		cond, _ := lo.Find(n.NodeClaim.Status.Conditions, func(c status.Condition) bool { return c.Type == v1.ConditionTypeDrained })
		m.progress.drainStart = cond.LastTransitionTime.Time
		if t, err := time.Parse(time.RFC3339, n.NodeClaim.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]); err == nil {
			m.progress.deadlines = map[string]*time.Time{src.ProviderID(): &t}
		}
		log.FromContext(ctx).Info("resuming the drain of a node after a restart", "Node", n.Name(), "reason", reason)
		q.cluster.MarkForDeletion(src.ProviderID())
		q.Lock()
		q.ProviderIDToMove[src.ProviderID()] = m
		q.moveByName[n.NodeClaim.Name] = m
		q.source <- event.TypedGenericEvent[*v1.NodeClaim]{Object: n.NodeClaim}
		q.Unlock()
	}
}

// resumedDrain is the generator of a move that resumes a drain after a restart. It knows only the drain's reason,
// from the NodeClaim's DisruptionReason condition, and the class that follows from it.
type resumedDrain struct{ reason v1.DisruptionReason }

func (r resumedDrain) Reason() v1.DisruptionReason       { return r.reason }
func (r resumedDrain) BudgetReason() v1.DisruptionReason { return r.reason }
func (r resumedDrain) ConsolidationType() string         { return "" }
func (r resumedDrain) Delay() time.Duration              { return 0 }
func (r resumedDrain) Class() string {
	switch r.reason {
	case v1.DisruptionReasonDrifted:
		return EventualDisruptionClass
	case v1.DisruptionReasonUnhealthy:
		return RepairDisruptionClass
	default:
		return GracefulDisruptionClass
	}
}

// Priority marks a resumed consolidation drain as a consolidation move, so that it drains first as consolidation does.
func (r resumedDrain) Priority() Priority {
	return lo.Ternary(r.Class() == GracefulDisruptionClass, PriorityCost, 0)
}
