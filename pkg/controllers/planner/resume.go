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

// A move lives in memory, so a restart loses it. A source it was draining keeps the record of the drain on its
// NodeClaim: the disruption taint on its node, the Drained=Unknown condition step 2 set when the drain started
// (drainingReason), the DisruptionReason condition, and the termination-timestamp annotation if the drain has a
// deadline. The pass resumes the drain of such a node, if its taint is still there, as a move of its own; it reopens
// the other closed nodes.

// draining reports whether a node is the source of a drain step 2 started and that no move in flight owns: its node
// still has the disruption taint, and its NodeClaim, not being deleted, has Drained=Unknown with the steps' reason.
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

// resume puts a move in flight for each node whose drain a restart interrupted (draining), at step 2: it is marked
// deleting again, before the pass counts budgets, and its drain goes on and removes it once it is empty. The drain
// keeps its start (the Drained condition's transition), so the drain timeout counts from it, and its deadline (the
// annotation). The checks before step 2 run again before it evicts more, since the cluster may have changed while no
// move owned the drain; if one fails, the node is reopened as at any other stop. methods are the disruption methods,
// whose facts the resumed drain takes (resumedFacts).
func (s *Steps) resume(ctx context.Context, methods []Method, nodes ...*state.StateNode) {
	for _, n := range nodes {
		np := &v1.NodePool{}
		if err := s.KubeClient.Get(ctx, types.NamespacedName{Name: n.Labels()[v1.NodePoolLabelKey]}, np); err != nil {
			log.FromContext(ctx).Error(client.IgnoreNotFound(err), "resuming a drain, getting its NodePool", "Node", n.Name())
			continue
		}
		pods, err := n.SharedPods(ctx, s.KubeClient)
		if err != nil {
			log.FromContext(ctx).Error(err, "resuming a drain, listing its pods", "Node", n.Name())
			continue
		}
		reason := v1.DisruptionReason(lo.FindOrElse(n.NodeClaim.Status.Conditions, status.Condition{}, func(c status.Condition) bool {
			return c.Type == v1.ConditionTypeDisruptionReason
		}).Reason)
		src := &Candidate{StateNode: n, NodePool: np}
		m := &Move{ID: uuid.New(), CreatedAt: s.Clock.Now(), Facts: resumedFacts(reason, methods),
			Actions: []Action{{Kind: CloseNode, Source: src}, {Kind: RemoveNode, Source: src}}}
		for _, p := range lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return podutils.IsReschedulable(p) }) {
			m.Actions = append(m.Actions, Action{Kind: UnbindPod, Pod: p, Node: src.Key()})
		}
		m.progress.resumed = true
		cond, _ := lo.Find(n.NodeClaim.Status.Conditions, func(c status.Condition) bool { return c.Type == v1.ConditionTypeDrained })
		m.progress.drainStart = cond.LastTransitionTime.Time
		if t, err := time.Parse(time.RFC3339, n.NodeClaim.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]); err == nil {
			m.progress.deadlines = map[string]*time.Time{src.Key(): &t}
		}
		log.FromContext(ctx).Info("resuming the drain of a node after a restart", "Node", n.Name(), "reason", reason)
		s.Cluster.MarkForDeletion(src.ProviderID())
		s.mu.Lock()
		s.byKey[src.Key()] = m
		s.byName[n.NodeClaim.Name] = m
		s.source <- event.TypedGenericEvent[*v1.NodeClaim]{Object: n.NodeClaim}
		s.mu.Unlock()
	}
}

// resumedFacts are the facts of a resumed drain: it knows only its reason, from the NodeClaim's DisruptionReason
// condition. Its class and budget reason are those of the methods with that reason (methods that share a reason
// share them); for a reason no method has, Drifted is eventual, Unhealthy repair and any other graceful. A resumed
// graceful drain has the cost bit, so it drains first as consolidation does.
func resumedFacts(reason v1.DisruptionReason, methods []Method) Facts {
	f := Facts{Reason: reason, Class: Graceful}
	if m, ok := lo.Find(methods, func(m Method) bool { return m.Facts().Reason == reason }); ok {
		f.Class, f.BudgetReason = m.Facts().Class, m.Facts().BudgetReason
	} else {
		switch reason {
		case v1.DisruptionReasonDrifted:
			f.Class = Eventual
		case v1.DisruptionReasonUnhealthy:
			f.Class = Repair
		}
	}
	f.Priority = lo.Ternary(f.Class == Graceful, PriorityCost, 0)
	return f
}

// ClearDrainRecords removes the record of a drain, the termination-timestamp annotation and the Drained condition, from
// nodes that are reopened after a restart: a later deletion of the node would otherwise read a deadline already past.
func (s *Steps) ClearDrainRecords(ctx context.Context, nodes ...*state.StateNode) error {
	return clearDrain(ctx, s.KubeClient, s.Clock, lo.Filter(nodes, func(n *state.StateNode, _ int) bool { return drainRecorded(n) })...)
}

// IncludeInLoadBalancers removes the load-balancer exclusion label a lost move added (excludeFromLoadBalancers) from
// nodes that are reopened after a restart: those still closed or with a drain's record, whose label has the value a
// move gives it. It goes before the taint and the record come off, so that a node whose reopening is cut short is
// reopened again.
func (s *Steps) IncludeInLoadBalancers(ctx context.Context, nodes ...*state.StateNode) error {
	return includeInLoadBalancers(ctx, s.KubeClient, lo.Filter(nodes, func(n *state.StateNode, _ int) bool {
		if n.Node == nil || n.Node.Labels[corev1.LabelNodeExcludeBalancers] != excludedBy || (n.NodeClaim != nil && !n.NodeClaim.DeletionTimestamp.IsZero()) {
			return false
		}
		return drainRecorded(n) || lo.ContainsBy(n.Node.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) })
	})...)
}

// drainRecorded reports whether a node's NodeClaim, not being deleted, carries a drain's record.
func drainRecorded(n *state.StateNode) bool {
	if n.NodeClaim == nil || !n.NodeClaim.DeletionTimestamp.IsZero() {
		return false
	}
	_, annotated := n.NodeClaim.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]
	return annotated || lo.ContainsBy(n.NodeClaim.Status.Conditions, func(c status.Condition) bool { return c.Type == v1.ConditionTypeDrained })
}
