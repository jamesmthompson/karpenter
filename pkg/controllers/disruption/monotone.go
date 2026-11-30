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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// verdict is what a check's inequality decides about a stored pass whose keys changed.
type verdict int

const (
	// undecided: the changes are of a kind the inequality can't judge; the full check runs again.
	undecided verdict = iota
	// kept: the changes can only keep the check true; the pass stands.
	kept
	// broken: the cheap comparison found the quantity the check relied on gone the unsafe way; the check runs again.
	broken
)

// inequality is one check's direction: the quantities a pass relied on, which way they may move and keep it true, and
// what must fall back to the full check. decide gets the keys and kinds that changed since the pass was stored (and
// whose fingerprints differ).
type inequality struct {
	tolerates string
	fallsBack string
	// tally counts the cheap comparisons; record is false when shadow mode re-validates, and nothing may change.
	decide func(ctx context.Context, s *Snapshot, m *Move, r *checkResult, changed []state.Key, kinds []state.KeyKind, tally func(string), record bool) verdict
}

// monotone is every check's inequality, in one place. A check with no decide is never kept by an inequality: it is
// cheap and runs again whenever what it read changed, or it is never reused.
var monotone = map[string]inequality{
	CheckSources: {
		tolerates: "pods leaving a source: its reschedulable pods stay a subset of the move's planned pods (the pods it " +
			"unbinds), each pod unchanged, and the node otherwise unchanged",
		fallsBack: "any other change to a source; a consolidation source left with no reschedulable pod (consolidation " +
			"leaves empty nodes to emptiness); queue membership, NodePool, PDB, instance type changes",
		decide: decideSources,
	},
	CheckDestinations: {
		tolerates: "pods leaving a source or a destination, and a destination's allocatable growing: on each destination " +
			"node, free allocatable (every resource, pods included) stays at least what the move planned to place there",
		fallsBack: "label, taint, condition, mark or nomination changes on a destination; a new pod on a destination with " +
			"topology spread, pod (anti-)affinity, host ports or volumes; any pod change in a namespace of the move's pods " +
			"with topology spread or pod (anti-)affinity (Namespace keys); pods using DRA (never stored); NodePool, " +
			"instance type, price, PDB and pending-pod changes",
		decide: decideDestinations,
	},
	CheckBudget: {
		tolerates: "remaining allowed disruptions in each NodePool the move deletes from stay at least what the move needs",
		fallsBack: "NodePool changes (its budgets)",
		decide:    decideBudget,
	},
	CheckBalanced: {
		tolerates: "the score in each Balanced NodePool stays at or above its threshold, re-scored from the move's savings, " +
			"its sources' current disruption cost and the NodePool's current totals",
		fallsBack: "NodePool, instance type and price changes (the threshold and the prices)",
		decide:    decideBalanced,
	},
	CheckPods: {
		tolerates: "it is the subset check itself (the sources' reschedulable pods are planned pods or tolerate the " +
			"disruption taint); it runs once, before step 3, and is never reused",
	},
	CheckLimits:     {tolerates: "none: not stored, it reruns when its NodePools change (cheap)"},
	CheckPending:    {tolerates: "none: not stored, each pending pod must still be pending (cheap)"},
	CheckBackoff:    {tolerates: "none: no keys, it always runs"},
	CheckRebootable: {tolerates: "none: no keys, it always reads the API server"},
}

// podsOnlyLeft reports whether a node changed only by losing pods: its fixed part and allocatable are the same, and
// every pod it has now it had then, unchanged.
func podsOnlyLeft(then, now *nodeShape) bool {
	if then == nil || now == nil || then.absent || now.absent {
		return false
	}
	if now.fixed != then.fixed || !resourcesEqual(now.allocatable, then.allocatable) {
		return false
	}
	for id, p := range now.pods {
		if old, ok := then.pods[id]; !ok || old.hash != p.hash {
			return false
		}
	}
	return true
}

func reschedulable(sh *nodeShape) int {
	return lo.CountBy(lo.Values(sh.pods), func(p podShape) bool { return p.reschedulable })
}

func resourcesEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, q := range a {
		if o, ok := b[k]; !ok || o.Cmp(q) != 0 {
			return false
		}
	}
	return true
}

func decideSources(ctx context.Context, s *Snapshot, m *Move, r *checkResult, changed []state.Key, kinds []state.KeyKind, tally func(string), _ bool) verdict {
	if len(kinds) > 0 {
		return undecided
	}
	for _, k := range changed {
		if k.Kind != state.KindNode || !m.ownsSource(k.Name) {
			return undecided
		}
		tally("inequality-cheap-comparisons/" + CheckSources)
		now, ok := s.nodeShape(ctx, k.Name, true)
		then := r.shapes[k.Name]
		if !ok || !podsOnlyLeft(then, now) {
			return undecided
		}
		if m.Priority()&PriorityCost != 0 && m.Reason() == v1.DisruptionReasonUnderutilized && reschedulable(then) > 0 && reschedulable(now) == 0 {
			return undecided
		}
	}
	return kept
}

func decideDestinations(ctx context.Context, s *Snapshot, m *Move, r *checkResult, changed []state.Key, kinds []state.KeyKind, tally func(string), _ bool) verdict {
	if len(kinds) > 0 {
		return undecided
	}
	for _, k := range changed {
		if k.Kind != state.KindNode {
			return undecided
		}
		then := r.shapes[k.Name]
		now, ok := s.nodeShape(ctx, k.Name, m.ownsSource(k.Name))
		if !ok || then == nil {
			return undecided
		}
		tally("inequality-cheap-comparisons/" + CheckDestinations)
		if m.ownsSource(k.Name) {
			if !podsOnlyLeft(then, now) {
				return undecided
			}
			continue
		}
		need, ok := r.destNeeds[k.Name]
		if !ok || now.absent || now.fixed != then.fixed {
			return undecided
		}
		for id, p := range now.pods {
			if old, ok := then.pods[id]; (!ok || old.hash != p.hash) && p.placement {
				return undecided
			}
		}
		if !fits(need, now) {
			return broken
		}
	}
	return kept
}

// fits reports whether a node's free allocatable (allocatable less the requests of its pods; pods counted as pods)
// still covers need.
func fits(need corev1.ResourceList, sh *nodeShape) bool {
	free := resources.Subtract(sh.allocatable, sh.requested)
	free[corev1.ResourcePods] = *resource.NewQuantity(sh.allocatable.Pods().Value()-int64(len(sh.pods)), resource.DecimalSI)
	for name, q := range need {
		if q.IsZero() {
			continue
		}
		have, ok := free[name]
		if !ok || have.Cmp(q) < 0 {
			return false
		}
	}
	return true
}

func decideBudget(ctx context.Context, s *Snapshot, m *Move, _ *checkResult, changed []state.Key, kinds []state.KeyKind, tally func(string), _ bool) verdict {
	if len(kinds) > 0 || lo.SomeBy(changed, func(k state.Key) bool { return k.Kind != state.KindPool && k.Kind != state.KindNodeSet }) {
		return undecided
	}
	tally("inequality-cheap-comparisons/" + CheckBudget)
	budgets, err := s.Budgets(ctx, m.Reason())
	if err != nil {
		return undecided
	}
	return lo.Ternary(BudgetAllows(budgets, m.Sources(), m.Reason()) == nil, kept, broken)
}

func decideBalanced(ctx context.Context, s *Snapshot, m *Move, _ *checkResult, changed []state.Key, kinds []state.KeyKind, tally func(string), record bool) verdict {
	if lo.SomeBy(kinds, func(k state.KeyKind) bool { return k != state.KindPDB && k != state.KindQueue }) ||
		lo.SomeBy(changed, func(k state.Key) bool { return k.Kind != state.KindPool && k.Kind != state.KindNodeSet }) {
		return undecided
	}
	tally("inequality-cheap-comparisons/" + CheckBalanced)
	m.mu.Lock()
	all := m.balancedAllPools
	m.mu.Unlock()
	approved, _, err := balancedScore(ctx, s, m, all, record)
	if err != nil {
		return undecided
	}
	return lo.Ternary(approved, kept, broken)
}
