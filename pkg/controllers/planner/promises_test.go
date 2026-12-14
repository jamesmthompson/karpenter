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

package planner_test

// One property test per promise of PROMISES.md: each runs random worlds (promises_world_test.go) and checks its
// promise at every hook of every step. The worlds are seeded: PROMISE_SEED is the first seed, PROMISE_CASES how many
// worlds each test runs (5 by default), PROMISE_STEPS how many steps each world takes (14). A failure names the
// world's seed and what happened in it; PROMISE_SEED=<seed> PROMISE_CASES=1 runs that world again.

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"time"

	. "github.com/onsi/ginkgo/v2"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// promises are the promises of PROMISES.md, each with the check that tries to break it.
var promises = []promise{
	{id: "F1", title: "a move deletes a source's NodeClaim only once the node is empty", check: func(w *world, at hook) error {
		if at != afterSteps {
			return nil
		}
		pods := w.pods()
		nodes := w.nodes()
		for _, nc := range w.newlyDeleting {
			n, ok := lo.Find(nodes, func(n *corev1.Node) bool { return n.Spec.ProviderID == nc.Status.ProviderID })
			if !ok {
				continue
			}
			w.saw()
			for _, p := range pods {
				if p.Spec.NodeName == n.Name && p.DeletionTimestamp.IsZero() && !podutils.IsTerminal(p) && !podutils.IsOwnedByDaemonSet(p) {
					return fmt.Errorf("NodeClaim %s was deleted while pod %s was still on node %s", nc.Name, p.Name, n.Name)
				}
			}
		}
		return nil
	}},

	{id: "F2", title: "a move evicts and deletes nothing before all its launches are initialized", check: func(w *world, at hook) error {
		if at != afterSteps && at != afterEvictions {
			return nil
		}
		ncs := lo.KeyBy(w.nodeClaims(), func(nc *v1.NodeClaim) string { return nc.Name })
		acting := lo.FilterMap(w.removals, func(r removal, _ int) (*planner.Move, bool) { return r.move, r.move != nil })
		acting = append(acting, w.drainsStarted...)
		for _, nc := range w.newlyDeleting {
			for _, m := range append(w.steps().Moves(), w.gone...) {
				if lo.SomeBy(m.Sources(), func(c *planner.Candidate) bool { return c.NodeClaim.Name == nc.Name }) {
					acting = append(acting, m)
				}
			}
		}
		for _, m := range lo.Uniq(acting) {
			if len(m.Launches()) > 0 {
				w.saw()
			}
			for _, l := range m.Launches() {
				// A launch initialized once may be gone by now: another move may have removed it.
				nc, ok := ncs[l.Name]
				if !w.initialized.Has(l.Name) || (ok && !nc.StatusConditions().IsTrue(v1.ConditionTypeInitialized)) {
					return fmt.Errorf("move %s evicted or deleted while its launch %q wasn't initialized", m.String(), l.Name)
				}
			}
		}
		return nil
	}},

	{id: "F20", title: "a move excludes a source from external load balancers before it evicts a pod from it", check: func(w *world, at hook) error {
		if at != afterSteps && at != afterEvictions {
			return nil
		}
		nodes := w.nodesByName()
		for _, r := range w.removals {
			n, ok := nodes[r.node]
			if r.move == nil || !ok {
				continue
			}
			w.saw()
			if n.Labels[corev1.LabelNodeExcludeBalancers] == "" {
				return fmt.Errorf("move %s removed pod %s from node %s, which isn't excluded from external load balancers", r.move.String(), r.pod.Name, r.node)
			}
		}
		return nil
	}},

	{id: "F21", title: "a graceful move starts its drain within the wait for its launches, or stops", check: func(w *world, at hook) error {
		if at != afterSteps {
			return nil
		}
		limit := w.steps().MaxRetryDuration()
		for _, m := range w.steps().Moves() {
			if m.Facts.Class != planner.Graceful || len(m.Of(planner.UnbindPod)) == 0 || w.drainSeen.Has(m.ID.String()) || w.resumedIDs.Has(m.ID.String()) {
				continue
			}
			w.saw()
			if age := env.Clock.Since(m.CreatedAt); age > limit {
				return fmt.Errorf("graceful move %s is %s old and hasn't started its drain, past the %s the wait for its launches allows", m.String(), age, limit)
			}
		}
		return nil
	}},

	{id: "F3", title: "disruption budgets are never exceeded", check: func(w *world, at hook) error {
		if at != afterPass {
			return nil
		}
		after := w.disrupting()
		// For each NodePool and budget reason of the moves that started: the nodes disrupting before the pass that still
		// are, and every initialized source of those moves, were all disrupting when the last of them started.
		type key struct {
			pool   string
			reason v1.DisruptionReason
		}
		need := map[key]sets.Set[string]{}
		for _, m := range w.started {
			for _, c := range m.Sources() {
				if !c.Initialized() {
					continue
				}
				k := key{c.NodePool.Name, m.Facts.Budget()}
				if need[k] == nil {
					need[k] = sets.New[string]()
				}
				need[k].Insert(c.Name())
			}
		}
		for k, sources := range need {
			w.saw()
			still := sets.New[string]()
			if pre, post := w.disruptingPre[k.pool], after[k.pool]; pre != nil && post != nil {
				still = pre.Intersection(post)
			}
			np := ExpectNodePool(w, k.pool)
			total := 0
			for n := range w.cluster.Nodes() {
				if n.NodeClaim != nil && n.Initialized() && n.Labels()[v1.NodePoolLabelKey] == k.pool {
					total++
				}
			}
			allowed := np.MustGetAllowedDisruptions(env.Clock, total, k.reason)
			// Not Ready nodes don't count against the Unhealthy budget.
			busy := still.Union(sources)
			if k.reason == v1.DisruptionReasonUnhealthy {
				nodes := w.nodesByName()
				busy = sets.New(lo.Filter(busy.UnsortedList(), func(name string, _ int) bool {
					n, ok := nodes[name]
					return sources.Has(name) || !ok || n.DeletionTimestamp != nil || w.cluster.Node(n.Spec.ProviderID).MarkedForDeletion()
				})...)
			}
			if busy.Len() > allowed {
				return fmt.Errorf("NodePool %s allows %d %s disruptions of %d nodes, but %v were disrupting once moves started on %v",
					k.pool, allowed, k.reason, total, sets.List(busy), sets.List(sources))
			}
		}
		return nil
	}},

	{id: "F4", title: "nothing Karpenter launches takes a NodePool past its limits", check: func(w *world, at hook) error {
		if at != afterLaunch || len(w.newNodeClaims) == 0 {
			return nil
		}
		fresh := sets.New(lo.Map(w.newNodeClaims, func(nc *v1.NodeClaim, _ int) string { return nc.Name })...)
		for _, np := range w.pools {
			stored := ExpectNodePool(w, np.Name)
			limit, ok := stored.Spec.Limits[corev1.ResourceCPU]
			if !ok {
				continue
			}
			var old, added, largest int64
			for _, nc := range w.nodeClaims() {
				if nc.Labels[v1.NodePoolLabelKey] != np.Name {
					continue
				}
				cpu := nc.Status.Capacity.Cpu().MilliValue()
				if fresh.Has(nc.Name) {
					added += cpu
					largest = max(largest, cpu)
				} else {
					old += cpu
				}
			}
			if added > 0 {
				w.saw()
			}
			// However the new NodeClaims were ordered, the last was created with all the others counted.
			if added > 0 && old+added-largest > limit.MilliValue() {
				return fmt.Errorf("NodePool %s has a cpu limit of %s; its NodeClaims had %dm before the launches, which added %dm (the largest %dm)",
					np.Name, limit.String(), old, added, largest)
			}
		}
		return nil
	}},

	{id: "F5", title: "a move's evictions never take a PDB past what it allows", check: func(w *world, at hook) error {
		if at != afterEvictions {
			return nil
		}
		now := w.unavailable()
		for _, a := range w.apps {
			if a.pdb == nil {
				continue
			}
			mine := lo.Filter(w.removals, func(r removal, _ int) bool { return r.pod.Labels["app"] == a.name })
			// A drain with a deadline deletes what it couldn't evict at the deadline, by design.
			if len(mine) == 0 || lo.SomeBy(mine, func(r removal) bool { return r.move == nil || !noDeadline(r.move, r.node) }) {
				continue
			}
			w.saw()
			if now[a.name] > max(a.maxUnavailable, w.unavailablePre[a.name]) {
				return fmt.Errorf("moves evicted %s's pods until %d were unavailable (%d before), its PDB allows %d", a.name, now[a.name], w.unavailablePre[a.name], a.maxUnavailable)
			}
		}
		return nil
	}},

	{id: "F6", title: "graceful moves, and eventual moves without a deadline, never disrupt what do-not-disrupt protects", check: func(w *world, at hook) error {
		switch at {
		case afterPass:
			nodes := w.nodesByName()
			pods := w.pods()
			for _, m := range w.started {
				for _, c := range m.Sources() {
					if m.Facts.Class == planner.Repair {
						continue
					}
					if n, ok := nodes[c.Name()]; ok && n.Annotations[v1.DoNotDisruptAnnotationKey] == "true" {
						return fmt.Errorf("%s move %s started on node %s, which has do-not-disrupt", m.Facts.Class, m.String(), c.Name())
					}
					w.saw()
					if !noDeadline(m, c.Name()) {
						continue
					}
					for _, p := range pods {
						if p.Spec.NodeName == c.Name() && p.DeletionTimestamp.IsZero() && p.Annotations[v1.DoNotDisruptAnnotationKey] == "true" {
							return fmt.Errorf("move %s started on node %s, whose pod %s has do-not-disrupt, with no drain deadline", m.String(), c.Name(), p.Name)
						}
					}
				}
			}
		case afterEvictions:
			for _, r := range w.removals {
				if r.move == nil || r.pod.Annotations[v1.DoNotDisruptAnnotationKey] != "true" {
					continue
				}
				w.saw()
				if noDeadline(r.move, r.node) {
					return fmt.Errorf("move %s evicted pod %s, which has do-not-disrupt, from %s with no drain deadline", r.move.String(), r.pod.Name, r.node)
				}
			}
		}
		return nil
	}},

	{id: "F7", title: "a move that stops or fails gives its sources back as it found them", check: func(w *world, at hook) error {
		if at != afterSteps {
			return nil
		}
		for _, m := range w.gone {
			w.saw()
			for _, c := range m.Sources() {
				if err := w.reopened(c.Name()); err != nil {
					return fmt.Errorf("move %s ended: %w", m.String(), err)
				}
			}
		}
		return nil
	}},

	{id: "F8", title: "a node is closed or marked only while a move has it, or it is being deleted", check: func(w *world, at hook) error {
		if at == afterLaunch {
			return nil
		}
		if len(w.started)+len(w.gone) > 0 {
			w.saw()
		}
		return w.noneClosedOutsideMoves()
	}},

	{id: "F9", title: "after a restart, the first pass resumes or reopens every node a lost move had", check: func(w *world, at hook) error {
		if at != afterPass || !w.restarted {
			return nil
		}
		byNode := w.movesByNode()
		for _, m := range w.sourcesBefore {
			w.saw()
			for _, c := range m.Sources() {
				if _, ok := byNode[c.Name()]; ok {
					continue
				}
				if err := w.reopened(c.Name()); err != nil {
					return fmt.Errorf("after the restart, the node of lost move %s: %w", m.String(), err)
				}
			}
		}
		return nil
	}},

	{id: "F10", title: "a node is a source of at most one move, and no method's candidate while it is", check: func(w *world, at hook) error {
		if at != afterPass && at != afterSteps {
			return nil
		}
		owner := map[string]string{}
		if len(w.steps().Moves()) > 1 {
			w.saw()
		}
		for _, m := range w.steps().Moves() {
			for _, c := range m.Sources() {
				if o, ok := owner[c.Name()]; ok && o != m.ID.String() {
					return fmt.Errorf("node %s is a source of moves %s and %s", c.Name(), o, m.ID)
				}
				owner[c.Name()] = m.ID.String()
			}
		}
		for _, class := range []planner.Class{planner.Graceful, planner.Eventual, planner.Repair} {
			cs, err := w.exec.Reader().Candidates(w.ctx, class)
			if err != nil {
				return nil
			}
			for _, c := range cs {
				if _, ok := owner[c.Name()]; ok {
					return fmt.Errorf("node %s is a %s candidate while move %s has it", c.Name(), class, owner[c.Name()])
				}
			}
		}
		return nil
	}},

	{id: "F11", title: "a move planning takes passes its checks before step 1 when nothing changed", check: func(w *world, at hook) error {
		if at != endOfStep {
			return nil
		}
		for _, method := range w.methods() {
			p, err := planner.NewPass(w.exec.Reader(), recorder, planner.NewMemory()).Generate(w.ctx, method, nil)
			if err != nil {
				continue
			}
			for _, m := range p.Moves() {
				w.saw()
				if err := planner.RunChecks(w.ctx, w.exec.Reader().Before(planner.Step1, nil), m, planner.Step1); err != nil && planner.IsStop(err) {
					return fmt.Errorf("%T planned %s, and its check before step 1 failed at once: %w", method, m.String(), err)
				}
			}
		}
		return nil
	}},

	{id: "F12", title: "ranking is the same whatever order the moves come in", check: func(w *world, at hook) error {
		if at != endOfStep {
			return nil
		}
		var moves []*planner.Move
		for _, method := range w.methods() {
			p, err := planner.NewPass(w.exec.Reader(), recorder, planner.NewMemory()).Generate(w.ctx, method, nil)
			if err == nil {
				moves = append(moves, p.Moves()...)
			}
		}
		if len(moves) > 1 {
			w.saw()
		}
		want := lo.Map(planner.Rank(moves), func(m *planner.Move, _ int) string { return m.ID.String() })
		for range 3 {
			shuffled := append([]*planner.Move(nil), moves...)
			w.rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			if got := lo.Map(planner.Rank(shuffled), func(m *planner.Move, _ int) string { return m.ID.String() }); fmt.Sprint(got) != fmt.Sprint(want) {
				return fmt.Errorf("moves ranked %v, and %v when shuffled", want, got)
			}
		}
		return nil
	}},

	{id: "F13", title: "a consolidation move launches only what costs less than its sources, at the prices when it starts", check: func(w *world, at hook) error {
		if at != afterPass {
			return nil
		}
		for _, m := range w.started {
			if m.Facts.Reason != v1.DisruptionReasonUnderutilized || len(m.Launches()) == 0 {
				continue
			}
			w.saw()
			sources := lo.SumBy(m.Sources(), func(c *planner.Candidate) float64 { return w.priceOf(c.NodeClaim) })
			launches := lo.SumBy(m.Launches(), func(l *planner.Launch) float64 { return w.maxPrice(l) })
			if planner.PriceOf(launches) >= planner.PriceOf(sources) {
				return fmt.Errorf("move %s launches what may cost %.6f for sources that cost %.6f", m.String(), launches, sources)
			}
		}
		return nil
	}},

	{id: "F14", title: "a move in a Balanced NodePool starts only if its score meets the bound", check: func(w *world, at hook) error {
		if at != afterPass {
			return nil
		}
		for _, m := range w.started {
			if m.Facts.Budget() != v1.DisruptionReasonUnderutilized || len(m.Of(planner.UnbindPod)) == 0 {
				continue
			}
			for _, pool := range lo.Uniq(lo.Map(m.Sources(), func(c *planner.Candidate, _ int) string { return c.NodePool.Name })) {
				np := ExpectNodePool(w, pool)
				if !np.Spec.Disruption.ConsolidationPolicy.IsBalanced() || len(lo.Uniq(lo.Map(m.Sources(), func(c *planner.Candidate, _ int) string { return c.NodePool.Name }))) > 1 {
					continue
				}
				w.saw()
				cost := w.poolCostPre[pool]
				disruption := lo.SumBy(m.Sources(), func(c *planner.Candidate) float64 { return c.RescheduleDisruptionCost })
				total := 0.0
				for name, d := range w.disruptionPre[pool] {
					if c, ok := lo.Find(m.Sources(), func(c *planner.Candidate) bool { return c.Name() == name }); ok {
						total += c.RescheduleDisruptionCost
					} else {
						total += d
					}
				}
				if cost <= 0 || total <= 0 {
					return fmt.Errorf("move %s started in Balanced NodePool %s, whose totals are %.4f and %.4f", m.String(), pool, cost, total)
				}
				score := lo.Ternary(disruption == 0, math.Inf(1), (m.Savings()/cost)/(disruption/total))
				if score < 1/float64(v1.BalancedK)-1e-9 {
					return fmt.Errorf("move %s started in Balanced NodePool %s with score %.4f, under %.4f", m.String(), pool, score, 1/float64(v1.BalancedK))
				}
			}
		}
		return nil
	}},

	{id: "F15", title: "a graceful drain has no deadline, and an eventual one only the NodeClaim's", check: func(w *world, at hook) error {
		if at != afterSteps {
			return nil
		}
		ncs := lo.KeyBy(w.nodeClaims(), func(nc *v1.NodeClaim) string { return nc.Name })
		for _, m := range w.drainsStarted {
			for _, c := range m.Sources() {
				nc, ok := ncs[c.NodeClaim.Name]
				if !ok {
					continue
				}
				w.saw()
				stamp, stamped := nc.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]
				var bound *time.Duration
				switch m.Facts.Class {
				case planner.Graceful:
				case planner.Eventual, planner.Repair:
					if tgp := nc.Spec.TerminationGracePeriod; tgp != nil {
						bound = &tgp.Duration
					}
					if m.Facts.Class == planner.Repair && bound == nil {
						continue
					}
				}
				switch {
				case bound == nil && stamped:
					return fmt.Errorf("%s move %s stamped a drain deadline %s on %s, which has none", m.Facts.Class, m.String(), stamp, nc.Name)
				case bound != nil && m.Facts.Class == planner.Eventual && !stamped:
					return fmt.Errorf("move %s drains %s with no deadline, though its terminationGracePeriod is %s", m.String(), nc.Name, *bound)
				case bound != nil && stamped:
					deadline, err := time.Parse(time.RFC3339, stamp)
					if err == nil && deadline.After(env.Clock.Now().Add(*bound).Add(time.Second)) {
						return fmt.Errorf("move %s stamped %s on %s, later than its bound %s from now", m.String(), stamp, nc.Name, *bound)
					}
				}
			}
		}
		return nil
	}},

	{id: "F16", title: "a move starts draining only when its pods have room to go", check: func(w *world, at hook) error {
		if at != afterSteps {
			return nil
		}
		pods := w.pods()
		inFlight := sets.New(lo.Keys(w.movesByNode())...)
		for _, m := range w.drainsStarted {
			w.saw()
			if w.launchesTaken(m, pods) {
				continue
			}
			own := sets.New(lo.Map(m.Sources(), func(c *planner.Candidate, _ int) string { return c.Name() })...)
			moving := lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return own.Has(p.Spec.NodeName) && !podutils.IsOwnedByDaemonSet(p) })
			room := map[string]int64{}
			var largest int64
			for _, n := range w.nodes() {
				if !schedulable(n) || inFlight.Has(n.Name) || own.Has(n.Name) {
					continue
				}
				f := free(n, pods)
				room[n.Labels[corev1.LabelTopologyZone]] += f
				largest = max(largest, f)
			}
			need := map[string]int64{}
			var total int64
			for _, p := range moving {
				cpu := p.Spec.Containers[0].Resources.Requests.Cpu().MilliValue()
				need[p.Spec.NodeSelector[corev1.LabelTopologyZone]] += cpu
				total += cpu
				if cpu > largest {
					return fmt.Errorf("move %s started draining pod %s (%dm) when no node has room for it (the most is %dm)", m.String(), p.Name, cpu, largest)
				}
			}
			if total > lo.Sum(lo.Values(room)) {
				return fmt.Errorf("move %s started draining %dm of pods with %dm free", m.String(), total, lo.Sum(lo.Values(room)))
			}
			for zone, n := range need {
				if zone != "" && n > room[zone] {
					return fmt.Errorf("move %s started draining %dm of pods for %s with %dm free there", m.String(), n, zone, room[zone])
				}
			}
		}
		return nil
	}},

	{id: "F17", title: "moves place pods only where the placement rules allow, and never count the same room twice", check: func(w *world, at hook) error {
		if at != afterPass {
			return nil
		}
		nodes := w.nodesByName()
		pods := w.pods()
		planned := map[string]int64{}
		for _, m := range w.started {
			for _, a := range m.Of(planner.BindPod) {
				w.saw()
				zone := a.Pod.Spec.NodeSelector[corev1.LabelTopologyZone]
				if a.Dest == nil {
					for i, l := range m.Launches() {
						if a.Node == planner.NewNodeName(i) && zone != "" && !l.Requirements.Get(corev1.LabelTopologyZone).Has(zone) {
							return fmt.Errorf("move %s plans pod %s, which needs %s, on a launch that may be elsewhere", m.String(), a.Pod.Name, zone)
						}
					}
					continue
				}
				n, ok := nodes[a.Dest.Name()]
				if !ok {
					return fmt.Errorf("move %s plans pod %s on node %s, which is gone", m.String(), a.Pod.Name, a.Dest.Name())
				}
				if !n.DeletionTimestamp.IsZero() || lo.SomeBy(n.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) }) {
					return fmt.Errorf("move %s plans pod %s on node %s, which is closed or deleting", m.String(), a.Pod.Name, n.Name)
				}
				if zone != "" && n.Labels[corev1.LabelTopologyZone] != zone {
					return fmt.Errorf("move %s plans pod %s, which needs %s, on node %s in %s", m.String(), a.Pod.Name, zone, n.Name, n.Labels[corev1.LabelTopologyZone])
				}
				if a.Pod.Spec.NodeName != n.Name {
					planned[n.Name] += a.Pod.Spec.Containers[0].Resources.Requests.Cpu().MilliValue()
				}
			}
		}
		for name, cpu := range planned {
			if f := free(nodes[name], pods); cpu > f {
				return fmt.Errorf("moves that started together plan %dm of pods on node %s, which has %dm free", cpu, name, f)
			}
		}
		return nil
	}},

	{id: "F18", title: "a method's own checks run before the steps they name, and a failing one stops the move", check: func(w *world, at hook) error {
		last := func(m *planner.Move, s planner.Step) (ownCheckRun, bool) {
			runs := lo.Filter(w.ownChecks[m.ID.String()], func(r ownCheckRun, _ int) bool { return r.step == s })
			return lo.Last(runs)
		}
		switch at {
		case afterPass:
			for _, m := range w.started {
				w.saw()
				if r, ok := last(m, planner.Step1); !ok || r.failed {
					return fmt.Errorf("move %s started though its own check before step 1 %s", m.String(), lo.Ternary(ok, "failed", "never ran"))
				}
			}
		case afterSteps:
			for _, m := range w.drainsStarted {
				// A drain resumed after a restart has its method's reason and class, not its checks (resume.go).
				if w.resumedIDs.Has(m.ID.String()) {
					continue
				}
				if r, ok := last(m, planner.Step2); !ok || r.failed {
					return fmt.Errorf("move %s started draining though its own check before step 2 %s", m.String(), lo.Ternary(ok, "failed", "never ran"))
				}
			}
		}
		return nil
	}},

	{id: "F19", title: "a move starts only on nodes that are still its method's candidates", check: func(w *world, at hook) error {
		if at != afterPass {
			return nil
		}
		nodes := w.nodesByName()
		pods := w.pods()
		for _, m := range w.started {
			for _, c := range m.Sources() {
				w.saw()
				nc := ExpectNodeClaimNamed(w, c.NodeClaim.Name)
				n := nodes[c.Name()]
				if nc == nil || n == nil {
					return fmt.Errorf("move %s started on node %s, which is gone", m.String(), c.Name())
				}
				var why string
				switch m.Facts.Reason {
				case v1.DisruptionReasonEmpty:
					if p, ok := lo.Find(pods, func(p *corev1.Pod) bool {
						return p.Spec.NodeName == n.Name && p.DeletionTimestamp.IsZero() && !podutils.IsOwnedByDaemonSet(p)
					}); ok {
						why = "pod " + p.Name + " is on it"
					}
				case v1.DisruptionReasonUnderutilized:
					if !nc.StatusConditions().IsTrue(v1.ConditionTypeConsolidatable) {
						why = "it isn't Consolidatable"
					}
				case v1.DisruptionReasonDrifted:
					if !nc.StatusConditions().IsTrue(v1.ConditionTypeDrifted) {
						why = "it isn't Drifted"
					}
				case v1.DisruptionReasonUnhealthy:
					if !lo.SomeBy(n.Status.Conditions, func(c corev1.NodeCondition) bool { return c.Type == "BadNode" && c.Status == corev1.ConditionFalse }) {
						why = "it isn't unhealthy"
					}
				}
				if why == "" && !nc.StatusConditions().IsTrue(v1.ConditionTypeInitialized) && m.Facts.Class != planner.Repair {
					why = "it isn't initialized"
				}
				if why != "" {
					return fmt.Errorf("%s move %s started on node %s, but %s", m.Facts.Reason, m.String(), n.Name, why)
				}
			}
		}
		return nil
	}},
}

// The worlds run once, and each promise's test reports what they found about it.
var _ = Describe("Promises", Ordered, ContinueOnFailure, func() {
	var results map[string]*promiseResult
	BeforeAll(func() { results = runPromises(promises) })
	for _, p := range promises {
		It(p.id+": "+p.title, Label(p.id), func() {
			r := results[p.id]
			if r.broken != "" {
				Fail(r.broken)
			}
			// The worlds depend on Karpenter's own random choices too, so a promise a few worlds don't reach is reported,
			// not failed.
			if r.exercised == 0 {
				Skip(fmt.Sprintf("no world exercised %s in %d worlds of %d steps (PROMISE_SEED=%d); run more (PROMISE_CASES)", p.id, promiseCases, promiseSteps, promiseSeed))
			}
			GinkgoWriter.Printf("%s exercised %d times\n", p.id, r.exercised)
		})
	}
})

// launchesTaken reports whether a pod that isn't one the move binds is on a node one of its launches became: the
// one case where a move drains though its pods don't all fit (destinations.go, launchesTaken).
func (w *world) launchesTaken(m *planner.Move, pods []*corev1.Pod) bool {
	own := sets.New(lo.Map(m.Of(planner.BindPod), func(a planner.Action, _ int) string { return string(a.Pod.UID) })...)
	ncs := lo.KeyBy(w.nodeClaims(), func(nc *v1.NodeClaim) string { return nc.Name })
	for _, l := range m.Launches() {
		nc, ok := ncs[l.Name]
		if !ok {
			continue
		}
		for _, n := range w.nodes() {
			if n.Spec.ProviderID != nc.Status.ProviderID {
				continue
			}
			if lo.SomeBy(pods, func(p *corev1.Pod) bool {
				return p.Spec.NodeName == n.Name && !own.Has(string(p.UID)) && p.DeletionTimestamp.IsZero()
			}) {
				return true
			}
		}
	}
	return false
}

// noDeadline reports whether a move's drain of a source has no deadline: what it can't evict, it never deletes.
func noDeadline(m *planner.Move, node string) bool {
	src, ok := lo.Find(m.Sources(), func(c *planner.Candidate) bool { return c.Name() == node })
	return ok && m.DrainBound(src) == nil
}

// checkedMethod is a method with two checks of its own, which fail at random: one before step 1, one before step 2.
// It records each run (world.ownChecks).
type checkedMethod struct {
	planner.Method
	w *world
}

// Finished, Disrupted and Reboot pass on what the framework tells the method, if it listens.
func (c *checkedMethod) Finished(ctx context.Context, m *planner.Move, o planner.Outcome) {
	if f, ok := c.Method.(planner.Finisher); ok {
		f.Finished(ctx, m, o)
	}
}

func (c *checkedMethod) Disrupted(m *planner.Move, cand *planner.Candidate) {
	if r, ok := c.Method.(planner.Reporter); ok {
		r.Disrupted(m, cand)
	}
}

func (c *checkedMethod) Reboot(ctx context.Context, m *planner.Move) error {
	if r, ok := c.Method.(planner.Rebooter); ok {
		return r.Reboot(ctx, m)
	}
	return fmt.Errorf("%T reboots no node", c.Method)
}

func (c *checkedMethod) Facts() planner.Facts {
	f := c.Method.Facts()
	run := func(ctx context.Context, r *planner.Reader, m *planner.Move) error {
		w := c.w
		// The methods of a round generate at once, so the verdict is a function of the world, the move's sources, the
		// step and how many times the check ran on the move, not of the order they run in. Once it fails on a move in a
		// step of the world it keeps failing there, so a check run again at once (shadow mode) agrees.
		w.ownMu.Lock()
		defer w.ownMu.Unlock()
		runs := w.ownChecks[m.ID.String()]
		h := fnv.New64a()
		fmt.Fprint(h, w.seed, w.step, r.Step(), len(runs), lo.Map(m.Sources(), func(c *planner.Candidate, _ int) string { return c.Name() }))
		failed := h.Sum64()%10 == 0 || lo.SomeBy(runs, func(run ownCheckRun) bool { return run.failed && run.at == w.step && run.step == r.Step() })
		w.ownChecks[m.ID.String()] = append(runs, ownCheckRun{step: r.Step(), at: w.step, failed: failed})
		if failed {
			return planner.Fail("the promise test's own check fails")
		}
		return nil
	}
	f.Checks = append(append([]planner.Check(nil), f.Checks...),
		planner.Check{Name: "promise-step-1", Run: run},
		planner.Check{Name: "promise-step-2", Steps: []planner.Step{planner.Step2}, Run: run})
	return f
}

// methods are the disruption methods, as a pass's rounds have them.
func (w *world) methods() []planner.Method {
	r := disruption.NewRounds(w.ctx, w.cluster, env.Client, env.Clock, cloudProvider, w.backoff, disruption.WithDelay(0))
	return append(r.First, r.Second...)
}

func (w *world) nodesByName() map[string]*corev1.Node {
	return lo.KeyBy(w.nodes(), func(n *corev1.Node) string { return n.Name })
}

// reopened says why a node isn't as a move found it, or nil: it has no disrupted taint, its NodeClaim has no
// DisruptionReason, drain record or deletion mark, and none of its pods waits for eviction. A node whose NodeClaim is
// being deleted, or gone, passes: another controller, or step 3, owns it.
func (w *world) reopened(name string) error {
	n, ok := w.nodesByName()[name]
	if !ok {
		return nil
	}
	nc := w.nodeClaimOf(n, w.nodeClaims())
	if nc == nil || !nc.DeletionTimestamp.IsZero() {
		return nil
	}
	switch {
	case lo.SomeBy(n.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) }):
		return fmt.Errorf("node %s still has the disrupted taint", name)
	case n.Labels[corev1.LabelNodeExcludeBalancers] != "":
		// No world labels a node itself, so the label is a move's.
		return fmt.Errorf("node %s is still excluded from external load balancers", name)
	case nc.StatusConditions().Get(v1.ConditionTypeDisruptionReason) != nil:
		return fmt.Errorf("NodeClaim %s still has DisruptionReason", nc.Name)
	case nc.StatusConditions().Get(v1.ConditionTypeDrained) != nil:
		return fmt.Errorf("NodeClaim %s still has Drained", nc.Name)
	case nc.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey] != "":
		return fmt.Errorf("NodeClaim %s still has a drain deadline", nc.Name)
	}
	if sn := w.cluster.Node(nc.Status.ProviderID); sn != nil && sn.MarkedForDeletion() {
		return fmt.Errorf("node %s is still marked for deletion", name)
	}
	for _, p := range w.pods() {
		if p.Spec.NodeName == name && w.queue.Has(p) {
			return fmt.Errorf("pod %s on node %s still waits for eviction", p.Name, name)
		}
	}
	return nil
}

// noneClosedOutsideMoves says which node is closed, marked or has a DisruptionReason with no move in flight having it,
// and isn't being deleted, or nil.
func (w *world) noneClosedOutsideMoves() error {
	byNode := w.movesByNode()
	ncs := w.nodeClaims()
	for _, n := range w.nodes() {
		if _, ok := byNode[n.Name]; ok {
			continue
		}
		nc := w.nodeClaimOf(n, ncs)
		if nc == nil || !nc.DeletionTimestamp.IsZero() || !n.DeletionTimestamp.IsZero() {
			continue
		}
		switch {
		case lo.SomeBy(n.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) }):
			return fmt.Errorf("node %s has the disrupted taint, and no move has it", n.Name)
		case nc.StatusConditions().Get(v1.ConditionTypeDisruptionReason) != nil:
			return fmt.Errorf("NodeClaim %s has DisruptionReason, and no move has it", nc.Name)
		case n.Labels[corev1.LabelNodeExcludeBalancers] != "":
			return fmt.Errorf("node %s is excluded from external load balancers, and no move has it", n.Name)
		}
		if sn := w.cluster.Node(nc.Status.ProviderID); sn != nil && sn.MarkedForDeletion() {
			return fmt.Errorf("node %s is marked for deletion, and no move has it", n.Name)
		}
	}
	return nil
}

// priceOf is what a NodeClaim's offering costs now.
func (w *world) priceOf(nc *v1.NodeClaim) float64 {
	it, ok := lo.Find(w.instanceTypes, func(it *cloudprovider.InstanceType) bool { return it.Name == nc.Labels[corev1.LabelInstanceTypeStable] })
	if !ok {
		return 0
	}
	o, ok := lo.Find(it.Offerings, func(o *cloudprovider.Offering) bool {
		return o.Requirements.Get(corev1.LabelTopologyZone).Any() == nc.Labels[corev1.LabelTopologyZone] &&
			o.Requirements.Get(v1.CapacityTypeLabelKey).Any() == nc.Labels[v1.CapacityTypeLabelKey]
	})
	return lo.Ternary(ok, o.Price, 0)
}

// maxPrice is the most a launch could cost now: its dearest offering its requirements allow.
func (w *world) maxPrice(l *planner.Launch) float64 {
	reqs := scheduling.NewRequirements(l.Requirements.Values()...)
	out := 0.0
	for _, it := range w.instanceTypes {
		if !reqs.Get(corev1.LabelInstanceTypeStable).Has(it.Name) {
			continue
		}
		for _, o := range it.Offerings {
			if reqs.IsCompatible(o.Requirements) {
				out = max(out, o.Price)
			}
		}
	}
	return out
}

// ExpectNodePool is the stored NodePool.
func ExpectNodePool(w *world, name string) *v1.NodePool {
	GinkgoHelper()
	np, ok := lo.Find(w.pools, func(np *v1.NodePool) bool { return np.Name == name })
	if !ok {
		return &v1.NodePool{}
	}
	return ExpectExists(w.ctx, env.Client, np)
}

// ExpectNodeClaimNamed is the stored NodeClaim, or nil.
func ExpectNodeClaimNamed(w *world, name string) *v1.NodeClaim {
	nc, _ := lo.Find(w.nodeClaims(), func(nc *v1.NodeClaim) bool { return nc.Name == name })
	return nc
}
