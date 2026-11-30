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
	"errors"
	"hash"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// checkResult is a check's stored pass: the cluster state version read before the check ran, what it read (Check.Keys),
// the instant it read at if it depends on the clock, and the fingerprints of the keys that have one. It is valid while
// the epoch is the same, the reader's clock is at until (if set), no kind it read changed, and every key it read either
// didn't change or has the same fingerprint. Only passes are stored: a failure stops the move.
type checkResult struct {
	epoch        uint64
	at           uint64
	read         read
	until        time.Time
	fingerprints map[state.Key]uint64
	// invalid is set when something the keys don't cover made the pass stale (a competing pending pod).
	invalid bool
	// shapes are the shapes of the nodes among its keys, and destNeeds what a destinations pass placed on each existing
	// node: the inequalities compare them (monotone.go).
	shapes    map[string]*nodeShape
	destNeeds map[string]corev1.ResourceList
}

func (m *Move) result(name string) *checkResult {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.results[name]
}

func (m *Move) storeResult(name string, r *checkResult) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.results == nil {
		m.results = map[string]*checkResult{}
	}
	m.results[name] = r
}

func (m *Move) dropResult(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.results, name)
}

// invalidate marks the move's stored pass of a check stale.
func (m *Move) invalidate(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.results[name]; ok {
		r.invalid = true
	}
}

// setDestinations records what the move's last destinations check read, the existing nodes it placed pods on, and
// what it placed on each (the requests of the move's pods there, and their number as pods).
func (m *Move) setDestinations(r read, nodes sets.Set[string], needs map[string]corev1.ResourceList) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.destKeys, m.destNodes, m.destNeeds = r, nodes, needs
}

func (m *Move) setCheckedScore(score float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checkedScore = &score
}

// CheckedScore is the lowest Balanced score the move's balanced check last found, re-scored when its inequality kept
// its pass. It is false before the check has run, or when the move has no checked NodePool.
func (m *Move) CheckedScore() (float64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return lo.FromPtr(m.checkedScore), m.checkedScore != nil
}

func (m *Move) setBalancedAllPools(all bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.balancedAllPools = all
}

func (m *Move) destinationNeeds() map[string]corev1.ResourceList {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.destNeeds
}

func (m *Move) destinationNodes() sets.Set[string] {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.destNodes
}

func (m *Move) destinationKeys() read {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.destKeys
}

// Check evaluates the move's predicate before a step: the checks that run before that step, in order. s is the
// execution round's snapshot; if it is nil, the first check that runs takes one. A check that stores its pass and
// passed at an earlier step is not run again while its pass is still valid (checkResult). Once every check passed, the
// keys each read are re-validated against the version read when the step's checks began: a check whose keys changed
// in the meantime runs once more, so the step's checks agree with each other, and if they change again the step goes
// ahead. The first failing check stops the move with a *PredicateError naming it.
func (m *Move) Check(ctx context.Context, s *Snapshot, step Step) error {
	var checks []Check
	reads := map[string]read{}
	var stepAt uint64
	for _, c := range m.Predicate {
		if !lo.Contains(c.Steps, step) {
			continue
		}
		if s == nil && c.from != nil {
			s = c.from.Snapshot()
			s.v.sync(ctx, c.from.kubeClient)
		}
		if len(checks) == 0 && s != nil {
			stepAt = s.ch.cluster.Version()
		}
		checks = append(checks, c)
		r, err := m.runCheck(ctx, s, c, step, true)
		if err != nil {
			return err
		}
		reads[c.Name] = r
	}
	if s == nil || s.v.frozen {
		return nil
	}
	for _, c := range checks {
		r, ok := reads[c.Name]
		if !ok || c.Keys == nil || !s.changedSince(stepAt, r) {
			continue
		}
		count("step-reruns/" + c.Name)
		if _, err := m.runCheck(ctx, s, c, step, false); err != nil {
			return err
		}
	}
	return nil
}

// runCheck runs one check, or reuses its stored pass, and returns what it read.
func (m *Move) runCheck(ctx context.Context, s *Snapshot, c Check, step Step, reuse bool) (read, error) {
	if reuse && c.store && s != nil && !s.v.frozen {
		if c.Name == CheckDestinations {
			s.v.pushPendingChanges(ctx, s)
		}
		if r := m.result(c.Name); r != nil && s.resultValid(ctx, m, c.Name, r) {
			countf("check-reused/%s", c.Name)
			if shadowEnabled() {
				s.shadowCheck(ctx, m, c, step, r)
			}
			return r.read, nil
		}
	}
	var epoch, at uint64
	if s != nil {
		epoch, at = s.ch.cluster.Epoch(), s.ch.cluster.Version()
	}
	countf("check-runs/%s", c.Name)
	if err := c.Run(ctx, s, m, step); err != nil {
		m.dropResult(c.Name)
		if f, ok := lo.ErrorsAs[*checkFailure](err); ok {
			return read{}, &PredicateError{Check: c.Name, Step: step, Err: f.err}
		}
		return read{}, err
	}
	if c.Keys == nil || s == nil {
		return read{}, nil
	}
	r := c.Keys(ctx, s, m)
	if c.store && !r.noStore && !s.v.frozen {
		m.storeResult(c.Name, s.newResult(ctx, m, epoch, at, r))
		if c.Name == CheckDestinations {
			s.v.watchDestinations(ctx, s, m, m.destinationNodes(), at)
		}
	}
	return r, nil
}

// changedSince reports whether anything r names changed after version at.
func (s *Snapshot) changedSince(at uint64, r read) bool {
	if _, changed := s.ch.cluster.ChangedSince(at, r.keys...); changed {
		return true
	}
	return lo.SomeBy(r.kinds, func(k state.KeyKind) bool { return s.ch.cluster.KindLastChanged(k) > at })
}

// newResult stores a pass read at version at, with the fingerprints of its keys that have one, and the shapes of the
// nodes among them, which the inequalities compare (monotone.go). Both are taken now, so they are kept only if none of
// the keys changed since at: then they describe what the check read.
func (s *Snapshot) newResult(ctx context.Context, m *Move, epoch, at uint64, r read) *checkResult {
	res := &checkResult{epoch: epoch, at: at, read: r, destNeeds: m.destinationNeeds()}
	if r.clock {
		res.until = s.now()
	}
	fps := map[state.Key]uint64{}
	shapes := map[string]*nodeShape{}
	for _, k := range r.keys {
		if k.Kind == state.KindNode {
			if sh, ok := s.nodeShape(ctx, k.Name, m.ownsSource(k.Name)); ok {
				shapes[k.Name] = sh
				fps[k] = sh.fingerprint()
			}
			continue
		}
		if fp, ok := s.fingerprint(ctx, m, k); ok {
			fps[k] = fp
		}
	}
	if !s.changedSince(at, read{keys: r.keys}) {
		res.fingerprints, res.shapes = fps, shapes
	}
	return res
}

// resultValid reports whether a stored pass is still valid for the snapshot's reader, and counts what made it stale.
// A pass whose keys changed is kept if each changed key has the same fingerprint; otherwise the check's inequality
// (monotone) decides whether the changes can only keep it true, and only if it can't decide does the check run again.
func (s *Snapshot) resultValid(ctx context.Context, m *Move, name string, r *checkResult) bool {
	return s.validate(ctx, m, name, r, false)
}

// validate is resultValid. Shadow mode re-validates quietly: it counts nothing and changes nothing.
func (s *Snapshot) validate(ctx context.Context, m *Move, name string, r *checkResult, quiet bool) bool {
	tally := lo.Ternary(quiet, func(string) {}, count)
	switch {
	case r.invalid:
		tally("invalidations/competing-pending-pod")
		return false
	case r.epoch != s.ch.cluster.Epoch():
		tally("invalidations/epoch")
		return false
	case !r.until.IsZero() && !r.until.Equal(s.now()):
		tally("invalidations/clock")
		return false
	}
	var changed []state.Key
	var kinds []state.KeyKind
	for _, kind := range r.read.kinds {
		if s.ch.cluster.KindLastChanged(kind) > r.at {
			kinds = append(kinds, kind)
		}
	}
	for _, k := range r.read.keys {
		if s.ch.cluster.LastChanged(k) <= r.at {
			continue
		}
		if want, ok := r.fingerprints[k]; ok {
			if got, ok := s.fingerprint(ctx, m, k); ok && got == want {
				tally("fingerprint-matches/" + k.Kind.String())
				continue
			}
		}
		changed = append(changed, k)
	}
	if len(changed) == 0 && len(kinds) == 0 {
		return true
	}
	ineq, ok := monotone[name]
	if !ok || ineq.decide == nil {
		countStale(tally, changed, kinds)
		return false
	}
	tally("inequality-comparisons/" + name)
	switch ineq.decide(ctx, s, m, r, changed, kinds, tally, !quiet) {
	case kept:
		tally("kept-by-inequality/" + name)
		return true
	case broken:
		tally("broken-by-inequality/" + name)
		return false
	default:
		tally("fallbacks-to-full/" + name)
		countStale(tally, changed, kinds)
		return false
	}
}

func countStale(tally func(string), changed []state.Key, kinds []state.KeyKind) {
	if len(kinds) > 0 {
		tally("invalidations/" + kinds[0].String())
	} else if len(changed) > 0 {
		tally("invalidations/" + changed[0].Kind.String())
	}
}

// fingerprint hashes the fields of what k names that checks read, for the kinds that have one: a node (nodeShape) and a
// pending pod (whether it exists, is unbound and is deleting). A move's own sources leave out the disruption taint and
// the DisruptionReason condition its step 1 adds, so its own write doesn't make its passes stale.
func (s *Snapshot) fingerprint(ctx context.Context, m *Move, k state.Key) (uint64, bool) {
	switch k.Kind {
	case state.KindNode:
		sh, ok := s.nodeShape(ctx, k.Name, m.ownsSource(k.Name))
		if !ok {
			return 0, false
		}
		return sh.fingerprint(), true
	case state.KindPendingPod:
		ns, name, _ := cutNamespacedName(k.Name)
		pod := &corev1.Pod{}
		h := fnv.New64a()
		if err := s.ch.kubeClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, pod); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return 0, false
			}
			writeStrings(h, "absent")
			return h.Sum64(), true
		}
		writeStrings(h, string(pod.UID), pod.Spec.NodeName, string(pod.Status.Phase), strconv.FormatBool(pod.DeletionTimestamp != nil))
		return h.Sum64(), true
	}
	return 0, false
}

// ownsSource reports whether the node with a provider ID is one of the move's sources.
func (m *Move) ownsSource(id string) bool {
	return lo.ContainsBy(m.Sources(), func(c *Candidate) bool { return NodeKey(c.StateNode) == id })
}

func cutNamespacedName(s string) (string, string, bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == '/' {
			return s[:i], s[i+1:], true
		}
	}
	return "", s, false
}

// nodeShape is what checks read of a node, split the way the inequalities compare it: fixed hashes everything but its
// allocatable resources and its pods (labels, taints, conditions, capacity, deletion, Karpenter annotations, mark for
// deletion, nomination, buffer pods); allocatable and requested are its allocatable resources and the requests of the
// pods bound to it; pods are its pods, each with its own hash.
type nodeShape struct {
	absent      bool
	fixed       uint64
	allocatable corev1.ResourceList
	requested   corev1.ResourceList
	pods        map[types.UID]podShape
}

// podShape is a pod's hash (identity, labels, annotations, phase, readiness, owners, requests) and the facts about it the
// inequalities need.
type podShape struct {
	hash          uint64
	reschedulable bool
	// placement marks a pod whose own constraints make where other pods may go depend on it, or that uses node
	// resources capacity doesn't count: topology spread, pod (anti-)affinity, host ports, volumes.
	placement bool
}

func (sh *nodeShape) fingerprint() uint64 {
	h := fnv.New64a()
	if sh.absent {
		writeStrings(h, "absent")
		return h.Sum64()
	}
	writeStrings(h, strconv.FormatUint(sh.fixed, 16))
	writeResources(h, sh.allocatable)
	ids := lo.Keys(sh.pods)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		writeStrings(h, string(id), strconv.FormatUint(sh.pods[id].hash, 16))
	}
	return h.Sum64()
}

func (s *Snapshot) nodeShape(ctx context.Context, id string, own bool) (*nodeShape, bool) {
	sn, ok := s.node(id)
	if !ok {
		return &nodeShape{absent: true}, true
	}
	h := fnv.New64a()
	writeStrings(h, sn.ProviderID(), strconv.FormatBool(sn.MarkedForDeletion()), strconv.FormatBool(sn.Nominated(s.clock)),
		strconv.Itoa(s.ch.cluster.BufferPodCount(id)), strconv.FormatBool(sn.Initialized()), strconv.FormatBool(sn.Deleted()))
	writeMap(h, sn.Labels())
	for _, t := range sortedTaints(sn.Taints()) {
		if own && t.MatchTaint(&v1.DisruptedNoScheduleTaint) {
			continue
		}
		writeStrings(h, t.Key, t.Value, string(t.Effect))
	}
	writeResources(h, sn.Capacity())
	if n := sn.Node; n != nil {
		writeStrings(h, "node", n.Name, strconv.FormatBool(n.Spec.Unschedulable), strconv.FormatBool(n.DeletionTimestamp != nil))
		writeMap(h, karpenterAnnotations(n.Annotations))
		for _, c := range n.Status.Conditions {
			writeStrings(h, string(c.Type), string(c.Status))
		}
	}
	if nc := sn.NodeClaim; nc != nil {
		writeStrings(h, "nodeclaim", nc.Name, strconv.FormatBool(nc.DeletionTimestamp != nil))
		writeMap(h, karpenterAnnotations(nc.Annotations))
		conds := append([]status.Condition(nil), nc.GetConditions()...)
		sort.Slice(conds, func(i, j int) bool { return conds[i].Type < conds[j].Type })
		for _, c := range conds {
			if own && c.Type == v1.ConditionTypeDisruptionReason {
				continue
			}
			writeStrings(h, c.Type, string(c.Status), c.Reason)
		}
	}
	sh := &nodeShape{fixed: h.Sum64(), allocatable: sn.Allocatable(), requested: sn.PodRequests(), pods: map[types.UID]podShape{}}
	if sn.Node != nil {
		pods, err := s.NodePods(ctx, sn)
		if err != nil {
			return nil, false
		}
		for _, p := range pods {
			ph := fnv.New64a()
			writeStrings(ph, "pod", string(p.UID), p.Namespace, p.Name, p.Spec.NodeName, string(p.Status.Phase),
				strconv.FormatBool(p.DeletionTimestamp != nil), strconv.FormatBool(isReady(p)))
			writeMap(ph, p.Labels)
			writeMap(ph, p.Annotations)
			for _, o := range p.OwnerReferences {
				writeStrings(ph, o.Kind, o.Name, strconv.FormatBool(lo.FromPtr(o.Controller)))
			}
			writeResources(ph, resources.RequestsForPods(p))
			sh.pods[p.UID] = podShape{hash: ph.Sum64(), reschedulable: podutils.IsReschedulable(p), placement: constrainsPlacement(p)}
		}
	}
	return sh, true
}

// constrainsPlacement reports whether where other pods may go depends on a pod (topology spread, pod (anti-)affinity),
// or it uses node resources capacity doesn't count (host ports, volumes).
func constrainsPlacement(p *corev1.Pod) bool {
	if hasTopology(p) || len(p.Spec.Volumes) > 0 && lo.SomeBy(p.Spec.Volumes, func(v corev1.Volume) bool { return v.PersistentVolumeClaim != nil }) {
		return true
	}
	return lo.SomeBy(p.Spec.Containers, func(c corev1.Container) bool {
		return lo.SomeBy(c.Ports, func(port corev1.ContainerPort) bool { return port.HostPort != 0 })
	})
}

func isReady(p *corev1.Pod) bool {
	return lo.ContainsBy(p.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func karpenterAnnotations(a map[string]string) map[string]string {
	return lo.PickBy(a, func(k, _ string) bool { return strings.HasPrefix(k, apis.Group+"/") })
}

func sortedTaints(ts []corev1.Taint) []corev1.Taint {
	out := append([]corev1.Taint(nil), ts...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key != out[j].Key {
			return out[i].Key < out[j].Key
		}
		return out[i].Effect < out[j].Effect
	})
	return out
}

func writeStrings(h hash.Hash64, ss ...string) {
	for _, s := range ss {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
}

func writeMap(h hash.Hash64, m map[string]string) {
	keys := lo.Keys(m)
	sort.Strings(keys)
	for _, k := range keys {
		writeStrings(h, k, m[k])
	}
}

func writeResources(h hash.Hash64, rl corev1.ResourceList) {
	keys := lo.Keys(rl)
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, k := range keys {
		q := rl[k]
		writeStrings(h, string(k), q.String())
	}
}

// shadowCheck runs a check whose pass was reused again against a fresh, private snapshot with the same clock, and
// records a mismatch if it fails. A check whose keys changed while it ran is not compared, nor is a destinations
// check that fails only because the pods now fit with no new node: that is re-judged only when the simulation re-runs.
func (s *Snapshot) shadowCheck(ctx context.Context, m *Move, c Check, step Step, r *checkResult) {
	fresh := s.ch.frozenSnapshot(discardEvents{})
	fresh.clock, fresh.executing, fresh.dry = s.clock, s.executing, true
	err := c.Run(ctx, fresh, m, step)
	if !s.validate(ctx, m, c.Name, r, true) {
		return
	}
	shadowCompared.Add(1)
	f, failedCheck := lo.ErrorsAs[*checkFailure](err)
	if !failedCheck {
		return
	}
	var opt *optimalityError
	if errors.As(f.err, &opt) {
		return
	}
	shadowMismatch("check %s of move %s before step %s: reused a pass, a fresh run fails: %v", c.Name, m.ID, step, f.err)
}

// optimalityError marks a destinations failure that says a better move exists, not that this one is unsafe.
type optimalityError struct{ err error }

func (e *optimalityError) Error() string { return e.err.Error() }
func (e *optimalityError) Unwrap() error { return e.err }
