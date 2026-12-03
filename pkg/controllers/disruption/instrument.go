//go:build test_instrument || test_performance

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
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// This file is built only for tests (-tags test_instrument) and the benchmark (-tags test_performance). Without
// those tags, instrument_off.go turns every call below into nothing.

// Counters: how often each check ran, and what generation did. They are process-wide.
//
//   - check-runs/<check>: a check ran.
//   - claim-reruns, generation-*: see the README's "Counters".
var counters sync.Map // string -> *atomic.Int64

func count(name string) {
	c, ok := counters.Load(name)
	if !ok {
		c, _ = counters.LoadOrStore(name, &atomic.Int64{})
	}
	c.(*atomic.Int64).Add(1)
}

func countf(format string, args ...any) { count(fmt.Sprintf(format, args...)) }

// timed starts timing name. The function it returns adds the elapsed microseconds to the counter us/<name> and counts
// n/<name>.
func timed(name string) func() {
	start := time.Now()
	return func() {
		c, _ := counters.LoadOrStore("us/"+name, &atomic.Int64{})
		c.(*atomic.Int64).Add(time.Since(start).Microseconds())
		count("n/" + name)
	}
}

// Counters returns the counters' values.
func Counters() map[string]int64 {
	out := map[string]int64{}
	counters.Range(func(k, v any) bool {
		out[k.(string)] = v.(*atomic.Int64).Load()
		return true
	})
	return out
}

// CounterNames returns the counters' names, sorted.
func CounterNames() []string {
	var out []string
	counters.Range(func(k, _ any) bool {
		out = append(out, k.(string))
		return true
	})
	sort.Strings(out)
	return out
}

// ResetCounters sets every counter to 0.
func ResetCounters() {
	counters.Range(func(k, _ any) bool {
		counters.Delete(k)
		return true
	})
}

// Shadow mode: every check that fails is run again with a fresh reader that writes nothing, and every budget read
// recounts every NodePool's nodes; a fresh pass, or a recount that differs from the kept counts, is a mismatch. A
// suite turns it on (EnableShadowMode) and fails a spec that recorded a mismatch (ShadowMismatches).
var (
	shadowOn         atomic.Bool
	shadowMu         sync.Mutex
	shadowMismatches []string
	shadowCompared   atomic.Int64
)

// EnableShadowMode turns shadow mode on or off.
func EnableShadowMode(on bool) { shadowOn.Store(on) }

func shadowMismatch(format string, args ...any) {
	shadowMu.Lock()
	defer shadowMu.Unlock()
	shadowMismatches = append(shadowMismatches, fmt.Sprintf(format, args...))
}

// ShadowMismatches returns the mismatches recorded since the last call, and how many comparisons were made, and
// clears both.
func ShadowMismatches() ([]string, int64) {
	shadowMu.Lock()
	defer shadowMu.Unlock()
	out := shadowMismatches
	shadowMismatches = nil
	return out, shadowCompared.Swap(0)
}

// shadowCheckFailed runs a check that failed again with a fresh reader, writing nothing, and records a mismatch if it
// passes there: nothing a move carries from earlier may make a check fail that a fresh check passes. A destinations
// failure that comes from the claim (another move holds the nodes) is not compared, since a check run without
// claiming can't see it.
func shadowCheckFailed(ctx context.Context, s *Reader, m *Move, c Check, step Step, err error) {
	var refused *claimRefusedError
	if !shadowOn.Load() || s == nil || s.dry || errors.As(err, &refused) {
		return
	}
	// The fresh reader keeps the executor: the NodeClaims other moves launched (Executor.launchedUsage) are the cluster
	// as it is, not something the move carries. A dry reader claims nothing through it.
	fresh := s.ch.Reader()
	fresh.dry, fresh.exec = true, s.exec
	shadowCompared.Add(1)
	if c.Run(ctx, fresh, m, step) == nil {
		shadowMismatch("check %s of move %s before step %s failed (%v), a fresh check passes", c.Name, m.ID, step, err)
	}
}

// shadowBudgetRead recounts every NodePool's nodes at a budget read and records a mismatch with the kept counts.
func shadowBudgetRead(s *Reader) {
	if !shadowOn.Load() {
		return
	}
	shadowCompared.Add(1)
	if err := s.ch.cluster.VerifyBudgetCounts(); err != nil {
		shadowMismatch("budget counts: %v", err)
	}
}

// shadowPoolUsage recounts, at a replay's read of a NodePool's usage (Reader.onDestinations), the capacity of the
// NodePool's nodes not marked for deletion, and records a mismatch with the total cluster state keeps (usage, read just
// before).
func shadowPoolUsage(s *Reader, pool string, usage corev1.ResourceList) {
	if !shadowOn.Load() {
		return
	}
	shadowCompared.Add(1)
	var recount corev1.ResourceList
	for _, n := range s.ch.cluster.ListNodes() {
		if !n.MarkedForDeletion() && n.Labels()[v1.NodePoolLabelKey] == pool {
			recount = resources.MergeInto(recount, n.Capacity())
		}
	}
	for _, name := range sets.List(sets.KeySet(usage).Union(sets.KeySet(recount))) {
		if kept, fresh := usage[name], recount[name]; kept.Cmp(fresh) != 0 {
			shadowMismatch("NodePool %q usage of %s: cluster state keeps %s, recounted %s", pool, name, kept.String(), fresh.String())
		}
	}
}

// shadowSimulationPoolUsage is shadowPoolUsage for every NodePool with limits, at every simulation: what each
// simulation's NodePool limits are computed from.
func shadowSimulationPoolUsage(ctx context.Context, s *Reader) {
	if !shadowOn.Load() {
		return
	}
	pools, err := s.managedNodePools(ctx)
	if err != nil {
		return
	}
	for name, np := range pools {
		if len(np.Spec.Limits) > 0 {
			shadowPoolUsage(s, name, s.ch.cluster.NodePoolResourcesFor(name))
		}
	}
}

// shadowReplayKept checks a destinations check that kept its record (Checks.replay) against every
// node: it replays the record there with the pods the replay left out placed as any simulation places them, and
// records a mismatch if a replayed pod doesn't fit where it was recorded. A fresh simulation whose judgement differs is
// counted (shadow/divergence) but isn't a mismatch: a different, valid placement may exist.
func shadowReplayKept(ctx context.Context, s *Reader, m *Move, pdbs *pdb.Limits, sources []*Candidate, moving sets.Set[types.UID], planned []*pscheduling.NodeClaim) {
	if !shadowOn.Load() || s.dry {
		return
	}
	record := m.placementRecord()
	fresh := s.ch.Reader()
	fresh.dry = true
	shadowCompared.Add(1)
	results, err := fresh.Simulate(ctx, pdbs, []pscheduling.Options{pscheduling.IsConsolidationSimulation},
		SimulationOptions{Replay: &replayInput{record: record, destinationsOnly: false}}, sources...)
	if err != nil {
		shadowMismatch("move %s: the kept record's replay against every node failed: %v", m.ID, err)
		return
	}
	if why := replayFailure(results, record); why != "" {
		shadowMismatch("move %s: the destinations check kept its record, but against every node %s", m.ID, why)
	}
	results, err = fresh.Simulate(ctx, pdbs, []pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{}, sources...)
	if err != nil {
		count("shadow/divergence")
		return
	}
	if _, err := judgeDestinations(results, moving, planned); err != nil {
		count("shadow/divergence")
	}
}
