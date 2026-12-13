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
	"fmt"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// This file is the NodePool limits rule for moves: a move that launches as it removes sources launches only within its
// NodePools' limits, the same check Provisioner.Create makes before it creates each NodeClaim (provisioning.LimitsAllow).
// Planning (Plan.Add) and the check before step 1 call launchesWithinLimits. Moves that recheck the same NodePool's
// limits run step 1 one at a time (limitsHeld), and the usage they check counts the NodeClaims the moves executing
// launched until cluster state counts them (launchedClaims). A static NodePool's node count is reserved just before
// its NodeClaims are created (reserveStaticNodes). Provisioning and the planning simulations apply the limits in the
// scheduler, which leaves a move's sources out of their NodePools' usage.

// CheckLimits names the limits rule's check.
const CheckLimits = "limits"

// limitsRule: no NodePool the move launches in is over its limits (launchesWithinLimits), at planning (Plan.Add) and
// before step 1.
var limitsRule = moveRule{
	name:    CheckLimits,
	applies: func(m *Move) bool { return len(m.Sources()) > 0 && len(m.Launches()) > 0 },
	check:   launchesWithinLimits,
	judge: func(ctx context.Context, p *Plan, m *Move, _ bool) bool {
		if err := launchesWithinLimits(ctx, p.pass.reader, m); err != nil {
			log.FromContext(ctx).V(1).Info("not proposing a move, its launches would exceed NodePool limits", "move", m.String(), "reason", err)
			return false
		}
		return true
	},
}

// launchesWithinLimits is provisioning.LimitsAllow for each NodePool the move launches in: it is not over its limits,
// the check Provisioner.Create makes before it creates each NodeClaim, and a static NodePool has room under its node
// limit for every static NodeClaim the move launches. The usage includes what the moves executing launched, so moves
// that launch in parallel don't each see the room before the other's launch.
func launchesWithinLimits(ctx context.Context, r *Reader, m *Move) error {
	for pool, launches := range lo.GroupBy(m.Launches(), func(l *Launch) string { return l.NodePoolName }) {
		np, err := r.NodePool(ctx, pool)
		if err != nil {
			return err
		}
		if np == nil {
			return Fail("NodePool %s was deleted", pool)
		}
		usage, used := r.poolUsage(pool)
		static := int64(lo.CountBy(launches, func(l *Launch) bool { return l.IsStaticNodeClaim }))
		if err := provisioning.LimitsAllow(np, usage, used, static); err != nil {
			return Fail("NodePool %s, %s", pool, err)
		}
	}
	return nil
}

// poolUsage returns a NodePool's resources, with what launched adds, and the nodes counting against its node limit.
func (r *Reader) poolUsage(pool string) (corev1.ResourceList, int64) {
	usage := r.Cluster.NodePoolResourcesFor(pool)
	if r.exec != nil {
		usage = r.exec.Usage(r.Cluster, pool)
	}
	return usage, r.Cluster.NodePoolState.UsedNodeCount(pool)
}

// limitsHeld are the NodePools whose limits a move rechecks, those it launches in as it removes sources: two such
// moves can both run, but not step 1 at the same time (Footprint.overlaps).
func limitsHeld(m *Move) sets.Set[string] {
	if !hasSources(m) {
		return sets.New[string]()
	}
	return sets.New(lo.Map(m.Launches(), func(l *Launch, _ int) string { return l.NodePoolName })...)
}

// sharesLimits reports whether two moves add nodes under the same NodePool's limits and recheck them: they can both
// run, but not at the same time.
func (f Footprint) sharesLimits(o Footprint) bool { return f.Limits.Intersection(o.Limits).Len() > 0 }

// launchedClaims are, in one executor, the NodeClaims the executing moves created, by name, until cluster state counts
// their capacity against their NodePools' limits (Usage). The executor's lock guards them.
type launchedClaims struct {
	e      *Executor
	claims map[string]launchedClaim
}

func newLaunchedClaims(e *Executor) any {
	return &launchedClaims{e: e, claims: map[string]launchedClaim{}}
}

// launchedClaim is a NodeClaim a move created: its NodePool, and the most it can add to the NodePool's usage (one
// node, and the largest capacity among its instance types, as the scheduler subtracts for a new NodeClaim).
type launchedClaim struct {
	pool  string
	usage corev1.ResourceList
}

// created keeps the NodeClaims a move just created until cluster state counts them, so that another move's limits
// check counts them too.
func (l *launchedClaims) created(names []string, ncs []*pscheduling.NodeClaim) {
	l.e.mu.Lock()
	defer l.e.mu.Unlock()
	for i, name := range names {
		if name == "" {
			continue
		}
		usage := resources.MaxResources(lo.Map(ncs[i].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) corev1.ResourceList { return it.Capacity })...)
		usage[resources.Node] = resource.MustParse("1")
		l.claims[name] = launchedClaim{pool: ncs[i].NodePoolName, usage: usage}
	}
}

// Usage is a NodePool's resources in cluster state with what the NodeClaims executing moves created add that cluster
// state doesn't count yet. Cluster state counts a NodeClaim's capacity only once it has launched, so the executor
// counts a NodeClaim it created while cluster state knows it and it hasn't launched, and forgets it once it has
// launched or cluster state no longer knows it. It reads both under one lock of cluster state, so a NodeClaim launching
// or going away during the read is counted once or not at all.
func (e *Executor) Usage(cluster *state.Cluster, pool string) corev1.ResourceList {
	launched := stateOf[*launchedClaims](e)
	e.mu.Lock()
	defer e.mu.Unlock()
	usage, unlaunched := cluster.NodePoolResourcesAndUnlaunched(pool, lo.Keys(launched.claims))
	var out corev1.ResourceList
	for name, l := range launched.claims {
		if !unlaunched.Has(name) {
			delete(launched.claims, name)
			continue
		}
		if l.pool == pool {
			out = resources.MergeInto(out, l.usage)
		}
	}
	return resources.Merge(usage, out)
}

// reserveStaticNodes reserves the node count of the move's static NodePools for its static launches, just before they
// are created. The limits check has already seen the room. CreateNodeClaims releases each reservation once its
// NodeClaim is created or fails. If a NodePool can't grant every node (another controller took the room since the
// check), nothing is reserved for it and the move fails.
func (s *Steps) reserveStaticNodes(ctx context.Context, m *Move) error {
	static := lo.GroupBy(lo.Filter(m.Launches(), func(l *Launch, _ int) bool { return l.IsStaticNodeClaim }), func(l *Launch) string { return l.NodePoolName })
	reserved := map[string]int64{}
	release := func() {
		for pool, n := range reserved {
			if n > 0 {
				s.Cluster.NodePoolState.ReleaseNodeCount(pool, n)
			}
		}
	}
	for pool, launches := range static {
		np := &v1.NodePool{}
		if err := s.KubeClient.Get(ctx, types.NamespacedName{Name: pool}, np); err != nil {
			release()
			return err
		}
		want := int64(len(launches))
		granted := s.Cluster.NodePoolState.ReserveNodeCount(pool, provisioning.NodeLimit(np), want)
		reserved[pool] = granted
		if granted < want {
			release()
			return fmt.Errorf("static NodePool %s has room for %d more nodes, the move launches %d", pool, granted, want)
		}
	}
	return nil
}
