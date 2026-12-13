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
	"strings"
	"sync"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/metrics"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// This file is which nodes a method may disrupt: a node is a candidate of a class (Reader.candidate) unless another
// move has it or it is held back (Busy), its own state or its pods block it for the class (blocked.go), or its
// NodePool or instance types aren't known. A pass lists each class's candidates once (Pass.candidates), and a method
// generates for those it takes (ShouldDisrupt), less the sources of the moves before (methodCandidates). Why a node
// isn't a candidate is published (Plan.Blocked). The sources check lists a move's sources again the same way
// (Reader.Sources, checks.go).

// Candidate is a node a method may disrupt, read at one moment: its NodePool, price, disruption cost and the pods that
// would move. Its record and pods are shared with cluster state and the informer cache: read them only.
type Candidate struct {
	*state.StateNode
	NodePool *v1.NodePool
	// Price is the node's hourly price, or 0 if it isn't known.
	Price float64
	// DisruptionCost is the cost of disrupting the node's pods, weighted by the node's remaining lifetime.
	DisruptionCost float64
	// RescheduleDisruptionCost is 1 plus the positive eviction costs of the pods that would move; the Balanced score
	// and ranking read it.
	RescheduleDisruptionCost float64

	class        Class
	instanceType *cloudprovider.InstanceType
	zone         string
	capacityType string
	// reschedulablePods are shared with the informer cache: read them only.
	reschedulablePods []*corev1.Pod
	// podBlockers marks a repair candidate whose pods block eviction; repair then needs a drain bound.
	podBlockers bool
}

// Key names the node in actions and footprints (NodeKey).
func (c *Candidate) Key() string { return NodeKey(c.StateNode) }

// InstanceType is the node's instance type, or nil if it isn't known.
func (c *Candidate) InstanceType() *cloudprovider.InstanceType { return c.instanceType }

// Zone is the node's topology zone label.
func (c *Candidate) Zone() string { return c.zone }

// CapacityType is the node's capacity type label.
func (c *Candidate) CapacityType() string { return c.capacityType }

// PodRequests sums the requests of the pods that would move.
func (c *Candidate) PodRequests() corev1.ResourceList {
	return resources.RequestsForPods(c.reschedulablePods...)
}

// IsEmpty reports that no pod would move.
func (c *Candidate) IsEmpty() bool { return len(c.reschedulablePods) == 0 }

// OwnedByStaticNodePool reports that the node's NodePool is static (has replicas).
func (c *Candidate) OwnedByStaticNodePool() bool { return c.NodePool.Spec.Replicas != nil }

// Busy names the nodes that are not candidates of any method: the sources of moves in flight, and nodes held back
// (a drain given up within the drain timeout, or a move a check stopped in this pass or the last).
type Busy interface {
	Busy(key string) bool
}

// listing is what deciding candidacy reads besides the nodes, read once so that a listing describes one moment: the
// NodePools, their instance types, the PDBs, and the time.
type listing struct {
	pools         map[string]*v1.NodePool
	instanceTypes map[string]map[string]*cloudprovider.InstanceType
	pdbs          pdb.Limits
	clock         clock.Clock
}

func (r *Reader) listing(ctx context.Context) (*listing, error) {
	pools, err := r.NodePools(ctx)
	if err != nil {
		return nil, err
	}
	its := map[string]map[string]*cloudprovider.InstanceType{}
	for name, np := range pools {
		list, err := r.CloudProvider.GetInstanceTypes(ctx, np)
		if err != nil {
			// A NodePool whose instance types can't be listed has no candidates; the others still do.
			log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).Error(err, "failed listing instance types")
			continue
		}
		if len(list) > 0 {
			its[name] = lo.KeyBy(list, func(it *cloudprovider.InstanceType) string { return it.Name })
		}
	}
	pdbs, err := r.PDBs(ctx)
	if err != nil {
		return nil, err
	}
	// Every node of a listing gets the same time, so the same disruption cost.
	return &listing{pools: pools, instanceTypes: its, pdbs: pdbs, clock: fixedNow{Clock: r.Clock, now: r.Clock.Now()}}, nil
}

type fixedNow struct {
	clock.Clock
	now time.Time
}

func (c fixedNow) Now() time.Time                  { return c.now }
func (c fixedNow) Since(t time.Time) time.Duration { return c.now.Sub(t) }

// candidate returns the node's candidate of class, or why it isn't one.
func (r *Reader) candidate(ctx context.Context, sn *state.StateNode, class Class, in *listing) (*Candidate, string) {
	if r.busy != nil && r.busy.Busy(NodeKey(sn)) {
		return nil, "another move has the node, or it is held back"
	}
	blocked := func(why string) string {
		// Only Karpenter-managed nodes get an event.
		if sn.NodeClaim != nil {
			r.recorder.Publish(disruptionevents.Blocked(sn.Node, sn.NodeClaim, why)...)
		}
		return why
	}
	if class == Repair && sn.NodeClaim != nil && sn.Labels()[v1.NodePoolLabelKey] == "" {
		return nil, blocked("repair requires a NodePool to construct and budget a safe replacement")
	}
	if err := nodeBlocks(class, sn, in.clock); err != nil {
		return nil, blocked(pretty.Sentence(err.Error()))
	}
	poolName := sn.Labels()[v1.NodePoolLabelKey]
	np, its := in.pools[poolName], in.instanceTypes[poolName]
	if np == nil || its == nil {
		return nil, blocked(fmt.Sprintf("NodePool not found (NodePool=%s)", poolName))
	}
	instanceType := its[sn.Labels()[corev1.LabelInstanceTypeStable]]
	pods, podBlockers, err := r.podsOf(ctx, sn, class, in)
	if err != nil {
		return nil, blocked(pretty.Sentence(err.Error()))
	}
	reschedulable := lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return podutils.IsReschedulable(p) })
	price, _ := cloudprovider.PriceNodeClaim(ctx, sn.NodeClaim, instanceType)
	return &Candidate{
		StateNode:                sn,
		NodePool:                 np,
		Price:                    price,
		DisruptionCost:           disruptionutils.ReschedulingCost(ctx, pods) * disruptionutils.LifetimeRemaining(in.clock, np, sn.NodeClaim),
		RescheduleDisruptionCost: disruptionutils.ComputeRescheduleDisruptionCost(ctx, reschedulable),
		class:                    class,
		instanceType:             instanceType,
		zone:                     sn.Labels()[corev1.LabelTopologyZone],
		capacityType:             sn.Labels()[v1.CapacityTypeLabelKey],
		reschedulablePods:        reschedulable,
		podBlockers:              podBlockers,
	}, ""
}

// Candidates lists every node that is a candidate of class, by provider ID. It is the one way planning and checks
// list candidates.
func (r *Reader) Candidates(ctx context.Context, class Class) ([]*Candidate, error) {
	in, err := r.listing(ctx)
	if err != nil {
		return nil, err
	}
	var out []*Candidate
	for _, sn := range r.nodes() {
		if c, _ := r.candidate(ctx, sn, class, in); c != nil {
			out = append(out, c)
		}
	}
	return out, nil
}

// hold is how long a node is held back: until a time, and through a pass.
type hold struct {
	until       time.Time
	throughPass uint64
}

// Busy reports whether a node is no method's candidate: a move in flight has it, or it is held back.
func (s *Steps) Busy(key string) bool { return s.HasAny(key) || s.HeldBack(key) }

// HeldBack reports whether a move gave up draining the node recently, or a check stopped a move of the node in this
// pass or the last.
func (s *Steps) HeldBack(key string) bool {
	s.mu.RLock()
	h, ok := s.held[key]
	pass := s.pass
	s.mu.RUnlock()
	if !ok {
		return false
	}
	if s.Clock.Now().Before(h.until) || pass <= h.throughPass {
		return true
	}
	s.mu.Lock()
	delete(s.held, key)
	s.mu.Unlock()
	return false
}

// holdBack keeps sources out of disruption for d, or longer if they are already held back for longer.
func (s *Steps) holdBack(sources []*Candidate, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range sources {
		h := s.held[c.Key()]
		if until := s.Clock.Now().Add(d); until.After(h.until) {
			h.until = until
		}
		s.held[c.Key()] = h
	}
}

// yieldNextPass keeps the sources of a move a check stopped out of the next pass. Methods list their candidates in a
// fixed order, so without it a source whose move a check stops on every pass would head its NodePool's list for good,
// and the budget would never reach the others.
func (s *Steps) yieldNextPass(sources []*Candidate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range sources {
		h := s.held[c.Key()]
		h.throughPass = s.pass + 1
		s.held[c.Key()] = h
	}
}

type classListing struct {
	once       sync.Once
	candidates []*Candidate
	err        error
}

// candidates are the candidates of a class, listed once in the pass by the first method that needs them. A listing
// decides only which moves are generated; their checks read the cluster afresh.
func (ps *Pass) candidates(ctx context.Context, class Class) ([]*Candidate, error) {
	ps.mu.Lock()
	l := ps.listings[class]
	if l == nil {
		l = &classListing{}
		ps.listings[class] = l
	}
	ps.mu.Unlock()
	l.once.Do(func() { l.candidates, l.err = ps.planning.Candidates(ctx, class) })
	return l.candidates, l.err
}

// methodCandidates are the candidates the plan's method generates for: the candidates of its class, less the sources of
// the moves before and the nodes the method doesn't take (ShouldDisrupt, whose why the plan publishes).
func (ps *Pass) methodCandidates(ctx context.Context, p *Plan, before []*Move) ([]*Candidate, error) {
	planned := sets.New[string]()
	for _, b := range before {
		planned.Insert(lo.Map(b.Sources(), func(c *Candidate, _ int) string { return c.Key() })...)
	}
	all, err := ps.candidates(ctx, p.facts.Class)
	if err != nil {
		return nil, err
	}
	candidates := lo.Filter(all, func(c *Candidate, _ int) bool {
		if planned.Has(c.Key()) {
			return false
		}
		ok, why := p.method.ShouldDisrupt(ctx, c)
		if !ok {
			p.Blocked(c, why)
		}
		return ok
	})
	disruptionmetrics.EligibleNodes.Set(float64(len(candidates)), map[string]string{metrics.ReasonLabel: strings.ToLower(string(p.facts.Reason))})
	return candidates, nil
}

// Blocked publishes why a candidate the method considered can't be disrupted: Unconsolidatable for a graceful method,
// DisruptionBlocked otherwise. An empty why publishes nothing. The pass publishes the why of ShouldDisrupt the same way.
func (p *Plan) Blocked(c *Candidate, why string) {
	if c.NodeClaim == nil || why == "" {
		return
	}
	if p.facts.Class == Graceful {
		p.pass.recorder.Publish(disruptionevents.Unconsolidatable(c.Node, c.NodeClaim, why)...)
		return
	}
	p.pass.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim, why)...)
}
