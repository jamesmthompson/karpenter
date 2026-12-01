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
	"sort"
	"strings"

	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// Reader is how checks and planning read the cluster. It keeps nothing: each method reads cluster state, the API
// server, the cloud provider and the clock as they are when it is called. A listing (Candidates, Totals, InFlight)
// reads the nodes, NodePools, PDBs and clock once for all the nodes it lists, so that its entries describe one moment.
//
// A reader for checks (Checks.Reader) publishes no events; a reader for planning (Checks.planningReader) publishes the
// Blocked and Unconsolidatable events NewCandidate publishes, as today's planning does.
type Reader struct {
	ch       Checks
	recorder events.Recorder
	// executing returns the existing nodes the moves executing now, other than the given one, use. An execution
	// round's reader has the executor's (Round.Reader).
	executing func(self uuid.UUID) sets.Set[string]
	// dry marks a reader that shadow mode reruns a check with: the check claims nothing and records nothing in the
	// move.
	dry bool
	// claimer claims destinations for an execution round's reader (Executor.claim), and claims is the number of
	// claims made so far, which a destinations check reads before its simulation.
	claimer func(m *Move, used sets.Set[string], at uint64) error
	claims  func() uint64
}

type nodePools struct {
	byName        map[string]*v1.NodePool
	instanceTypes map[string]map[string]*cloudprovider.InstanceType
}

// Reader returns a reader for checks. It publishes no events: rechecking a move is not planning it.
func (ch Checks) Reader() *Reader {
	return &Reader{ch: ch, recorder: discardEvents{}, executing: func(uuid.UUID) sets.Set[string] { return sets.New[string]() }}
}

// planningReader returns a reader for planning, which publishes events (Blocked, Unconsolidatable) as today.
func (ch Checks) planningReader() *Reader {
	r := ch.Reader()
	r.recorder = ch.recorder
	return r
}

// discardEvents is the recorder of readers for checks.
type discardEvents struct{}

func (discardEvents) Publish(...events.Event) {}

// node returns a copy of the node with a provider ID, or false if there is none.
func (s *Reader) node(key string) (*state.StateNode, bool) {
	n := s.ch.cluster.DeepCopyNode(key)
	return n, n != nil
}

// nodes returns a copy of every node, by provider ID. The caller owns the copies: a simulation may write into them.
func (s *Reader) nodes() state.StateNodes {
	nodes := s.ch.cluster.DeepCopyNodes()
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ProviderID() < nodes[j].ProviderID() })
	return nodes
}

// poolUsage returns a NodePool's resources and the nodes counting against its node limit, read from cluster state.
func (s *Reader) poolUsage(pool string) (corev1.ResourceList, int64) {
	return s.ch.cluster.NodePoolResourcesFor(pool), s.ch.cluster.NodePoolState.UsedNodeCount(pool)
}

// nodePools returns the managed NodePools and their instance types.
func (s *Reader) nodePools(ctx context.Context) (*nodePools, error) {
	byName, its, err := BuildNodePoolMap(ctx, s.ch.kubeClient, s.ch.cloudProvider)
	return &nodePools{byName: byName, instanceTypes: its}, err
}

// managedNodePools returns the managed NodePools by name, without their instance types.
func (s *Reader) managedNodePools(ctx context.Context) (map[string]*v1.NodePool, error) {
	list, err := nodepoolutils.ListManaged(ctx, s.ch.kubeClient, s.ch.cloudProvider)
	if err != nil {
		return nil, fmt.Errorf("listing node pools, %w", err)
	}
	return lo.KeyBy(list, func(np *v1.NodePool) string { return np.Name }), nil
}

// NodePool returns the managed NodePool named name, or nil if there is none.
func (s *Reader) NodePool(ctx context.Context, name string) (*v1.NodePool, error) {
	pools, err := s.managedNodePools(ctx)
	if err != nil {
		return nil, err
	}
	return pools[name], nil
}

// PDBs returns the PodDisruptionBudgets' limits.
func (s *Reader) PDBs(ctx context.Context) (*pdb.Limits, error) {
	limits, err := pdb.NewLimits(ctx, s.ch.kubeClient)
	if err != nil {
		return nil, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
	}
	return &limits, nil
}

// candidateInputs are what deciding whether nodes are candidates reads besides the nodes: the NodePools, their
// instance types, the PDBs, and the clock, read once for a listing.
type candidateInputs struct {
	pools *nodePools
	pdbs  *pdb.Limits
	clock clock.Clock
}

func (s *Reader) candidateInputs(ctx context.Context) (candidateInputs, error) {
	pools, err := s.nodePools(ctx)
	if err != nil {
		return candidateInputs{}, err
	}
	pdbs, err := s.PDBs(ctx)
	if err != nil {
		return candidateInputs{}, err
	}
	// Every node of a listing gets the same time, so every candidate gets the same disruption cost.
	return candidateInputs{pools: pools, pdbs: pdbs, clock: fixedNowClock{Clock: s.ch.clock, now: s.ch.clock.Now()}}, nil
}

// candidate returns the node's candidate of class, or the error saying why it isn't one (NewCandidate).
func (s *Reader) candidate(ctx context.Context, sn *state.StateNode, class string, in candidateInputs) (*Candidate, error) {
	return NewCandidate(ctx, s.ch.kubeClient, s.recorder, in.clock, sn, *in.pdbs, in.pools.byName, in.pools.instanceTypes, s.ch.queue, class)
}

// Candidates returns every node that is a candidate of class and that filter accepts (all of them if filter is nil).
// This is the one way planning and checks list candidates.
func (s *Reader) Candidates(ctx context.Context, class string, filter CandidateFilter) ([]*Candidate, error) {
	in, err := s.candidateInputs(ctx)
	if err != nil {
		return nil, err
	}
	return s.candidatesOf(ctx, s.nodes(), class, filter, in), nil
}

// candidatesOf returns the candidates of class among nodes that filter accepts; a node that isn't one is skipped.
func (s *Reader) candidatesOf(ctx context.Context, nodes state.StateNodes, class string, filter CandidateFilter, in candidateInputs) []*Candidate {
	var out []*Candidate
	for _, sn := range nodes {
		c, err := s.candidate(ctx, sn, class, in)
		if err == nil && (filter == nil || filter(ctx, c)) {
			out = append(out, c)
		}
	}
	return out
}

// Sources returns the current version of each of a move's sources, in order, or a failure saying why the first that
// is no longer one isn't. An existing node must still be a candidate of class; an in-flight NodeClaim must still be in
// flight (InFlight). Like a listing, it reads the NodePools, PDBs and clock once for all the sources.
func (s *Reader) Sources(ctx context.Context, srcs []*Candidate, class string) ([]*Candidate, error) {
	in, err := s.candidateInputs(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*Candidate, 0, len(srcs))
	for _, src := range srcs {
		cand, err := s.source(ctx, src, class, in)
		if err != nil {
			return nil, err
		}
		out = append(out, cand)
	}
	return out, nil
}

func (s *Reader) source(ctx context.Context, src *Candidate, class string, in candidateInputs) (*Candidate, error) {
	sn, ok := s.node(NodeKey(src.StateNode))
	if !ok {
		if src.InFlight() {
			return nil, fail("NodeClaim %s is no longer in flight with no pods bound to it", src.NodeClaim.Name)
		}
		return nil, fail("node %s no longer exists", NodeKey(src.StateNode))
	}
	if src.InFlight() {
		cand, err := s.inFlight(ctx, sn, in.pools)
		if err != nil {
			return nil, err
		}
		if cand == nil || cand.NodeClaim.Name != src.NodeClaim.Name {
			return nil, fail("NodeClaim %s is no longer in flight with no pods bound to it", src.NodeClaim.Name)
		}
		return cand, nil
	}
	cand, err := s.candidate(ctx, sn, class, in)
	if err != nil {
		return nil, failed(err)
	}
	return cand, nil
}

// Budgets returns the disruption budgets left for reason in each NodePool: the most its budgets allow now, less the
// nodes already being disrupted. This is the one way planning and checks read budgets.
//
// The node counts are the ones cluster state keeps for each NodePool (state.Cluster.BudgetCount), not a recount:
// recounting under cluster state's read lock at every read made a 5,000-node pass 70-97% slower. They are right only
// if every change to cluster state recounts the nodes it touched; the spec "matches a recount after every kind of
// cluster state change" in state/budgets_test.go checks that, and shadow mode recounts at every read.
func (s *Reader) Budgets(ctx context.Context, reason v1.DisruptionReason) (map[string]int, error) {
	budgets, err := s.budgets(ctx, reason)
	if err != nil {
		return nil, err
	}
	return lo.MapValues(budgets, func(b poolBudget, _ string) int { return b.left() }), nil
}

// PlanningBudgets is Budgets for planning: it also publishes each NodePool's budget as metrics, and a
// NodePoolBlockedForDisruptionReason event for a NodePool with nodes whose budget allows no disruption, as today's
// planning does.
func (s *Reader) PlanningBudgets(ctx context.Context, reason v1.DisruptionReason) (map[string]int, error) {
	budgets, err := s.budgets(ctx, reason)
	if err != nil {
		return nil, err
	}
	for name, b := range budgets {
		labels := map[string]string{metrics.NodePoolLabel: name, metrics.ReasonLabel: strings.ToLower(string(reason))}
		NodePoolAllowedDisruptions.Set(float64(b.allowed), labels)
		NodePoolNodesConsumingBudgets.Set(float64(b.busy), labels)
		if b.nodes != 0 && b.allowed == 0 {
			s.recorder.Publish(disruptionevents.NodePoolBlockedForDisruptionReason(b.nodePool, reason))
		}
	}
	return lo.MapValues(budgets, func(b poolBudget, _ string) int { return b.left() }), nil
}

// poolBudget is one NodePool's disruption budget for a reason: how many disruptions it allows, of how many nodes, and
// how many of its nodes are being disrupted.
type poolBudget struct {
	nodePool             *v1.NodePool
	allowed, nodes, busy int
}

func (b poolBudget) left() int { return max(b.allowed-b.busy, 0) }

func (s *Reader) budgets(ctx context.Context, reason v1.DisruptionReason) (map[string]poolBudget, error) {
	pools, err := s.managedNodePools(ctx)
	if err != nil {
		return nil, err
	}
	return s.budgetsOf(pools, reason), nil
}

// budgetsOf is budgets for NodePools already listed. It reads only cluster state's counts and the clock, so the
// executor can read it under its lock (Executor.admit).
func (s *Reader) budgetsOf(pools map[string]*v1.NodePool, reason v1.DisruptionReason) map[string]poolBudget {
	shadowBudgetRead(s)
	out := make(map[string]poolBudget, len(pools))
	for name, np := range pools {
		count := s.ch.cluster.BudgetCount(name)
		out[name] = poolBudget{nodePool: np, allowed: np.MustGetAllowedDisruptions(s.ch.clock, count.Nodes, reason),
			nodes: count.Nodes, busy: count.DisruptingFor(reason)}
	}
	return out
}

// Totals returns the total cost and disruption cost of each NodePool that inPool accepts (every NodePool if inPool is
// nil), the Balanced score's denominators, computed over the NodePool's nodes, with each node's graceful candidate
// where it has one. In-flight NodeClaims run nothing yet, so they are left out (poolTotals). This is the one way
// planning, ordering and the balanced check read NodePool totals.
func (s *Reader) Totals(ctx context.Context, inPool func(string) bool) (map[string]NodePoolTotals, error) {
	in, err := s.candidateInputs(ctx)
	if err != nil {
		return nil, err
	}
	nodes := s.nodes()
	if inPool != nil {
		nodes = lo.Filter(nodes, func(n *state.StateNode, _ int) bool { return inPool(n.Labels()[v1.NodePoolLabelKey]) })
	}
	inFlight, err := s.inFlightOf(ctx, nodes, in.pools)
	if err != nil {
		return nil, err
	}
	totals := poolTotals(ctx, s.candidatesOf(ctx, nodes, GracefulDisruptionClass, nil, in), nodes, inFlight, s.ch.clusterCost)
	if inPool != nil {
		totals = lo.PickBy(totals, func(p string, _ NodePoolTotals) bool { return inPool(p) })
	}
	return totals, nil
}

// NodePods returns the pods bound to a node.
func (s *Reader) NodePods(ctx context.Context, sn *state.StateNode) ([]*corev1.Pod, error) {
	pods, err := sn.Pods(ctx, s.ch.kubeClient)
	if err != nil {
		return nil, fmt.Errorf("listing pods on %s, %w", sn.Name(), err)
	}
	return pods, nil
}

// inFlight returns the node's in-flight candidate, or nil if it isn't one (InFlight).
func (s *Reader) inFlight(ctx context.Context, sn *state.StateNode, pools *nodePools) (*Candidate, error) {
	if !sn.Managed() || sn.Initialized() || sn.Deleted() || sn.MarkedForDeletion() || s.ch.queue.IsLaunching(sn.NodeClaim.Name) {
		return nil, nil
	}
	np := pools.byName[sn.Labels()[v1.NodePoolLabelKey]]
	if np == nil || np.Spec.Replicas != nil || np.Spec.Disruption.ConsolidateAfter.Duration == nil {
		return nil, nil
	}
	pods, err := s.NodePods(ctx, sn)
	if err != nil {
		return nil, err
	}
	if lo.SomeBy(pods, podutils.IsReschedulable) {
		return nil, nil
	}
	return NewInFlightCandidate(ctx, sn, np, pools.instanceTypes[np.Name]), nil
}

// InFlight returns the in-flight NodeClaims a joint move may cancel: NodeClaims in a dynamic NodePool with
// consolidation enabled that haven't initialized, aren't deleting, aren't the replacement of a move in the queue, and
// have no reschedulable pod bound to them. Cancelling one evicts nothing.
func (s *Reader) InFlight(ctx context.Context) ([]*Candidate, error) {
	pools, err := s.nodePools(ctx)
	if err != nil {
		return nil, err
	}
	return s.inFlightOf(ctx, s.nodes(), pools)
}

func (s *Reader) inFlightOf(ctx context.Context, nodes state.StateNodes, pools *nodePools) ([]*Candidate, error) {
	var out []*Candidate
	for _, sn := range nodes {
		c, err := s.inFlight(ctx, sn, pools)
		if err != nil {
			return nil, err
		}
		if c != nil {
			out = append(out, c)
		}
	}
	return out, nil
}

// PendingPods returns the pods waiting for a node, as the provisioner lists them for its simulations.
func (s *Reader) PendingPods(ctx context.Context) ([]*corev1.Pod, error) {
	pods, err := s.ch.provisioner.GetPendingPods(ctx)
	if err != nil {
		return nil, fmt.Errorf("determining pending pods, %w", err)
	}
	return lo.Ternary(pods == nil, []*corev1.Pod{}, pods), nil
}

// NodeClaim returns a NodeClaim as the API server has it, or nil if it no longer exists.
func (s *Reader) NodeClaim(ctx context.Context, name string) (*v1.NodeClaim, error) {
	nc := &v1.NodeClaim{}
	if err := s.ch.kubeClient.Get(ctx, types.NamespacedName{Name: name}, nc); err != nil {
		if client.IgnoreNotFound(err) != nil {
			return nil, err
		}
		return nil, nil
	}
	return nc, nil
}

// Round is one execution round: one call to Executor.Execute. Its readers claim through the executor.
type Round struct {
	checks Checks
	// executing returns the existing nodes the moves executing now, other than the given one, use.
	executing func(self uuid.UUID) sets.Set[string]
	// claim claims destinations into a move's footprint (Executor.claim), and claimCount is the number of claims made.
	claim      func(m *Move, used sets.Set[string], at uint64) error
	claimCount func() uint64
	// withExecutorLock runs f under the executor's lock, which other moves' goroutines hold while they read an
	// executing move's footprint (Executor.claim, executingNodes, budgetHeld, overlapsInflight).
	withExecutorLock func(f func())
}

func newRound(checks Checks, executing func(self uuid.UUID) sets.Set[string]) *Round {
	return &Round{checks: checks, executing: executing}
}

// Reader returns a reader for the round's checks, which claim through the executor. A nil round has none.
func (r *Round) Reader(ctx context.Context) *Reader {
	if r == nil {
		return nil
	}
	s := r.checks.Reader()
	if r.executing != nil {
		s.executing = r.executing
	}
	s.claimer = r.claim
	s.claims = r.claimCount
	return s
}

// claimCount returns the number of claims the round's executor has made, or 0 outside a round.
func (s *Reader) claimCount() uint64 {
	if s.claims == nil {
		return 0
	}
	return s.claims()
}

// claim claims the existing nodes a destinations check placed a move's pods on into its footprint. An execution
// round's readers claim through the executor (Executor.claim); outside a round nothing else executes. A dry reader
// claims nothing.
func (s *Reader) claim(m *Move, used sets.Set[string], at uint64) error {
	if s.dry {
		return nil
	}
	if s.claimer != nil {
		return s.claimer(m, used, at)
	}
	if taken := used.Intersection(s.executing(m.ID)); taken.Len() > 0 {
		return failed(&claimRefusedError{fmt.Errorf("the move's pods were placed on nodes another executing move is using: %v", sets.List(taken))})
	}
	m.Claim(used)
	return nil
}

// markPlaced records in the move which of its sources' pods a destinations check placed (Move.wasPlaced, for the pods
// check). A dry reader records nothing.
func (s *Reader) markPlaced(m *Move, placed sets.Set[types.UID]) {
	if !s.dry {
		m.markPlaced(placed)
	}
}
