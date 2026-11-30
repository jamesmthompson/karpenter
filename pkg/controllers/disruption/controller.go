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
	"bytes"
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/reconciler"
	"github.com/awslabs/operatorpkg/serrors"
	"github.com/awslabs/operatorpkg/singleton"

	"github.com/samber/lo"
	"go.uber.org/multierr"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

type Controller struct {
	queue         *Queue
	kubeClient    client.Client
	cluster       *state.Cluster
	provisioner   *provisioning.Provisioner
	recorder      events.Recorder
	clock         clock.Clock
	cloudProvider cloudprovider.CloudProvider
	clusterCost   *cost.ClusterCost
	methods       []Method
	executor      *Executor
	mu            sync.Mutex
	lastRun       map[string]time.Time

	// generationBudget is how long the budgeted methods may generate in one pass, measured on generationClock; 0
	// means no budget.
	generationBudget time.Duration
	generationClock  clock.PassiveClock
	// parallelGeneration runs the budgeted methods at once (WithParallelGeneration).
	parallelGeneration bool
	// lastGeneration is what the last pass's generation did with its budget; its stopped and unreached methods
	// generate right after emptiness in the next pass.
	lastGeneration GenerationOutcome
}

// pollingPeriod that we inspect cluster to look for opportunities to disrupt
const pollingPeriod = 10 * time.Second

type ControllerOptions struct {
	methods            []Method
	executor           *Executor
	generationBudget   *time.Duration
	generationClock    clock.PassiveClock
	parallelGeneration *bool
}

// WithParallelGeneration sets whether the budgeted methods (emptiness, joint, multi-node and single-node
// consolidation) generate at once (the default) or one after the other.
func WithParallelGeneration(parallel bool) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) {
		o.parallelGeneration = &parallel
	}
}

// WithMethods replaces the disruption methods (NewMethods).
func WithMethods(methods ...Method) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) {
		o.methods = methods
	}
}

// WithExecutor sets the executor that runs the controller's moves. The single-actor planner shares one with the
// provisioner, so that moves from both run as one plan.
func WithExecutor(e *Executor) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) {
		o.executor = e
	}
}

// NewController returns the disruption controller. It runs NewMethods unless WithMethods replaces them, on its own
// executor unless WithExecutor shares one.
func NewController(ctx context.Context, clk clock.Clock, kubeClient client.Client, provisioner *provisioning.Provisioner,
	cp cloudprovider.CloudProvider, recorder events.Recorder, cluster *state.Cluster, queue *Queue, clusterCost *cost.ClusterCost, opts ...option.Function[ControllerOptions]) *Controller {

	o := option.Resolve(opts...)
	if o.methods == nil {
		o.methods = NewMethods(ctx, clk, cluster, kubeClient, provisioner, cp, recorder, queue, clusterCost)
	}
	if o.executor == nil {
		o.executor = NewExecutor(NewChecks(clk, cluster, kubeClient, provisioner, cp, recorder, queue, clusterCost))
	}
	return &Controller{
		queue:         queue,
		clock:         clk,
		kubeClient:    kubeClient,
		cluster:       cluster,
		provisioner:   provisioner,
		recorder:      recorder,
		cloudProvider: cp,
		clusterCost:   clusterCost,
		lastRun:       map[string]time.Time{},
		methods:       o.methods,
		executor:      o.executor,

		generationBudget: lo.FromPtrOr(o.generationBudget, DefaultGenerationBudget),
		generationClock:  lo.Ternary[clock.PassiveClock](o.generationClock != nil, o.generationClock, clock.RealClock{}),

		parallelGeneration: lo.FromPtrOr(o.parallelGeneration, true),
	}
}

// NewMethods returns the disruption methods in the order the controller generates their moves. Emptiness, joint,
// multi-node and single-node consolidation share the pass's generation budget, cheapest first (generationOrder). The
// order doesn't decide priority: every method's moves go into one plan, which ExecutionOrder ranks by the priority bits each method
// declares (order.go), and complete ties are broken by move ID. methodOpts apply to the consolidation methods
// (emptiness, multi-node and single-node consolidation) and the joint generator.
func NewMethods(ctx context.Context, clk clock.Clock, cluster *state.Cluster, kubeClient client.Client, provisioner *provisioning.Provisioner, cp cloudprovider.CloudProvider, recorder events.Recorder, queue *Queue, clusterCost *cost.ClusterCost, methodOpts ...option.Function[MethodOptions]) []Method {
	c := MakeConsolidation(clk, cluster, kubeClient, provisioner, cp, recorder, queue)
	c.clusterCost = clusterCost
	methods := []Method{}
	// Repair runs first: fixing a fault outranks any discretionary rebalance. Do not register the method while the
	// feature gate is disabled, since candidate construction performs cluster-wide API and scheduling work.
	// --legacy-node-repair runs the legacy node.health controller in place of this method.
	if options.FromContext(ctx).FeatureGates.NodeRepair && !options.FromContext(ctx).LegacyNodeRepair {
		methods = append(methods, NewRepair(c))
	}
	return append(methods, []Method{
		// Terminate and create replacement for drifted NodeClaims in Static NodePool
		NewStaticDrift(c),
		// Terminate any NodeClaims that have drifted from provisioning specifications, allowing the pods to reschedule.
		NewDrift(c),
		// Delete empty nodes across all consolidation policies (WhenEmpty, WhenEmptyOrUnderutilized, Balanced). The
		// cheapest of the budgeted methods, so it generates first.
		NewEmptiness(c, methodOpts...),
		// Cancel in-flight NodeClaims together with underutilized nodes, and launch one node for both their pods.
		NewJoint(c, methodOpts...),
		// Attempt to identify multiple NodeClaims that we can consolidate simultaneously to reduce pod churn
		NewMultiNodeConsolidation(c, methodOpts...),
		// And finally fall back our single NodeClaim consolidation to further reduce cluster cost.
		NewSingleNodeConsolidation(c, methodOpts...),
	}...)
}

func (c *Controller) Name() string {
	return "disruption"
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(singleton.Source()).
		Complete(singleton.AsReconciler(c))
}

func (c *Controller) Reconcile(ctx context.Context) (reconciler.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())

	// this won't catch if the reconciler loop hangs forever, but it will catch other issues
	c.logAbnormalRuns(ctx)
	defer c.logAbnormalRuns(ctx)
	c.recordRun("disruption-loop")

	// Log if there are any budgets that are misconfigured that weren't caught by validation.
	// Only validate the first reason, since CEL validation will catch invalid disruption reasons
	c.logInvalidBudgets(ctx)

	// We need to ensure that our internal cluster state mechanism is synced before we proceed
	// with making any scheduling decision off of our state nodes. Otherwise, we have the potential to make
	// a scheduling decision based on a smaller subset of nodes in our cluster state than actually exist.
	if !c.cluster.Synced(ctx) {
		return reconciler.Result{RequeueAfter: time.Second}, nil
	}

	// Karpenter taints nodes with a karpenter.sh/disruption taint as part of the disruption process while it progresses in memory.
	// If Karpenter restarts or fails with an error during a disruption action, some nodes can be left tainted.
	// Idempotently remove this taint from candidates that are not in the orchestration queue before continuing.
	// Reboot bypasses the queue, so preserve its DisruptionReason during drain.
	outdatedNodes := lo.Reject(c.cluster.DeepCopyNodes(), func(s *state.StateNode, _ int) bool {
		return c.queue.HasAny(s.ProviderID()) || s.MarkedForDeletion() || s.RebootInProgress()
	})
	if err := state.RequireNoScheduleTaint(ctx, c.kubeClient, false, outdatedNodes...); err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("removing taint from nodes, %w", err), "taint", pretty.Taint(v1.DisruptedNoScheduleTaint))
	}
	if err := state.ClearNodeClaimsCondition(ctx, c.kubeClient, c.clock, v1.ConditionTypeDisruptionReason, outdatedNodes...); err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("removing condition from nodeclaims, %w", err), "condition", v1.ConditionTypeDisruptionReason)
	}
	if options.FromContext(ctx).FeatureGates.PredictionEnabled && !c.provisioner.PredictionStoreHydrated(ctx) {
		return reconciler.Result{RequeueAfter: time.Second}, nil
	}

	clearUndriftedNodePoolBackoffs(ctx, c.cluster, c.queue.backoff)

	return c.reconcileMoves(ctx)
}

// reconcileMoves generates every method's moves and runs them as one plan. The executor ranks the plan by
// ExecutionOrder, priority bits first, so the methods' order here doesn't decide which move wins. Moves with no delay
// (repair, static drift, drift, joint) run at once; the others wait once for the longest delay, and hold back the
// lower-ranked moves they conflict with until their outcome is known.
func (c *Controller) reconcileMoves(ctx context.Context) (reconciler.Result, error) {
	start := c.clock.Now()
	// Every method lists its candidates, and multi-node and single-node consolidation their totals, from one
	// snapshot taken as the pass starts: each node's candidate for a class is computed, and its events published, once
	// per pass.
	ctx = withPassSnapshot(ctx, Checks{clock: c.clock, cluster: c.cluster, kubeClient: c.kubeClient, cloudProvider: c.cloudProvider,
		recorder: c.recorder, queue: c.queue, clusterCost: c.clusterCost}.planningSnapshot())
	var plan []*Move
	var counts []string
	var budget *generationBudget
	var mu sync.Mutex // guards notReached while budgeted methods generate in parallel
	var notReached []string
	order := c.generationOrder()
	defer func() { c.recordGeneration(order, budget, notReached) }()
	// generate runs one method against the moves generated before it, under the pass's budget if it is budgeted.
	generate := func(m Method, before []*Move) (moves []*Move, in skipInputs, err error) {
		c.recordRun(fmt.Sprintf("%T", m))
		gctx := ctx
		if budget != nil && budgeted(m) {
			gctx = withGenerationBudget(ctx, budget)
			if outOfTime(gctx) {
				mu.Lock()
				defer mu.Unlock()
				notReached = append(notReached, m.ConsolidationType())
				countf("generation-not-reached/%s", m.ConsolidationType())
				return nil, skipInputs{}, nil
			}
		}
		return c.generateFrom(gctx, m, before)
	}
	add := func(m Method, moves []*Move) {
		for _, mv := range moves {
			mv.CreatedAt = c.clock.Now()
		}
		if len(moves) > 0 {
			counts = append(counts, fmt.Sprintf("%s:%d", m.ConsolidationType()+string(m.Reason()), len(moves)))
			plan = append(plan, moves...)
		}
	}
	failed := func(m Method, err error) (reconciler.Result, error) {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("disrupting, %w", err), "reason", strings.ToLower(string(m.Reason())))
	}
	// The methods without a budget come first in the order and generate one after the other.
	first := lo.CountBy(order, func(m Method) bool { return !budgeted(m) })
	for _, m := range order[:first] {
		moves, _, err := generate(m, plan)
		if err != nil {
			return failed(m, err)
		}
		add(m, moves)
	}
	if c.generationBudget > 0 {
		budget = &generationBudget{clock: c.generationClock, deadline: c.generationClock.Now().Add(c.generationBudget)}
	}
	if !c.parallelGeneration {
		for _, m := range order[first:] {
			moves, _, err := generate(m, plan)
			if err != nil {
				return failed(m, err)
			}
			add(m, moves)
		}
	} else {
		// The budgeted methods generate at once, each against the moves of the methods without a budget. Planning
		// writes nothing, and the pass snapshot they share is safe for concurrent readers. Their moves join the plan
		// in the methods' order, and a method's moves are dropped if generating one after the other would have
		// skipped it for the moves before it (skipGeneration), so the plan is the one serial generation makes.
		budgetedMethods := order[first:]
		before := append([]*Move(nil), plan...)
		moves, errs := make([][]*Move, len(budgetedMethods)), make([]error, len(budgetedMethods))
		inputs := make([]skipInputs, len(budgetedMethods))
		var wg sync.WaitGroup
		for i, m := range budgetedMethods {
			wg.Add(1)
			go func() {
				defer wg.Done()
				moves[i], inputs[i], errs[i] = generate(m, before)
			}()
		}
		wg.Wait()
		for i, m := range budgetedMethods {
			if errs[i] != nil {
				return failed(m, errs[i])
			}
			if len(moves[i]) > 0 && skipGeneration(m, plan, inputs[i].budgets, inputs[i].candidates) {
				countf("generation-skipped/%s", m.ConsolidationType())
				log.FromContext(ctx).V(1).Info("dropping generated moves, higher-ranked moves of the pass need every NodePool's budget left",
					"consolidation-type", m.ConsolidationType(), "moves", len(moves[i]))
				continue
			}
			add(m, moves[i])
		}
	}
	if len(plan) == 0 {
		return reconciler.Result{RequeueAfter: pollingPeriod}, nil
	}
	outcome := c.executor.Execute(ctx, plan)
	stoppedBy := map[string]int{}
	for _, err := range outcome.Stopped {
		stoppedBy[PredicateCheck(err)]++
	}
	log.FromContext(ctx).Info("planner consolidation pass",
		"methods", counts,
		"generation-budget-hit", budget != nil && (len(notReached) > 0 || len(budget.stoppedIn) > 0),
		"generation-stopped-in", lo.Ternary(budget != nil, budget.stoppedIn, nil),
		"generation-not-reached", notReached,
		"moves", len(plan),
		"deferred", len(outcome.Deferred),
		"started", len(outcome.Started),
		"started-kinds", lo.CountValuesBy(outcome.Started, func(m *Move) string { return m.ConsolidationType() + string(m.Reason()) }),
		"stopped", len(outcome.Stopped),
		"stopped-by", stoppedBy,
		"failed", len(outcome.Failed),
		"duration-ms", c.clock.Since(start).Milliseconds())
	if len(outcome.Failed) > 0 {
		err := fmt.Errorf("disrupting candidates, %w", multierr.Combine(lo.Values(outcome.Failed)...))
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("disrupting, %w", err), "methods", len(counts))
	}
	if len(outcome.Started) > 0 {
		return reconciler.Result{RequeueAfter: singleton.RequeueImmediately}, nil
	}
	return reconciler.Result{RequeueAfter: pollingPeriod}, nil
}

// generate returns the moves one method generates from the current candidates. plan is the moves the pass's earlier
// methods generated: if the ones that outrank every move this method could make already need every NodePool's budget
// left for it, the method doesn't generate (skipGeneration).
func (c *Controller) generate(ctx context.Context, disruption Method, plan []*Move) ([]*Move, error) {
	moves, _, err := c.generateFrom(ctx, disruption, plan)
	return moves, err
}

// skipInputs are what skipGeneration reads of a method's generation: its candidates and the budgets it was given.
type skipInputs struct {
	candidates []*Candidate
	budgets    map[string]int
}

// generateFrom is generate, and also returns what skipGeneration reads, so that moves generated at once can be
// dropped as generating one after the other would have skipped them.
func (c *Controller) generateFrom(ctx context.Context, disruption Method, plan []*Move) ([]*Move, skipInputs, error) {
	defer metrics.Measure(EvaluationDurationSeconds, map[string]string{
		metrics.ReasonLabel:    strings.ToLower(string(disruption.Reason())),
		ConsolidationTypeLabel: disruption.ConsolidationType(),
	})()
	var candidates []*Candidate
	var err error
	if s := passSnapshot(ctx); s != nil {
		candidates, err = s.Candidates(ctx, disruption.Class(), disruption.ShouldDisrupt)
	} else {
		candidates, err = GetCandidates(ctx, c.cluster, c.kubeClient, c.recorder, c.clock, c.cloudProvider, disruption.ShouldDisrupt, disruption.Class(), c.queue)
	}
	if err != nil {
		return nil, skipInputs{}, fmt.Errorf("determining candidates, %w", err)
	}
	EligibleNodes.Set(float64(len(candidates)), map[string]string{
		metrics.ReasonLabel: strings.ToLower(string(disruption.Reason())),
	})

	// If there are no candidates, move to the next disruption
	if len(candidates) == 0 {
		return nil, skipInputs{}, nil
	}
	disruptionBudgetMapping, err := BuildDisruptionBudgetMapping(ctx, c.cluster, c.clock, c.kubeClient, c.cloudProvider, c.recorder, disruption.Reason())
	if err != nil {
		return nil, skipInputs{}, fmt.Errorf("building disruption budgets, %w", err)
	}
	in := skipInputs{candidates: candidates, budgets: maps.Clone(disruptionBudgetMapping)}
	if skipGeneration(disruption, plan, disruptionBudgetMapping, candidates) {
		countf("generation-skipped/%s", disruption.ConsolidationType())
		log.FromContext(ctx).V(1).Info("not generating, higher-ranked moves of the pass need every NodePool's budget left",
			"reason", strings.ToLower(string(disruption.Reason())), "consolidation-type", disruption.ConsolidationType(), "candidates", len(candidates))
		return nil, in, nil
	}
	moves, err := disruption.Generate(ctx, disruptionBudgetMapping, candidates...)
	if err != nil {
		return nil, in, fmt.Errorf("computing disruption decision, %w", err)
	}
	return lo.Filter(moves, func(m *Move, _ int) bool { return m.Decision() != NoOpDecision }), in, nil
}

// boundedMethod is a method whose generation the controller may skip (skipGeneration): each of its moves removes some
// of its candidates, at most maxSources of them, places no pending pods, and has the priority bits the method
// declares. Emptiness, single-node and multi-node consolidation are such methods.
type boundedMethod interface {
	Method
	maxSources() int
}

// skipGeneration reports whether none of the moves m could generate from candidates could be admitted in this pass,
// because moves already in plan that rank above all of them need every NodePool's budget left for m's reason.
//
// m is skipped exactly when it is a boundedMethod, it has candidates, every candidate is initialized (so each of its
// moves needs budget in some candidate's NodePool), and in every NodePool of its candidates the budget left for m's
// reason (budgets, which generate passes to Generate) is at most what the outranking moves of plan need there
// (budgetNeed). A move of plan outranks every move m could make (ExecutionOrder) when:
//
//   - its priority vector is higher than m's; or
//   - its vector is m's and it places pending pods, which m's moves don't; or
//   - its vector is m's and its savings are greater than the most any of m's moves could save: the sum of the
//     maxSources highest prices among m's candidates, since a move's savings are its sources' price minus its
//     launches'. Equal savings don't count, since score breaks that tie only once the round scores the plan.
//
// The executor admits moves in rank order, and a lower-ranked move leaves room for the higher-ranked ones still
// awaiting admission (Executor.admit). So without the skip, each of m's moves would wait for those moves and then be
// stopped by its budget check, or deferred. It would run only if an outranking move gave its share back (its predicate
// stopped it, it was deferred or failed) or the budget grew during the plan's wait. In those cases the skipped method's
// moves wait for the next pass, which plans against the cluster as it is then.
func skipGeneration(m Method, plan []*Move, budgets map[string]int, candidates []*Candidate) bool {
	b, ok := m.(boundedMethod)
	if !ok || len(candidates) == 0 || len(plan) == 0 {
		return false
	}
	left := map[string]int{}
	for _, c := range candidates {
		if !c.Initialized() {
			return false
		}
		left[c.NodePool.Name] = budgets[c.NodePool.Name]
	}
	prices := lo.Map(candidates, func(c *Candidate, _ int) float64 { return c.Price })
	sort.Sort(sort.Reverse(sort.Float64Slice(prices)))
	bound := lo.Sum(prices[:min(b.maxSources(), len(prices))])
	for _, other := range plan {
		if !outranksAll(other, m.Priority(), bound) {
			continue
		}
		for pool, n := range budgetNeed(other.Sources()) {
			if _, ok := left[pool]; ok {
				left[pool] -= n
			}
		}
	}
	return lo.EveryBy(lo.Values(left), func(n int) bool { return n <= 0 })
}

// outranksAll reports whether ExecutionOrder puts move ahead of every move with priority p that places no pending pods
// and saves at most bound.
func outranksAll(move *Move, p Priority, bound float64) bool {
	switch {
	case move.Priority() != p:
		return move.Priority() > p
	case move.PlacesPendingPods():
		return true
	default:
		return move.Savings() > bound
	}
}

type passSnapshotKey struct{}

// withPassSnapshot gives the pass's methods its planning snapshot (passSnapshot).
func withPassSnapshot(ctx context.Context, s *Snapshot) context.Context {
	return context.WithValue(ctx, passSnapshotKey{}, s)
}

// passSnapshot is the planning snapshot of the pass a method generates in, or nil outside a pass (a method called
// directly): then it takes its own.
func passSnapshot(ctx context.Context) *Snapshot {
	s, _ := ctx.Value(passSnapshotKey{}).(*Snapshot)
	return s
}

// budgeted reports whether a method shares the pass's generation budget: emptiness, joint, multi-node and
// single-node consolidation, the methods with a consolidation type.
func budgeted(m Method) bool { return m.ConsolidationType() != "" }

// generationOrder is the order the pass generates in: the methods without a budget in their order, then emptiness,
// then the budgeted methods the last pass's budget stopped partway or didn't reach, then the other budgeted methods,
// each group in the methods' order. So a method the budget cut off is not cut off again by the methods before it.
func (c *Controller) generationOrder() []Method {
	c.mu.Lock()
	last := c.lastGeneration
	c.mu.Unlock()
	starved := sets.New(append(append([]string{}, last.StoppedIn...), last.NotReached...)...)
	rank := func(m Method) int {
		switch {
		case !budgeted(m):
			return 0
		case m.ConsolidationType() == EmptyConsolidationType.Name:
			return 1
		case starved.Has(m.ConsolidationType()):
			return 2
		default:
			return 3
		}
	}
	out := append([]Method(nil), c.methods...)
	sort.SliceStable(out, func(i, j int) bool { return rank(out[i]) < rank(out[j]) })
	return out
}

// recordGeneration records what the pass's generation did with its budget (LastGeneration), the methods in
// generation order whether they generated one after the other or at once.
func (c *Controller) recordGeneration(order []Method, budget *generationBudget, notReached []string) {
	position := map[string]int{}
	for i, m := range order {
		position[m.ConsolidationType()] = i
	}
	inOrder := func(types []string) []string {
		out := append([]string(nil), types...)
		sort.SliceStable(out, func(i, j int) bool { return position[out[i]] < position[out[j]] })
		return out
	}
	out := GenerationOutcome{NotReached: inOrder(notReached)}
	if budget != nil {
		budget.mu.Lock()
		out.StoppedIn = inOrder(budget.stoppedIn)
		budget.mu.Unlock()
	}
	out.BudgetHit = len(out.StoppedIn) > 0 || len(out.NotReached) > 0
	if out.BudgetHit {
		count("generation-budget-hit")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastGeneration = out
}

// LastGeneration is what the last pass's consolidation generation did with its time budget.
func (c *Controller) LastGeneration() GenerationOutcome {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastGeneration
}

func (c *Controller) recordRun(s string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastRun[s] = c.clock.Now()
}

func (c *Controller) logAbnormalRuns(ctx context.Context) {
	const AbnormalTimeLimit = 15 * time.Minute
	c.mu.Lock()
	defer c.mu.Unlock()
	for name, runTime := range c.lastRun {
		if timeSince := c.clock.Since(runTime); timeSince > AbnormalTimeLimit {
			log.FromContext(ctx).V(1).Info("abnormal time between runs", "name", name, "time_since", timeSince)
		}
	}
}

// logInvalidBudgets will log if there are any invalid schedules detected
func (c *Controller) logInvalidBudgets(ctx context.Context) {
	nps, err := nodepoolutils.ListManaged(ctx, c.kubeClient, c.cloudProvider)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed listing nodepools")
		return
	}
	var buf bytes.Buffer
	for _, np := range nps {
		// Use a dummy value of 100 since we only care if this errors.
		for _, method := range c.methods {
			if _, err := np.GetAllowedDisruptionsByReason(c.clock, 100, method.Reason()); err != nil {
				fmt.Fprintf(&buf, "invalid disruption budgets in nodepool %s, %s", np.Name, err)
				break // Prevent duplicate error message
			}
		}
	}
	if buf.Len() > 0 {
		log.FromContext(ctx).Error(stderrors.New(buf.String()), "detected disruption budget errors")
	}
}
