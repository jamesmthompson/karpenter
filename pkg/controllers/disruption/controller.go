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

// WithParallelGeneration sets whether the second round's methods (multi-node and single-node consolidation) generate
// at once (the default) or one after the other.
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

// NewMethods returns the disruption methods in the order the controller generates their moves. Emptiness,
// multi-node and single-node consolidation share the pass's generation budget, cheapest first (generationOrder). The
// order doesn't decide priority: every method's moves go into one plan, which ExecutionOrder ranks by the priority bits each method
// declares (order.go), and complete ties are broken by move ID. methodOpts apply to the consolidation methods
// (emptiness, multi-node and single-node consolidation).
func NewMethods(ctx context.Context, clk clock.Clock, cluster *state.Cluster, kubeClient client.Client, provisioner *provisioning.Provisioner, cp cloudprovider.CloudProvider, recorder events.Recorder, queue *Queue, clusterCost *cost.ClusterCost, methodOpts ...option.Function[MethodOptions]) []Method {
	c := MakeConsolidation(clk, cluster, kubeClient, provisioner, cp, recorder, queue)
	c.clusterCost = clusterCost
	methods := []Method{}
	// Repair runs first: fixing a fault outranks any discretionary rebalance. Do not register the method while the
	// feature gate is disabled, since candidate construction performs cluster-wide API and scheduling work.
	// --legacy-node-repair runs legacy repair in its place, when the cloud provider has a policy that replaces nodes.
	if options.FromContext(ctx).FeatureGates.NodeRepair {
		if !options.FromContext(ctx).LegacyNodeRepair {
			methods = append(methods, NewRepair(c))
		} else if len(legacyPolicies(cp)) > 0 {
			methods = append(methods, NewLegacyRepair(c))
		}
	}
	return append(methods, []Method{
		// Terminate and create replacement for drifted NodeClaims in Static NodePool
		NewStaticDrift(c),
		// Terminate any NodeClaims that have drifted from provisioning specifications, allowing the pods to reschedule.
		NewDrift(c),
		// Delete empty nodes across all consolidation policies (WhenEmpty, WhenEmptyOrUnderutilized, Balanced). The
		// cheapest of the budgeted methods, so it generates first.
		NewEmptiness(c, methodOpts...),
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
	c.queue.startPass()
	outdatedNodes := lo.Reject(c.cluster.ListNodes(), func(s *state.StateNode, _ int) bool {
		return c.queue.HasAny(s.ProviderID()) || s.MarkedForDeletion() || s.RebootInProgress()
	})
	// A drain a restart interrupted goes on if the node is still closed (draining); it is reopened otherwise.
	resumed, outdatedNodes := lo.FilterReject(outdatedNodes, func(s *state.StateNode, _ int) bool { return draining(s) })
	c.queue.resume(ctx, resumed...)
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
	// A move that stopped while Karpenter restarted may also have left its drain's record: the termination-timestamp
	// annotation and the Drained condition. Without clearing them, a later deletion of the node would read a deadline
	// already past.
	if err := clearDrain(ctx, c.kubeClient, c.clock, lo.Filter(outdatedNodes, func(n *state.StateNode, _ int) bool { return drainRecorded(n) })...); err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("clearing drain records from nodeclaims, %w", err), "annotation", v1.NodeClaimTerminationTimestampAnnotationKey)
	}
	if options.FromContext(ctx).FeatureGates.PredictionEnabled && !c.provisioner.PredictionStoreHydrated(ctx) {
		return reconciler.Result{RequeueAfter: time.Second}, nil
	}

	clearUndriftedNodePoolBackoffs(ctx, c.cluster, c.queue.backoff)

	return c.reconcileMoves(ctx)
}

// reconcileMoves generates every method's moves and executes them in two rounds. The first round is the moves of
// the methods without a generation budget (repair, static drift, drift) and of emptiness, the cheapest: it starts
// executing as soon as they are generated. Multi-node and single-node consolidation then generate while the
// first round executes, against the disruption budget the first round's moves leave in each NodePool
// (generateFrom), and their moves are the second round. Each round is ranked by ExecutionOrder, priority bits first;
// a second-round move that shares a node or pod with a first-round move is deferred, and the first round's moves get
// budget first. Each move waits out its own delay, from when it was generated, before its first check.
func (c *Controller) reconcileMoves(ctx context.Context) (reconciler.Result, error) {
	start := c.clock.Now()
	p := &pass{c: c, order: c.generationOrder()}
	defer func() { c.recordGeneration(p.order, p.budget, p.notReached) }()
	unbudgeted := lo.CountBy(p.order, func(m Method) bool { return !budgeted(m) })
	firstRound := p.order[:unbudgeted]
	if rest := p.order[unbudgeted:]; len(rest) > 0 && rest[0].ConsolidationType() == EmptyConsolidationType.Name {
		firstRound = p.order[:unbudgeted+1]
	}
	// The first round's methods take their candidate listings at once, as the pass starts. A listing is most of what
	// they cost, and no listing depends on another method's moves (only the budgets each generates against do), so
	// the first round, which the pass's first deletions come from, waits for one listing instead of one per method.
	listings := lo.Map(firstRound, func(m Method, _ int) *candidateListing {
		l := &candidateListing{reader: c.checks().planningReader(), class: m.Class()}
		go func() { _, _ = l.candidates(ctx) }()
		return l
	})
	for i, m := range p.order[:unbudgeted] {
		moves, err := p.generateAgainst(ctx, m, planned{}, listings[i])
		if err != nil {
			return generationFailed(m, err)
		}
		p.add(m, moves)
	}
	if c.generationBudget > 0 {
		p.budget = &generationBudget{clock: c.generationClock, deadline: c.generationClock.Now().Add(c.generationBudget)}
	}
	if len(firstRound) > unbudgeted {
		m := firstRound[unbudgeted]
		moves, err := p.generateAgainst(ctx, m, plannedBy(p.plan), listings[unbudgeted])
		if err != nil {
			return generationFailed(m, err)
		}
		p.add(m, moves)
	}
	// What the first round takes is read before it executes: executing a move rewrites it. So are the budgets the
	// second round generates against, once for each reason, so that cluster state doesn't already count the first
	// round's sources as disrupting when they are charged again.
	first := p.plan
	firstPlanned, firstFootprints := plannedBy(first), lo.Map(first, func(m *Move, _ int) Footprint { return m.Footprint() })
	secondRound := p.order[len(firstRound):]
	secondBudgets, budgetsErr := c.budgetsLeftFor(ctx, secondRound, firstPlanned)
	// The first round is ranked before the second is generated, so its moves get budget ahead of the second's of the
	// same priority vector.
	firstRanked := c.executor.ranked(ctx, first)
	executed := make(chan Outcome, 1)
	go func() { executed <- firstRanked.execute(ctx) }()
	if budgetsErr != nil {
		<-executed
		return generationFailed(secondRound[0], budgetsErr)
	}
	m, err := p.generateTogether(ctx, secondRound, firstPlanned, secondBudgets)
	if err != nil {
		<-executed
		return generationFailed(m, err)
	}
	outcome := Outcome{}
	if second := p.plan[len(first):]; len(second) > 0 {
		outcome = c.executor.Execute(ctx, second, firstFootprints...)
	}
	outcome = outcome.merge(<-executed)
	if len(p.plan) == 0 {
		return reconciler.Result{RequeueAfter: pollingPeriod}, nil
	}
	p.log(ctx, outcome, start)
	return passResult(outcome, len(p.counts))
}

// pass is one disruption pass's generation: the plan so far, and what the pass's generation budget did.
type pass struct {
	c      *Controller
	order  []Method
	budget *generationBudget
	plan   []*Move
	counts []string
	// mu guards notReached while budgeted methods generate in parallel.
	mu         sync.Mutex
	notReached []string
}

// generate runs one method against budgets, the budget the moves before leave (budgetsLeft), under the pass's
// generation budget if it is budgeted. A budgeted method the generation budget has run out before generates nothing,
// and is recorded as not reached.
func (p *pass) generate(ctx context.Context, m Method, before planned, budgets BudgetsLeft, listing *candidateListing) ([]*Move, error) {
	p.c.recordRun(fmt.Sprintf("%T", m))
	if p.budget != nil && budgeted(m) {
		ctx = withGenerationBudget(ctx, p.budget)
		if outOfTime(ctx) {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.notReached = append(p.notReached, m.ConsolidationType())
			countf("generation-not-reached/%s", m.ConsolidationType())
			return nil, nil
		}
	}
	return p.c.generateFrom(ctx, m, before, budgets, listing)
}

// generateAgainst is generate with the budgets the moves before leave read now.
func (p *pass) generateAgainst(ctx context.Context, m Method, before planned, listing *candidateListing) ([]*Move, error) {
	budgets, err := budgetsLeft(ctx, p.c.checks().planningReader(), m.BudgetReason(), before)
	if err != nil {
		return nil, err
	}
	return p.generate(ctx, m, before, budgets, listing)
}

// add puts a method's moves in the plan.
func (p *pass) add(m Method, moves []*Move) {
	for _, mv := range moves {
		mv.CreatedAt = p.c.clock.Now()
	}
	if len(moves) > 0 {
		p.counts = append(p.counts, fmt.Sprintf("%s:%d", m.ConsolidationType()+string(m.Reason()), len(moves)))
		p.plan = append(p.plan, moves...)
	}
}

// generateTogether generates methods' moves, at once or one after the other (WithParallelGeneration), each against
// the budget the moves before leave, budgets[i] for methods[i]. Their moves join the plan in the methods' order. It
// returns the method that failed, with its error. Planning writes nothing, so the methods may generate at once.
func (p *pass) generateTogether(ctx context.Context, methods []Method, before planned, budgets []BudgetsLeft) (Method, error) {
	moves, errs := make([][]*Move, len(methods)), make([]error, len(methods))
	// The methods start together, so they share one listing of each class's candidates, taken by the first that
	// needs it: one listing at that moment instead of one each at about the same moment. It decides only which moves
	// are generated; their checks read the cluster afresh.
	listings := map[string]*candidateListing{}
	for _, m := range methods {
		if listings[m.Class()] == nil {
			listings[m.Class()] = &candidateListing{reader: p.c.checks().planningReader(), class: m.Class()}
		}
	}
	var wg sync.WaitGroup
	for i, m := range methods {
		if !p.c.parallelGeneration {
			moves[i], errs[i] = p.generate(ctx, m, before, budgets[i], listings[m.Class()])
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			moves[i], errs[i] = p.generate(ctx, m, before, budgets[i], listings[m.Class()])
		}()
	}
	wg.Wait()
	for i, m := range methods {
		if errs[i] != nil {
			return m, errs[i]
		}
		p.add(m, moves[i])
	}
	return nil, nil
}

// generationFailed is the pass's result when a method fails to generate.
func generationFailed(m Method, err error) (reconciler.Result, error) {
	if errors.IsConflict(err) {
		return reconciler.Result{Requeue: true}, nil
	}
	return reconciler.Result{}, serrors.Wrap(fmt.Errorf("disrupting, %w", err), "reason", strings.ToLower(string(m.Reason())))
}

// log logs what the pass generated and what became of its moves.
func (p *pass) log(ctx context.Context, outcome Outcome, start time.Time) {
	stoppedBy := map[string]int{}
	for _, err := range outcome.Stopped {
		stoppedBy[PredicateCheck(err)]++
	}
	log.FromContext(ctx).Info("planner consolidation pass",
		"methods", p.counts,
		"generation-budget-hit", p.budget != nil && (len(p.notReached) > 0 || len(p.budget.stoppedIn) > 0),
		"generation-stopped-in", lo.Ternary(p.budget != nil, p.budget.stoppedIn, nil),
		"generation-not-reached", p.notReached,
		"moves", len(p.plan),
		"deferred", len(outcome.Deferred),
		"started", len(outcome.Started),
		"started-kinds", lo.CountValuesBy(outcome.Started, func(m *Move) string { return m.ConsolidationType() + string(m.Reason()) }),
		"stopped", len(outcome.Stopped),
		"stopped-by", stoppedBy,
		"failed", len(outcome.Failed),
		"duration-ms", p.c.clock.Since(start).Milliseconds())
}

// passResult is the pass's result after its plan executed: requeue at once if a move started, so the next pass plans
// against the cluster it leaves behind.
func passResult(outcome Outcome, methods int) (reconciler.Result, error) {
	if len(outcome.Failed) > 0 {
		err := fmt.Errorf("disrupting candidates, %w", multierr.Combine(lo.Values(outcome.Failed)...))
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("disrupting, %w", err), "methods", methods)
	}
	if len(outcome.Started) > 0 {
		return reconciler.Result{RequeueAfter: singleton.RequeueImmediately}, nil
	}
	return reconciler.Result{RequeueAfter: pollingPeriod}, nil
}

// generateFrom returns the moves one method generates from the current candidates. A budgeted method generates
// against budgets, each NodePool's disruption budget less what the moves before (generated earlier in the pass) need
// there (budgetsLeft), and without the nodes those moves remove, so it plans only
// for what they leave; if they leave no budget anywhere, it doesn't generate.
func (c *Controller) generateFrom(ctx context.Context, disruption Method, before planned, budgets BudgetsLeft, listing *candidateListing) ([]*Move, error) {
	defer metrics.Measure(EvaluationDurationSeconds, map[string]string{
		metrics.ReasonLabel:    strings.ToLower(string(disruption.Reason())),
		ConsolidationTypeLabel: disruption.ConsolidationType(),
	})()
	// The method plans from the cluster as it is now, as it starts.
	s := c.checks().planningReader()
	if budgeted(disruption) {
		if lo.EveryBy(lo.Values(budgets), func(n int) bool { return n == 0 }) {
			countf("generation-skipped/%s", disruption.ConsolidationType())
			log.FromContext(ctx).V(1).Info("not generating, the moves generated before leave no NodePool budget",
				"reason", strings.ToLower(string(disruption.Reason())), "consolidation-type", disruption.ConsolidationType())
			return nil, nil
		}
	}
	if listing == nil {
		listing = &candidateListing{reader: s, class: disruption.Class()}
	}
	all, err := listing.candidates(ctx)
	if err != nil {
		return nil, fmt.Errorf("determining candidates, %w", err)
	}
	candidates := lo.Filter(all, func(c *Candidate, _ int) bool { return disruption.ShouldDisrupt(ctx, c) })
	if budgeted(disruption) {
		candidates = lo.Reject(candidates, func(c *Candidate, _ int) bool { return before.nodes.Has(NodeKey(c.StateNode)) })
	}
	EligibleNodes.Set(float64(len(candidates)), map[string]string{
		metrics.ReasonLabel: strings.ToLower(string(disruption.Reason())),
	})
	if len(candidates) == 0 {
		return nil, nil
	}
	moves, err := disruption.Generate(ctx, budgets, candidates...)
	if err != nil {
		return nil, fmt.Errorf("computing disruption decision, %w", err)
	}
	return lo.Filter(moves, func(m *Move, _ int) bool { return m.Decision() != NoOpDecision }), nil
}

// candidateListing lists a class's candidates once, for every method given it (Reader.Candidates with no filter).
type candidateListing struct {
	reader *Reader
	class  string
	once   sync.Once
	all    []*Candidate
	err    error
}

func (l *candidateListing) candidates(ctx context.Context) ([]*Candidate, error) {
	l.once.Do(func() { l.all, l.err = l.reader.Candidates(ctx, l.class, nil) })
	return l.all, l.err
}

// planned is what moves generated earlier in the pass take: their sources, whose needs BudgetsLeft.Charge subtracts
// from each NodePool's budget, and the nodes they remove. Moves of every reason count, as a node being disrupted counts
// against every reason's budget. It is read when plannedBy is called: executing a move rewrites it.
type planned struct {
	sources [][]*Candidate
	nodes   sets.Set[string]
}

func plannedBy(moves []*Move) planned {
	out := planned{nodes: sets.New[string]()}
	for _, m := range moves {
		out.sources = append(out.sources, m.Sources())
		for _, src := range m.Sources() {
			out.nodes.Insert(NodeKey(src.StateNode))
		}
	}
	return out
}

// budgetsLeft is the one way a method's disruption budgets are computed: each NodePool's budget for reason, read
// once, less what the moves in before need there.
func budgetsLeft(ctx context.Context, s *Reader, reason v1.DisruptionReason, before planned) (BudgetsLeft, error) {
	budgets, err := s.PlanningBudgets(ctx, reason)
	if err != nil {
		return nil, fmt.Errorf("building disruption budgets, %w", err)
	}
	budgets.Charge(before.sources...)
	return budgets, nil
}

// budgetsLeftFor is budgetsLeft for each of methods, read once for each reason among them, each method with its own
// copy (a generator may take from its budgets).
func (c *Controller) budgetsLeftFor(ctx context.Context, methods []Method, before planned) ([]BudgetsLeft, error) {
	s := c.checks().planningReader()
	byReason := map[v1.DisruptionReason]BudgetsLeft{}
	out := make([]BudgetsLeft, len(methods))
	for i, m := range methods {
		b, ok := byReason[m.BudgetReason()]
		if !ok {
			var err error
			if b, err = budgetsLeft(ctx, s, m.BudgetReason(), before); err != nil {
				return nil, err
			}
			byReason[m.BudgetReason()] = b
		}
		out[i] = maps.Clone(b)
	}
	return out, nil
}

// checks returns the clients the controller plans with.
func (c *Controller) checks() Checks {
	return NewChecks(c.clock, c.cluster, c.kubeClient, c.provisioner, c.cloudProvider, c.recorder, c.queue, c.clusterCost)
}

// budgeted reports whether a method shares the pass's generation budget: emptiness, multi-node and single-node
// consolidation, the methods with a consolidation type.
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
			if _, err := np.GetAllowedDisruptionsByReason(c.clock, 100, method.BudgetReason()); err != nil {
				fmt.Fprintf(&buf, "invalid disruption budgets in nodepool %s, %s", np.Name, err)
				break // Prevent duplicate error message
			}
		}
	}
	if buf.Len() > 0 {
		log.FromContext(ctx).Error(stderrors.New(buf.String()), "detected disruption budget errors")
	}
}
