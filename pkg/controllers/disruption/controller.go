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
}

// pollingPeriod that we inspect cluster to look for opportunities to disrupt
const pollingPeriod = 10 * time.Second

type ControllerOptions struct {
	methods  []Method
	executor *Executor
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
	}
}

// NewMethods returns the disruption methods in the order the controller generates their moves. The order doesn't
// decide priority: every method's moves go into one plan, which ExecutionOrder ranks by the priority bits each method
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
		// Cancel in-flight NodeClaims together with underutilized nodes, and launch one node for both their pods.
		NewJoint(c, methodOpts...),
		// Delete empty nodes across all consolidation policies (WhenEmpty, WhenEmptyOrUnderutilized, Balanced).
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
	var plan []*Move
	var counts []string
	for _, m := range c.methods {
		c.recordRun(fmt.Sprintf("%T", m))
		moves, err := c.generate(ctx, m)
		if err != nil {
			if errors.IsConflict(err) {
				return reconciler.Result{Requeue: true}, nil
			}
			return reconciler.Result{}, serrors.Wrap(fmt.Errorf("disrupting, %w", err), "reason", strings.ToLower(string(m.Reason())))
		}
		for _, mv := range moves {
			mv.CreatedAt = c.clock.Now()
		}
		if len(moves) > 0 {
			counts = append(counts, fmt.Sprintf("%s:%d", m.ConsolidationType()+string(m.Reason()), len(moves)))
			plan = append(plan, moves...)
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

// generate returns the moves one method generates from the current candidates.
func (c *Controller) generate(ctx context.Context, disruption Method) ([]*Move, error) {
	defer metrics.Measure(EvaluationDurationSeconds, map[string]string{
		metrics.ReasonLabel:    strings.ToLower(string(disruption.Reason())),
		ConsolidationTypeLabel: disruption.ConsolidationType(),
	})()
	candidates, err := GetCandidates(ctx, c.cluster, c.kubeClient, c.recorder, c.clock, c.cloudProvider, disruption.ShouldDisrupt, disruption.Class(), c.queue)
	if err != nil {
		return nil, fmt.Errorf("determining candidates, %w", err)
	}
	EligibleNodes.Set(float64(len(candidates)), map[string]string{
		metrics.ReasonLabel: strings.ToLower(string(disruption.Reason())),
	})

	// If there are no candidates, move to the next disruption
	if len(candidates) == 0 {
		return nil, nil
	}
	disruptionBudgetMapping, err := BuildDisruptionBudgetMapping(ctx, c.cluster, c.clock, c.kubeClient, c.cloudProvider, c.recorder, disruption.Reason())
	if err != nil {
		return nil, fmt.Errorf("building disruption budgets, %w", err)
	}
	moves, err := disruption.Generate(ctx, disruptionBudgetMapping, candidates...)
	if err != nil {
		return nil, fmt.Errorf("computing disruption decision, %w", err)
	}
	return lo.Filter(moves, func(m *Move, _ int) bool { return m.Decision() != NoOpDecision }), nil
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
