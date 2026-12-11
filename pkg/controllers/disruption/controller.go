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
	"slices"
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
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// Controller is the disruption controller: each pass, it cleans up after moves a restart or failure left behind, and
// runs the planner pass over the methods' rounds (NewRounds).
type Controller struct {
	kubeClient    client.Client
	cluster       *state.Cluster
	provisioner   *provisioning.Provisioner
	recorder      events.Recorder
	clock         clock.Clock
	cloudProvider cloudprovider.CloudProvider
	driftBackoff  *DriftBackoff
	mu            sync.Mutex
	lastRun       map[string]time.Time

	// The planner pass: the methods' rounds, run on executor, which the provisioner shares; memory keeps each method's
	// resume point and "found nothing" between passes.
	executor *planner.Executor
	rounds   planner.Rounds
	memory   *planner.Memory
	opts     planner.Options
}

// pollingPeriod that we inspect cluster to look for opportunities to disrupt
const pollingPeriod = 10 * time.Second

type ControllerOptions struct {
	rounds   *planner.Rounds
	executor *planner.Executor
	opts     *planner.Options
}

// WithRounds replaces the planner pass's methods (NewRounds).
func WithRounds(r planner.Rounds) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) { o.rounds = &r }
}

// WithExecutor runs the planner pass's moves on e, the executor the provisioner shares (planner.Install). Without it
// the controller builds an executor of its own.
func WithExecutor(e *planner.Executor) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) { o.executor = e }
}

// WithPlannerOptions sets the planner pass's options; the default is planner.DefaultOptions.
func WithPlannerOptions(opts planner.Options) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) { o.opts = &opts }
}

// NewController builds the disruption controller. backoff is the NodePools' drift back-off.
func NewController(ctx context.Context, clk clock.Clock, kubeClient client.Client, provisioner *provisioning.Provisioner,
	cp cloudprovider.CloudProvider, recorder events.Recorder, cluster *state.Cluster, backoff *nodepoolbackoff.State, clusterCost *cost.ClusterCost,
	opts ...option.Function[ControllerOptions]) *Controller {
	o := option.Resolve(opts...)
	if o.executor == nil {
		c := planner.Clients{Cluster: cluster, KubeClient: kubeClient, CloudProvider: cp, ClusterCost: clusterCost, Provisioner: provisioner, Clock: clk,
			Terminator: terminator.NewTerminator(clk, kubeClient, terminator.NewQueue(clk, kubeClient, recorder), recorder)}
		o.executor = planner.NewExecutor(c, planner.NewSteps(c, recorder))
	}
	return &Controller{
		executor:      o.executor,
		rounds:        lo.FromPtrOr(o.rounds, NewRounds(ctx, cluster, kubeClient, clk, cp, backoff)),
		memory:        planner.NewMemory(),
		opts:          lo.FromPtrOr(o.opts, planner.DefaultOptions()),
		clock:         clk,
		kubeClient:    kubeClient,
		cluster:       cluster,
		provisioner:   provisioner,
		recorder:      recorder,
		cloudProvider: cp,
		driftBackoff:  NewDriftBackoff(backoff),
		lastRun:       map[string]time.Time{},
	}
}

// Executor is the executor the planner pass runs its moves on.
func (c *Controller) Executor() *planner.Executor { return c.executor }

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
	c.logInvalidBudgets(ctx)

	// We need to ensure that our internal cluster state mechanism is synced before we proceed
	// with making any scheduling decision off of our state nodes. Otherwise, we have the potential to make
	// a scheduling decision based on a smaller subset of nodes in our cluster state than actually exist.
	if !c.cluster.Synced(ctx) {
		return reconciler.Result{RequeueAfter: time.Second}, nil
	}

	// Karpenter taints nodes with a karpenter.sh/disruption taint as part of the disruption process while it progresses in memory.
	// If Karpenter restarts or fails with an error during a disruption action, some nodes can be left tainted.
	// Idempotently remove this taint from nodes that no move in flight owns before continuing. Reboot hands the node
	// to the reboot controller, so its DisruptionReason is kept during its drain.
	steps := c.executor.Steps()
	steps.StartPass()
	outdatedNodes := lo.Reject(c.cluster.ListNodes(), func(s *state.StateNode, _ int) bool {
		return steps.HasAny(planner.NodeKey(s)) || s.MarkedForDeletion() || s.RebootInProgress()
	})
	// A drain a restart interrupted goes on if the node is still closed (draining); it is reopened otherwise.
	resumed, outdatedNodes := lo.FilterReject(outdatedNodes, func(s *state.StateNode, _ int) bool { return planner.Draining(s) })
	steps.Resume(ctx, resumed...)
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
	if err := steps.ClearDrainRecords(ctx, outdatedNodes...); err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("clearing drain records from nodeclaims, %w", err), "annotation", v1.NodeClaimTerminationTimestampAnnotationKey)
	}
	if options.FromContext(ctx).FeatureGates.PredictionEnabled && !c.provisioner.PredictionStoreHydrated(ctx) {
		return reconciler.Result{RequeueAfter: time.Second}, nil
	}

	c.driftBackoff.ClearUndrifted(ctx, c.cluster)

	res, err := planner.NewPass(c.executor.Reader(), c.recorder, c.memory).Run(ctx, c.executor, c.rounds, c.opts)
	if err == nil && len(res.Failed) > 0 {
		err = fmt.Errorf("disrupting candidates, %w", multierr.Combine(lo.Values(res.Failed)...))
	}
	if err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("disrupting, %w", err), "pass", "planner")
	}
	if len(res.Started) > 0 {
		return reconciler.Result{RequeueAfter: singleton.RequeueImmediately}, nil
	}
	// Nothing started, so there is nothing to do until the next poll.
	return reconciler.Result{RequeueAfter: pollingPeriod}, nil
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

// logInvalidBudgets logs the NodePools whose budgets for a method's reason don't parse.
func (c *Controller) logInvalidBudgets(ctx context.Context) {
	nps, err := nodepoolutils.ListManaged(ctx, c.kubeClient, c.cloudProvider)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed listing nodepools")
		return
	}
	reasons := lo.Uniq(lo.Map(slices.Concat(c.rounds.First, c.rounds.Second), func(m planner.Method, _ int) v1.DisruptionReason { return m.Facts().Budget() }))
	var buf bytes.Buffer
	for _, np := range nps {
		// Use a dummy value of 100 since we only care if this errors.
		for _, reason := range reasons {
			if _, err := np.GetAllowedDisruptionsByReason(c.clock, 100, reason); err != nil {
				fmt.Fprintf(&buf, "invalid disruption budgets in nodepool %s, %s", np.Name, err)
				break // Prevent duplicate error message
			}
		}
	}
	if buf.Len() > 0 {
		log.FromContext(ctx).Error(stderrors.New(buf.String()), "detected disruption budget errors")
	}
}
