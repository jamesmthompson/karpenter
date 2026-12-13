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
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
)

// provisioningPlanner is the copy of the planner that runs in the provisioner's batch loop: it implements
// provisioning.Planner. Each batch's simulation is a move of add-node and bind-pod actions with no sources, so it has
// no checks and nothing to undo. The executor starts it at once, so pending pods wait as long as upstream.
type provisioningPlanner struct {
	executor *Executor
}

// Install makes c's provisioner act through the planner: it builds the executor, whose checks read with c, and the
// provisioning copy that executes on it. It returns the executor, which the disruption controller shares.
func Install(c Clients, recorder events.Recorder) *Executor {
	e := NewExecutor(c, NewSteps(c, recorder))
	c.Provisioner.SetPlanner(newProvisioningPlanner(e))
	return e
}

// newProvisioningPlanner returns the provisioning copy, executing on e: the executor the disruption controller shares.
func newProvisioningPlanner(e *Executor) *provisioningPlanner {
	return &provisioningPlanner{executor: e}
}

// PlanProvisioning records the batch's pods that can't be placed, and executes the batch's move, which records the
// simulation's other decisions, nominates its existing nodes and creates its NodeClaims (Steps.Start).
func (p *provisioningPlanner) PlanProvisioning(ctx context.Context, results pscheduling.Results) error {
	p.executor.steps.Provisioner.RecordDecisions(ctx, pscheduling.Results{PodErrors: results.PodErrors})
	res := p.executor.Execute(ctx, []*Move{provisioningMove(results)})
	if len(res.Failed) > 0 {
		return fmt.Errorf("executing the provisioning move, %w", errors.Join(lo.Values(res.Failed)...))
	}
	return nil
}

// provisioningMove is the move of a provisioning simulation: add each new NodeClaim, and bind each pod it placed. It
// deletes nothing, so it saves nothing and has no score.
func provisioningMove(results pscheduling.Results) *Move {
	m := &Move{ID: uuid.New(), Facts: Facts{Priority: PriorityCost}}
	for _, nc := range results.NewNodeClaims {
		m.Actions = append(m.Actions, Action{Kind: AddNode, Launch: &Launch{NodeClaim: nc}})
	}
	placed := sets.New[types.UID]()
	for _, en := range results.ExistingNodes {
		placed.Insert(lo.Map(en.Pods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	}
	for _, nc := range results.NewNodeClaims {
		placed.Insert(lo.Map(nc.Pods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	}
	m.Actions = append(m.Actions, bindActions(results, placed)...)
	return m
}

// DeletingPods are the pods of the deleting nodes the provisioner's simulation finds room for (deletingPods), with the
// rooms of the moves in flight.
func (p *provisioningPlanner) DeletingPods(ctx context.Context, deleting state.StateNodes, recorder events.Recorder) ([]*corev1.Pod, error) {
	steps := p.executor.steps
	return deletingPods(ctx, steps.Clients, recorder, deleting, roomsInFlight(steps.Moves()))
}
