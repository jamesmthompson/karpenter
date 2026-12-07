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
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
)

// ProvisioningCopy is the copy of the planner that runs in the provisioner's batch loop. It implements
// provisioning.Planner, and it is the generator of provisioning moves (disruption.Generator). For each batch it builds
// the provisioning move from the provisioner's simulation and executes it at once, so pending pods wait exactly as
// long as they do today.
type ProvisioningCopy struct {
	planner *Planner
}

// PlanProvisioning runs one pass of the provisioning copy: it records the batch's pods that can't be placed, and
// executes the provisioning move, which records the simulation's decisions and creates its NodeClaims.
func (c *ProvisioningCopy) PlanProvisioning(ctx context.Context, results pscheduling.Results) error {
	p := c.planner
	m := c.Move(results)
	m.CreatedAt = p.clock.Now()
	p.provisioner.RecordDecisions(ctx, pscheduling.Results{PodErrors: results.PodErrors})
	outcome := p.Execute(ctx, []*disruption.Move{m})
	if len(outcome.Failed) > 0 {
		return fmt.Errorf("executing the provisioning move, %w", errors.Join(lo.Values(outcome.Failed)...))
	}
	return nil
}

// Move turns the provisioner's simulation of a batch into a move: add the new NodeClaims, and bind each pod it placed.
// It deletes nothing, so it saves nothing and has no score. It is not rechecked: provisioning acts on its simulation
// at once, as today.
func (c *ProvisioningCopy) Move(results pscheduling.Results) *disruption.Move {
	m := disruption.NewMove(c, []disruption.Check{disruption.NotRechecked("provisioning acts on its simulation at once, as today")},
		nil, lo.Map(results.NewNodeClaims, func(nc *pscheduling.NodeClaim, _ int) *disruption.Replacement {
			return &disruption.Replacement{NodeClaim: nc}
		}), results)
	m.Actions = append(m.Actions, disruption.BindActions(results, func(*corev1.Pod) bool { return true })...)
	return m
}

// Reason is empty: a provisioning move deletes nothing, so it is budgeted against no disruption reason.
func (c *ProvisioningCopy) Reason() v1.DisruptionReason { return "" }

// BudgetReason is empty: a provisioning move deletes nothing, so it counts against no budget.
func (c *ProvisioningCopy) BudgetReason() v1.DisruptionReason { return "" }

// Class is empty: a provisioning move has no sources to check.
func (c *ProvisioningCopy) Class() string { return "" }

// ConsolidationType is empty: a provisioning move isn't consolidation.
func (c *ProvisioningCopy) ConsolidationType() string { return "" }

// Priority is the cost bit: provisioning places pending pods at the lowest cost.
func (c *ProvisioningCopy) Priority() disruption.Priority { return disruption.PriorityCost }

// Delay is 0: a provisioning move runs as soon as the batch closes.
func (c *ProvisioningCopy) Delay() time.Duration { return 0 }
