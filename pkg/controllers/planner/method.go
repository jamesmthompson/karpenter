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

// Package planner is the framework disruption methods and provisioning plan through. A method finds candidates and
// generates moves; the framework checks, ranks, executes and undoes them, and holds every rule that applies to all
// moves. Nothing in this package names a method.
package planner

import (
	"time"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// Class is how a method's candidates may be blocked by their pods, and how their drain is bounded.
type Class string

const (
	// Graceful: no pod blocks the node (no active do-not-disrupt, no PDB allowing 0 disruptions), and the drain has
	// no deadline. Emptiness and consolidation.
	Graceful Class = "graceful"
	// Eventual: blocked pods are allowed if the NodeClaim has a terminationGracePeriod, which bounds the drain. Drift
	// and static drift.
	Eventual Class = "eventual"
	// Repair: blocked pods are allowed with the repair policy's drain bound. Repair and legacy repair.
	Repair Class = "repair"
)

// Facts are what every move of a method shares. A method states them once; the framework reads them for budgets,
// ranking, delays, events, metrics and the checks a move runs.
type Facts struct {
	// Reason labels events and metrics and is the NodeClaims' DisruptionReason condition.
	Reason v1.DisruptionReason
	// BudgetReason is whose NodePool budgets the method's moves count against; "" means Reason.
	BudgetReason v1.DisruptionReason
	// Class is the candidate class of the method's sources.
	Class Class
	// Priority is the method's bits in the ranking (order.go).
	Priority Priority
	// Delay is how long a move waits from generation to its first check, holding its budget.
	Delay time.Duration
	// Search marks a method that shares the pass's time budget, resumes where it stopped, and skips generating
	// while nothing changed since it last found nothing.
	Search bool
	// Metric is the consolidation_type label: "empty", "single", "multi", "pair" or "".
	Metric string
	// Checks are the checks of the method's reason, run at planning and before the steps they name.
	Checks []Check
}

// Budget is the reason whose NodePool budgets the moves count against.
func (f Facts) Budget() v1.DisruptionReason {
	if f.BudgetReason != "" {
		return f.BudgetReason
	}
	return f.Reason
}
