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
//
// A method implements Method, states its Facts, and in Generate calls the Plan: Simulate and Add (Allows, Blocked and
// Errored where it needs them), building moves with Simulation.Move, Delete, Reboot or ReplaceFromTemplate. Search
// methods also use Each, OutOfTime, Resume, Covered and Takes. README.md has the
// whole contract and an example; the rest of the package serves the disruption controller, provisioning and tests.
package planner

import (
	"context"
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
	// Delay is how long a move waits from generation to its first check, holding its budget (emptiness and
	// consolidation; usually 0).
	Delay time.Duration
	// Search marks a method that shares the pass's time budget, resumes where it stopped, and skips generating
	// while nothing changed since it last found nothing (emptiness and consolidation).
	Search bool
	// Metric is the consolidation_type label: "empty", "single", "multi", "pair", or "" for any other method.
	Metric string
	// Checks are the method's own rules: each runs before the steps it names, and at planning if before step 1.
	Checks []Check
	// RecheckPrices judges the price rule of each move (CapLaunches, CapLaunchesPercent, LaunchCheaper) again before
	// step 1 at the prices then: the sources' and the launches' offerings, read afresh. The launches keep only what is
	// still within the rule; if nothing is, the move doesn't start. Without it, a cap is checked again on the launches
	// as planned, and a cheaper launch isn't judged again.
	RecheckPrices bool
}

// Method is a way of disrupting nodes: emptiness, a consolidation, drift, repair. It says which nodes are its
// candidates and generates moves for them; the framework does the rest.
type Method interface {
	Facts() Facts
	// ShouldDisrupt says whether a node is a candidate of this method, and if not, why. Planning publishes why
	// (Unconsolidatable or DisruptionBlocked); the sources check calls it again and publishes nothing.
	ShouldDisrupt(ctx context.Context, c *Candidate) (ok bool, why string)
	// Generate adds the method's moves to the plan.
	Generate(ctx context.Context, p *Plan, candidates []*Candidate) error
}

// Finisher is implemented by a method that records what became of its moves (drift's back-off).
type Finisher interface {
	Finished(ctx context.Context, m *Move, o Outcome)
}

// Reporter is implemented by a method that reports more about a source as its disruption is carried out (repair's
// per-condition metric): the steps call it where they count the source disrupted.
type Reporter interface {
	Disrupted(m *Move, c *Candidate)
}

// Outcome is what became of a move.
type Outcome string

const (
	// Completed: every source was removed, or rebooted.
	Completed Outcome = "completed"
	// LaunchFailed: before the drain started, a launch was deleted or wasn't initialized in time.
	LaunchFailed Outcome = "launch-failed"
	// Stopped: a check failed, and the move reopened its sources.
	Stopped Outcome = "stopped"
	// Failed: an error carrying out a step ended the move.
	Failed Outcome = "failed"
)
