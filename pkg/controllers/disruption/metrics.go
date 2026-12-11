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
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
)

// The disruption metrics are defined in the planner (planner/report.go), which reports them for the moves it
// executes; upstream's disruption path reports the same metrics through these names while both exist.

const (
	decisionLabel             = planner.DecisionLabel
	ConsolidationTypeLabel    = planner.ConsolidationTypeLabel
	CandidatesIneligible      = planner.CandidatesIneligible
	policyLabel               = planner.PolicyLabel
	terminateFirstReasonLabel = planner.TerminateFirstReasonLabel
	conditionLabel            = planner.ConditionLabel
	imageIDLabel              = planner.ImageIDLabel
)

var (
	MultiNodeConsolidationType        = planner.MultiNodeConsolidationType
	SingleNodeConsolidationType       = planner.SingleNodeConsolidationType
	EmptyConsolidationType            = planner.EmptyConsolidationType
	ConsolidationType                 = planner.ConsolidationType
	DecisionDim                       = planner.DecisionDim
	ApprovalDim                       = planner.ApprovalDim
	Policy                            = planner.Policy
	TerminateFirstReasonDim           = planner.TerminateFirstReasonDim
	EvaluationDurationSeconds         = planner.EvaluationDurationSeconds
	DecisionsPerformedTotal           = planner.DecisionsPerformedTotal
	NodepoolDecisionsPerformed        = planner.NodepoolDecisionsPerformed
	TerminateFirstDecisionsTotal      = planner.TerminateFirstDecisionsTotal
	EligibleNodes                     = planner.EligibleNodes
	ConsolidationTimeoutsTotal        = planner.ConsolidationTimeoutsTotal
	FailedValidationsTotal            = planner.FailedValidationsTotal
	GenerationErrorsTotal             = planner.GenerationErrorsTotal
	NodePoolAllowedDisruptions        = planner.NodePoolAllowedDisruptions
	NodePoolNodesConsumingBudgets     = planner.NodePoolNodesConsumingBudgets
	DisruptionQueueFailuresTotal      = planner.DisruptionQueueFailuresTotal
	ConsolidationScoreHistogram       = planner.ConsolidationScoreHistogram
	ConsolidationMovesTotal           = planner.ConsolidationMovesTotal
	NodeClaimsUnhealthyDisruptedTotal = planner.NodeClaimsUnhealthyDisruptedTotal
	DriftBackoffsTotal                = planner.DriftBackoffsTotal
	RepairCondition                   = planner.RepairCondition
	ImageID                           = planner.ImageID
)
