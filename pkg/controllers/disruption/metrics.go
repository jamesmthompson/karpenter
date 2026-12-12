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
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
)

// The disruption metrics are defined in package disruption/metrics, which the planner reports them through; these are
// the names they had here upstream.

const (
	decisionLabel             = disruptionmetrics.DecisionLabel
	ConsolidationTypeLabel    = disruptionmetrics.ConsolidationTypeLabel
	CandidatesIneligible      = disruptionmetrics.CandidatesIneligible
	policyLabel               = disruptionmetrics.PolicyLabel
	terminateFirstReasonLabel = disruptionmetrics.TerminateFirstReasonLabel
	conditionLabel            = disruptionmetrics.ConditionLabel
	imageIDLabel              = disruptionmetrics.ImageIDLabel
)

var (
	MultiNodeConsolidationType        = disruptionmetrics.MultiNodeConsolidationType
	SingleNodeConsolidationType       = disruptionmetrics.SingleNodeConsolidationType
	EmptyConsolidationType            = disruptionmetrics.EmptyConsolidationType
	ConsolidationType                 = disruptionmetrics.ConsolidationType
	DecisionDim                       = disruptionmetrics.DecisionDim
	ApprovalDim                       = disruptionmetrics.ApprovalDim
	Policy                            = disruptionmetrics.Policy
	TerminateFirstReasonDim           = disruptionmetrics.TerminateFirstReasonDim
	EvaluationDurationSeconds         = disruptionmetrics.EvaluationDurationSeconds
	DecisionsPerformedTotal           = disruptionmetrics.DecisionsPerformedTotal
	NodepoolDecisionsPerformed        = disruptionmetrics.NodepoolDecisionsPerformed
	TerminateFirstDecisionsTotal      = disruptionmetrics.TerminateFirstDecisionsTotal
	EligibleNodes                     = disruptionmetrics.EligibleNodes
	ConsolidationTimeoutsTotal        = disruptionmetrics.ConsolidationTimeoutsTotal
	FailedValidationsTotal            = disruptionmetrics.FailedValidationsTotal
	GenerationErrorsTotal             = disruptionmetrics.GenerationErrorsTotal
	NodePoolAllowedDisruptions        = disruptionmetrics.NodePoolAllowedDisruptions
	NodePoolNodesConsumingBudgets     = disruptionmetrics.NodePoolNodesConsumingBudgets
	DisruptionQueueFailuresTotal      = disruptionmetrics.DisruptionQueueFailuresTotal
	ConsolidationScoreHistogram       = disruptionmetrics.ConsolidationScoreHistogram
	ConsolidationMovesTotal           = disruptionmetrics.ConsolidationMovesTotal
	NodeClaimsUnhealthyDisruptedTotal = disruptionmetrics.NodeClaimsUnhealthyDisruptedTotal
	DriftBackoffsTotal                = disruptionmetrics.DriftBackoffsTotal
	RepairCondition                   = disruptionmetrics.RepairCondition
	ImageID                           = disruptionmetrics.ImageID
)
