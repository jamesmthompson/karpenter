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
	"context"
	"slices"
	"time"

	"github.com/samber/lo"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
)

// GetCandidates is upstream's signature for Reader.Candidates with a planning reader, for the specs written against
// it.
func GetCandidates(ctx context.Context, cluster *state.Cluster, kubeClient client.Client, recorder events.Recorder, clk clock.Clock,
	cloudProvider cloudprovider.CloudProvider, shouldDisrupt CandidateFilter, disruptionClass string, queue *Queue,
) ([]*Candidate, error) {
	return NewChecks(clk, cluster, kubeClient, nil, cloudProvider, recorder, queue, nil).planningReader().Candidates(ctx, disruptionClass, shouldDisrupt)
}

// NewHandBuiltMove builds a move's actions as NewMove does, with predicate as its checks instead of the ones its
// actions require: specs that build moves by hand choose their checks. The executor refuses such a move if it lacks
// a check its actions require.
func NewHandBuiltMove(gen Generator, predicate []Check, sources []*Candidate, launches []*Replacement, results pscheduling.Results) *Move {
	m := newMove(gen, sources, launches, results)
	m.Predicate = requireChecks(predicate)
	return m
}

// Admit is Executor.admit, for specs of admission alone. Await marks m as awaiting admission, as ordering a round
// does; Awaiting reports whether it still is. Release is Executor.release.
func (e *Executor) Admit(ctx context.Context, m *Move) error { return e.admit(ctx, m) }
func (e *Executor) Await(m *Move) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.awaiting[m] = true
}
func (e *Executor) Awaiting(m *Move) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.awaiting[m]
}
func (e *Executor) Release(m *Move) { e.release(m) }

// LimitsUsage is the usage of pool that the executor's limits checks judge (launchesWithinLimits).
func (e *Executor) LimitsUsage(pool string) corev1.ResourceList {
	usage, _ := e.reader().poolUsage(pool)
	return usage
}

// RequiredChecks are the names of the checks a move's actions require.
func RequiredChecks(m *Move) []string { return requiredChecks(m) }

// MissingChecks are the checks m's actions require that its predicate lacks.
func MissingChecks(m *Move) []string { return missingChecks(m) }

// BuildDisruptionBudgetMapping is upstream's signature for Reader.PlanningBudgets, for the specs written against it.
func BuildDisruptionBudgetMapping(ctx context.Context, cluster *state.Cluster, clk clock.Clock, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, recorder events.Recorder, reason v1.DisruptionReason) (map[string]int, error) {
	return NewChecks(clk, cluster, kubeClient, nil, cloudProvider, recorder, nil, nil).planningReader().PlanningBudgets(ctx, reason)
}

// NodePoolStats recounts every node of cluster state towards its NodePool's disruption budgets (state.CountBudgets).
func NodePoolStats(cluster *state.Cluster, reason v1.DisruptionReason) (numNodes, disrupting map[string]int) {
	counts := state.CountBudgets(slices.Values(cluster.ListNodes()))
	return lo.MapValues(counts, func(c state.BudgetCount, _ string) int { return c.Nodes }),
		lo.MapValues(counts, func(c state.BudgetCount, _ string) int { return c.DisruptingFor(reason) })
}

// WithSpentGenerationBudget is ctx with a pass's generation budget that is already spent, for specs that call a
// method's Generate directly.
func WithSpentGenerationBudget(ctx context.Context) context.Context {
	return withGenerationBudget(ctx, &generationBudget{clock: clock.RealClock{}, deadline: time.Time{}})
}

// SimulateScheduling is Reader.Simulate through a planning reader built from the given clients, for the specs written
// against upstream's signature.
func SimulateScheduling(ctx context.Context, kubeClient client.Client, cluster *state.Cluster, provisioner *provisioning.Provisioner, clk clock.Clock, recorder events.Recorder,
	schedulerOpts []pscheduling.Options, simulationOpts SimulationOptions, candidates ...*Candidate) (pscheduling.Results, error) {
	r := NewChecks(clk, cluster, kubeClient, provisioner, provisioner.CloudProvider(), recorder, nil, nil).planningReader()
	return r.Simulate(ctx, nil, schedulerOpts, simulationOpts, candidates...)
}

// MoveFor is the move in the queue that has the source with providerID, or nil.
func (q *Queue) MoveFor(providerID string) *Move {
	q.RLock()
	defer q.RUnlock()
	return q.ProviderIDToMove[providerID]
}

// WaitsOnDrain reports whether the move's replacements are initialized: the move is waiting for its drain, or for
// MinDrainTime after closing its sources, not for its replacements.
func (m *Move) WaitsOnDrain() bool {
	return lo.EveryBy(m.Launches(), func(r *Replacement) bool { return r.Initialized })
}

// DrainStarted reports whether the move's step 2 has started.
func (m *Move) DrainStarted() bool { return !m.progress.drainStart.IsZero() }

// ActiveSources are the sources the move still owns: it hasn't deleted them or given them back.
func (m *Move) ActiveSources() []*Candidate { return m.activeSources() }

// ForgetPlacementRecord drops the move's placement record, so that its next destinations check simulates.
func (m *Move) ForgetPlacementRecord() { m.setPlacementRecord(nil) }

// SetKubeClient replaces the client the queue writes with, so that a spec can make its writes fail.
func (q *Queue) SetKubeClient(c client.Client) { q.kubeClient = c }
