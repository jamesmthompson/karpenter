//go:build test_performance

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

package perf_test

// The scoped-invalidation branch's side of the benchmark: the disruption controller built through the planner as
// newController in pkg/controllers/disruption/validation_test.go builds it, with the 15s wait set to 0 (WithDelay(0)).
// The pass also reports the disruption package's counters (disruption.Counters): check runs and reuses, the view's
// recomputes, and invalidations by key kind.

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strings"
	"time"

	"github.com/samber/lo"

	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
)

const versionName = "scoped"

// timedMethod times a method's Generate, and wraps every check of every move it generates to time it by name and step.
// It also records when each Generate ended (phases), so the pass's wall time splits into generation and execution.
type timedMethod struct {
	disruption.Method
	st     *stats
	phases *phases
}

// phases records when the pass started and when the last Generate returned. The time between one Generate's end (or
// the pass's start) and the next Generate's start is the controller's candidate listing and budget mapping for the
// methods in between ("before/<method>").
type phases struct {
	start, lastEnd time.Time
}

func (t *timedMethod) Generate(ctx context.Context, budgets map[string]int, candidates ...*disruption.Candidate) ([]*disruption.Move, error) {
	name := strings.TrimPrefix(fmt.Sprintf("%T", t.Method), "*disruption.")
	start := time.Now()
	t.st.add("before/"+name, start.Sub(t.phases.lastEnd))
	moves, err := t.Method.Generate(ctx, budgets, candidates...)
	t.phases.lastEnd = time.Now()
	t.st.add("generate/"+name, t.phases.lastEnd.Sub(start))
	t.st.count("moves/"+name, len(moves))
	for _, m := range moves {
		for i := range m.Predicate {
			c := &m.Predicate[i]
			if c.Run == nil {
				continue
			}
			inner, check := c.Run, c.Name
			c.Run = func(ctx context.Context, s *disruption.Snapshot, m *disruption.Move, step disruption.Step) error {
				start := time.Now()
				err := inner(ctx, s, m, step)
				t.st.add(fmt.Sprintf("check/%s/%s", check, step), time.Since(start))
				return err
			}
		}
	}
	return moves, err
}

// passPlanner is the planner of the disruption pass, whose provisioning copy the batch during the pass runs
// through (duringPass).
var passPlanner *planner.Planner

// plannerOptions are the planner's defaults, with the PLANNER_* environment variables applied (planner.OptionsFromEnv).
func plannerOptions() planner.Options {
	return lo.Must(planner.OptionsFromEnv(planner.DefaultOptions()))
}

func newDisruptionPass(w *world, st *stats) func(context.Context) error {
	pl := planner.New(w.env.Clock, w.c, w.cluster, w.prov, w.cp, w.recorder, w.queue, w.clusterCost, plannerOptions())
	passPlanner = pl
	methods := disruption.NewMethods(w.ctx, w.env.Clock, w.cluster, w.c, w.prov, w.cp, w.recorder, w.queue, w.clusterCost, disruption.WithDelay(0))
	ph := &phases{}
	methods = lo.Map(methods, func(m disruption.Method, _ int) disruption.Method { return &timedMethod{Method: m, st: st, phases: ph} })
	ctrl := disruption.NewController(w.ctx, w.env.Clock, w.c, w.prov, w.cp, w.recorder, w.cluster, w.queue, w.clusterCost, pl.Install(w.ctx, methods...)...)
	return func(ctx context.Context) error {
		disruption.ResetCounters()
		// PERF_MUTEXPROFILE=<file> writes a mutex profile of the pass: where contended locks were held.
		if f := os.Getenv("PERF_MUTEXPROFILE"); f != "" {
			runtime.SetMutexProfileFraction(1)
			defer func() {
				runtime.SetMutexProfileFraction(0)
				out := lo.Must(os.Create(f))
				defer out.Close()
				lo.Must0(pprof.Lookup("mutex").WriteTo(out, 0))
			}()
		}
		ph.start = time.Now()
		ph.lastEnd = ph.start
		_, err := ctrl.Reconcile(ctx)
		end := time.Now()
		if g := ctrl.LastGeneration(); g.BudgetHit {
			st.count("generation-budget-hit", 1)
			for _, m := range g.StoppedIn {
				st.count("generation-stopped-in/"+m, 1)
			}
			for _, m := range g.NotReached {
				st.count("generation-not-reached/"+m, 1)
			}
		}
		st.add("phase/generate", ph.lastEnd.Sub(ph.start))
		st.add("phase/execute", end.Sub(ph.lastEnd))
		st.count("moves-in-queue", len(w.queue.GetMoves()))
		for name, n := range disruption.Counters() {
			st.count(name, int(n))
		}
		return err
	}
}

// newProvisioningBatch runs what Provisioner.Reconcile runs after the batcher closes a batch: the simulation, then the
// provisioning copy, which executes the provisioning move.
func newProvisioningBatch(w *world, st *stats) func(context.Context) error {
	pl := planner.New(w.env.Clock, w.c, w.cluster, w.prov, w.cp, w.recorder, w.queue, w.clusterCost, planner.DefaultOptions())
	pl.Install(w.ctx)
	return func(ctx context.Context) error {
		ctx = injection.WithControllerName(ctx, "provisioner")
		start := time.Now()
		results, err := w.prov.Simulate(ctx)
		st.add("simulate", time.Since(start))
		if err != nil {
			return err
		}
		st.count("new-nodeclaims-planned", len(results.NewNodeClaims))
		start = time.Now()
		err = pl.Provisioning().PlanProvisioning(ctx, results)
		st.add("act", time.Since(start))
		return err
	}
}

// duringPass is the provisioning batch the harness runs while a disruption pass runs (PERF_PROVISION=1): the
// simulation and the provisioning copy of the pass's planner, which executes the provisioning move.
func duringPass(w *world, _ *stats) func(context.Context) error {
	return func(ctx context.Context) error {
		ctx = injection.WithControllerName(ctx, "provisioner")
		results, err := w.prov.Simulate(ctx)
		if err != nil {
			return err
		}
		return passPlanner.Provisioning().PlanProvisioning(ctx, results)
	}
}
