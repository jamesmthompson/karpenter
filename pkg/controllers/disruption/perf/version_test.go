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
	"strings"
	"time"

	"github.com/samber/lo"

	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
)

const versionName = "scoped"

// timedMethod times a method's Generate, and wraps every check of every move it generates to time it by name and step.
type timedMethod struct {
	disruption.Method
	st *stats
}

func (t *timedMethod) Generate(ctx context.Context, budgets map[string]int, candidates ...*disruption.Candidate) ([]*disruption.Move, error) {
	name := strings.TrimPrefix(fmt.Sprintf("%T", t.Method), "*disruption.")
	start := time.Now()
	moves, err := t.Method.Generate(ctx, budgets, candidates...)
	t.st.add("generate/"+name, time.Since(start))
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

func newDisruptionPass(w *world, st *stats) func(context.Context) error {
	pl := planner.New(w.env.Clock, w.c, w.cluster, w.prov, w.cp, w.recorder, w.queue, w.clusterCost, planner.DefaultOptions())
	methods := disruption.NewMethods(w.ctx, w.env.Clock, w.cluster, w.c, w.prov, w.cp, w.recorder, w.queue, w.clusterCost, disruption.WithDelay(0))
	methods = lo.Map(methods, func(m disruption.Method, _ int) disruption.Method { return &timedMethod{Method: m, st: st} })
	ctrl := disruption.NewController(w.ctx, w.env.Clock, w.c, w.prov, w.cp, w.recorder, w.cluster, w.queue, w.clusterCost, pl.Install(w.ctx, methods...)...)
	return func(ctx context.Context) error {
		disruption.ResetCounters()
		_, err := ctrl.Reconcile(ctx)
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
