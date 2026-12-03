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
// The pass also reports the disruption package's counters (disruption.Counters): check runs and
// recomputes, and invalidations by key kind.

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/option"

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

func (t *timedMethod) Generate(ctx context.Context, budgets disruption.BudgetsLeft, candidates ...*disruption.Candidate) ([]*disruption.Move, error) {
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
			c.Run = func(ctx context.Context, s *disruption.Reader, m *disruption.Move, step disruption.Step) error {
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
	// The timeline (PERF_TIMELINE) keeps the real 15s delay; a single pass measures compute only.
	var methodOpts []option.Function[disruption.MethodOptions]
	if os.Getenv("PERF_TIMELINE") == "" {
		methodOpts = append(methodOpts, disruption.WithDelay(0))
	}
	methods := disruption.NewMethods(w.ctx, w.env.Clock, w.cluster, w.c, w.prov, w.cp, w.recorder, w.queue, w.clusterCost, methodOpts...)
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
		if os.Getenv("PERF_REEVAL_PROBE") == "1" {
			reevaluationProbe(ctx, w, st)
		}
		// PERF_CPUPROFILE_FIRST=<file> writes a CPU profile of the pass until the first node is marked for deletion
		// (or 10s).
		if f := os.Getenv("PERF_CPUPROFILE_FIRST"); f != "" {
			out := lo.Must(os.Create(f))
			lo.Must0(pprof.StartCPUProfile(out))
			go func() {
				defer out.Close()
				defer pprof.StopCPUProfile()
				for start := time.Now(); time.Since(start) < 10*time.Second; time.Sleep(5 * time.Millisecond) {
					for n := range w.cluster.Nodes() {
						if n.MarkedForDeletion() {
							return
						}
					}
				}
			}()
		}
		ph.start = time.Now()
		ph.lastEnd = ph.start
		res, err := ctrl.Reconcile(ctx)
		w.requeueAfter = res.RequeueAfter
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

// reevaluationProbe times, before the pass (PERF_REEVAL_PROBE=1), the reads a re-evaluation of recorded placement
// conditions makes, each the median of 21 runs: one pass over every node without copying, reading what room, deletion
// and labels need; the pending pods; the bound pods with required anti-affinity, each term matched against 60 pods'
// labels; the records of 20 nodes; the pods of 5 label selectors; one NodePool's instance types; and, for comparison,
// the list of every node's record a simulation takes.
func reevaluationProbe(ctx context.Context, w *world, st *stats) {
	median := func(name string, f func()) {
		var ds []time.Duration
		for i := 0; i < 21; i++ {
			start := time.Now()
			f()
			ds = append(ds, time.Since(start))
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		st.add("probe/"+name, ds[len(ds)/2])
	}
	var keys []string
	for n := range w.cluster.Nodes() {
		if len(keys) < 20 {
			keys = append(keys, n.ProviderID())
		}
	}
	median("nodes-pass", func() {
		ok := 0
		for n := range w.cluster.Nodes() {
			if !n.MarkedForDeletion() && len(n.Available()) > 0 && n.Labels()[corev1.LabelTopologyZone] != "" {
				ok++
			}
		}
	})
	median("pending-pods", func() { lo.Must(w.prov.GetPendingPods(ctx)) })
	var sample []map[string]string
	pods := &corev1.PodList{}
	lo.Must0(w.c.List(ctx, pods, client.InNamespace("default"), client.Limit(60)))
	for i := range pods.Items {
		if len(sample) < 60 {
			sample = append(sample, pods.Items[i].Labels)
		}
	}
	median("anti-affinity-pods", func() {
		w.cluster.ForPodsWithAntiAffinity(func(p *corev1.Pod, _ *corev1.Node) bool {
			if p.Spec.Affinity == nil || p.Spec.Affinity.PodAntiAffinity == nil {
				return true
			}
			for _, t := range p.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
				sel := lo.Must(metav1.LabelSelectorAsSelector(t.LabelSelector))
				for _, l := range sample {
					sel.Matches(labels.Set(l))
				}
			}
			return true
		})
	})
	median("read-20-nodes", func() {
		for _, k := range keys {
			w.cluster.Node(k)
		}
	})
	median("pods-of-5-selectors", func() {
		for i := 0; i < 5; i++ {
			lo.Must0(w.c.List(ctx, &corev1.PodList{}, client.InNamespace("default"), client.MatchingLabels{"app": fmt.Sprintf("app-%d", i)}))
		}
	})
	median("instance-types", func() {
		lo.Must(w.cp.GetInstanceTypes(ctx, w.nodePool("np-on-demand", "on-demand")))
	})
	median("list-all-nodes", func() { w.cluster.ListNodes() })
}
