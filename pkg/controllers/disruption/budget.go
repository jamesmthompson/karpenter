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
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"k8s.io/utils/clock"
)

// DefaultGenerationBudget is how long consolidation generation may take in one pass, by default.
const DefaultGenerationBudget = 30 * time.Second

// generationBudget is one pass's time budget for consolidation generation: emptiness, joint, multi-node and
// single-node consolidation (budgeted). The controller starts it before the first of them generates; a method that
// finds it spent stops where it is and reports that (stop). Generation is read from the context, so a method called
// outside a pass (tests, the benchmark's direct calls) has no budget.
type generationBudget struct {
	clock    clock.PassiveClock
	deadline time.Time

	mu sync.Mutex
	// stoppedIn are the methods (ConsolidationType) the budget stopped partway, in the order they stopped.
	stoppedIn []string
}

type generationBudgetKey struct{}

func withGenerationBudget(ctx context.Context, b *generationBudget) context.Context {
	return context.WithValue(ctx, generationBudgetKey{}, b)
}

func budgetOf(ctx context.Context) *generationBudget {
	b, _ := ctx.Value(generationBudgetKey{}).(*generationBudget)
	return b
}

// outOfTime reports whether the pass's generation budget is spent. With no budget it never is.
func outOfTime(ctx context.Context) bool {
	b := budgetOf(ctx)
	return b != nil && !b.clock.Now().Before(b.deadline)
}

// stop records that the budget stopped method partway, in the generation outcome and in ConsolidationTimeoutsTotal:
// the pass's budget is the only limit on how long a method generates.
func stop(ctx context.Context, method Generator) {
	b := budgetOf(ctx)
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stoppedIn = append(b.stoppedIn, method.ConsolidationType())
	countf("generation-stopped-in/%s", method.ConsolidationType())
	ConsolidationTimeoutsTotal.Inc(map[string]string{ConsolidationTypeLabel: method.ConsolidationType()})
}

// simulationContext is ctx with the budget's deadline when the budget runs on real time, so that a simulation in
// progress stops when the budget runs out. On any other clock (tests) a simulation runs to its end, and the method
// checks outOfTime between simulations.
func simulationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if b := budgetOf(ctx); b != nil {
		if _, real := b.clock.(clock.RealClock); real {
			return context.WithDeadline(ctx, b.deadline)
		}
	}
	return ctx, func() {}
}

// GenerationOutcome is what a pass's consolidation generation did with its time budget.
type GenerationOutcome struct {
	// BudgetHit is whether the budget ran out before every budgeted method finished.
	BudgetHit bool
	// StoppedIn are the methods (ConsolidationType) the budget stopped partway; they resume where they stopped in the
	// next pass.
	StoppedIn []string
	// NotReached are the methods the budget ran out before; they generate right after emptiness in the next pass.
	NotReached []string
}

// WithGenerationBudget replaces how long consolidation generation may take in one pass (DefaultGenerationBudget), and
// the clock it is measured on (the real clock). Tests give a fake clock so that the budget is deterministic.
func WithGenerationBudget(d time.Duration, clk clock.PassiveClock) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) {
		o.generationBudget, o.generationClock = &d, clk
	}
}
