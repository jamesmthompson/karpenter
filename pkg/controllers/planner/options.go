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
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

// DefaultTimeBudget is how long the Search methods may generate in each pass, together.
const DefaultTimeBudget = 30 * time.Second

// Options configure the planner.
type Options struct {
	// ConsolidationTimeBudget bounds how long the Search methods generate in each pass, together, on the real clock.
	// 0 means no bound.
	ConsolidationTimeBudget time.Duration
	// ParallelGeneration runs the second round's methods at once, each against the first round's moves, instead of
	// one after the other.
	ParallelGeneration bool
}

func DefaultOptions() Options {
	return Options{ConsolidationTimeBudget: DefaultTimeBudget, ParallelGeneration: true}
}

// Environment variables that override Options. Each is read once, when the operator builds the planner.
const (
	EnvConsolidationBudget = "PLANNER_CONSOLIDATION_TIME_BUDGET"
	EnvParallelGeneration  = "PLANNER_PARALLEL_GENERATION"
)

// OptionsFromEnv returns base with any option set in the environment replaced. Unset or empty variables keep base's
// value. PLANNER_CONSOLIDATION_TIME_BUDGET must be a non-negative Go duration and PLANNER_PARALLEL_GENERATION a
// boolean. Any value that doesn't parse is an error, and base is returned with it.
func OptionsFromEnv(base Options) (Options, error) {
	o := base
	var errs []error
	get := func(name string) (string, bool) {
		v, ok := os.LookupEnv(name)
		return v, ok && v != ""
	}
	if v, ok := get(EnvConsolidationBudget); ok {
		if d, err := time.ParseDuration(v); err != nil || d < 0 {
			errs = append(errs, fmt.Errorf("%s=%q: not a non-negative duration", EnvConsolidationBudget, v))
		} else {
			o.ConsolidationTimeBudget = d
		}
	}
	if v, ok := get(EnvParallelGeneration); ok {
		if b, err := strconv.ParseBool(v); err != nil {
			errs = append(errs, fmt.Errorf("%s=%q: not a boolean", EnvParallelGeneration, v))
		} else {
			o.ParallelGeneration = b
		}
	}
	if len(errs) > 0 {
		return base, errors.Join(errs...)
	}
	return o, nil
}

// LogValues are the options as key-value pairs for a log line.
func (o Options) LogValues() []any {
	return []any{"consolidation-time-budget", o.ConsolidationTimeBudget.String(), "parallel-generation", o.ParallelGeneration}
}
