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

// Package planner is a single actor that plans provisioning and consolidation together, as described in "Simple
// Abstractions for Provisioning and Consolidation".
//
// Every decision is a move (disruption.Move). A pass runs four stages:
//
//  1. Candidate identification finds the nodes that are good to delete.
//  2. Move generation turns candidates and pending pods into moves. The provisioner's simulation (ProvisioningCopy)
//     and the disruption methods, including the joint generator (disruption.Joint), produce moves.
//  3. Move optimization keeps the moves that pass the Balanced check and orders them (disruption.ExecutionOrder).
//  4. Execution (disruption.Executor) runs the moves in that order, evaluating each move's predicate before each of
//     its steps. A move that shares a node or pod with a move that started is deferred to the next pass.
//
// Two copies of the planner run with different priorities. The provisioning copy (ProvisioningCopy) runs in the
// provisioner's batch loop and executes each batch's provisioning move at once, as today. The consolidation copy is
// the disruption controller's pass, which runs every method's moves together, joint moves included: a joint move
// cancels an in-flight NodeClaim a provisioning move created, together with underutilized nodes. Both copies share one
// Executor, but only rechecked moves go through its admission: it keeps consolidation moves that touch the same nodes
// or pods, or need the same budget, from running at the same time. A provisioning move is not rechecked and runs at
// once, without admission, as today's provisioning does (Executor.run); consolidation moves see what it did through
// cluster state, which their checks read (the nominations and NodeClaims it made).
//
// See README.md in this directory for a map from the paper to the code.
package planner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/state/cost"
)

// Options configure the planner.
type Options struct {
	// MaxJointSources is the largest number of nodes a joint move deletes, its in-flight NodeClaim included.
	MaxJointSources int
	// JointReadyAllowance is how much later than an in-flight NodeClaim a joint move's new node may be ready: in
	// effect, how old an in-flight NodeClaim a joint move may cancel (the ready-no-later check).
	JointReadyAllowance time.Duration
	// ConsolidationTimeBudget bounds how long consolidation generation (emptiness, joint, multi-node and single-node
	// consolidation) takes in each consolidation pass, on the real clock. 0 means no bound.
	ConsolidationTimeBudget time.Duration
	// ParallelGeneration runs emptiness, joint, multi-node and single-node consolidation's generation at once, each
	// against the moves of the methods without a budget, instead of one after the other.
	ParallelGeneration bool
}

func DefaultOptions() Options {
	return Options{
		MaxJointSources:         8,
		JointReadyAllowance:     disruption.DefaultJointReadyAllowance,
		ConsolidationTimeBudget: disruption.DefaultGenerationBudget,
		ParallelGeneration:      true,
	}
}

// Environment variables that override Options. Each is read once, when the operator builds the planner.
const (
	EnvMaxJointSources     = "PLANNER_MAX_JOINT_SOURCES"
	EnvConsolidationBudget = "PLANNER_CONSOLIDATION_TIME_BUDGET"
	EnvJointReadyAllowance = "PLANNER_JOINT_READY_ALLOWANCE"
	EnvParallelGeneration  = "PLANNER_PARALLEL_GENERATION"
)

// OptionsFromEnv returns base with any option set in the environment replaced. Unset or empty variables keep base's
// value. The durations (PLANNER_CONSOLIDATION_TIME_BUDGET, PLANNER_JOINT_READY_ALLOWANCE) must be non-negative Go
// durations, PLANNER_PARALLEL_GENERATION a boolean, and PLANNER_MAX_JOINT_SOURCES an integer of at least 2 (an
// in-flight NodeClaim and a node). Any value that doesn't parse is an error.
func OptionsFromEnv(base Options) (Options, error) {
	return optionsFrom(base, os.LookupEnv)
}

func optionsFrom(base Options, lookup func(string) (string, bool)) (Options, error) {
	o := base
	var errs []error
	get := func(name string) (string, bool) {
		v, ok := lookup(name)
		return v, ok && v != ""
	}
	if v, ok := get(EnvConsolidationBudget); ok {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			errs = append(errs, fmt.Errorf("%s=%q: not a non-negative duration", EnvConsolidationBudget, v))
		} else {
			o.ConsolidationTimeBudget = d
		}
	}
	if v, ok := get(EnvJointReadyAllowance); ok {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			errs = append(errs, fmt.Errorf("%s=%q: not a non-negative duration", EnvJointReadyAllowance, v))
		} else {
			o.JointReadyAllowance = d
		}
	}
	if v, ok := get(EnvParallelGeneration); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s=%q: not a boolean", EnvParallelGeneration, v))
		} else {
			o.ParallelGeneration = b
		}
	}
	if v, ok := get(EnvMaxJointSources); ok {
		n, err := strconv.Atoi(v)
		if err != nil || n < 2 {
			errs = append(errs, fmt.Errorf("%s=%q: not an integer of at least 2", EnvMaxJointSources, v))
		} else {
			o.MaxJointSources = n
		}
	}
	if len(errs) > 0 {
		return base, errors.Join(errs...)
	}
	return o, nil
}

// LogValues returns the options as key-value pairs for a log line.
func (o Options) LogValues() []any {
	return []any{
		"max-joint-sources", o.MaxJointSources,
		"joint-ready-allowance", o.JointReadyAllowance.String(),
		"consolidation-time-budget", o.ConsolidationTimeBudget.String(),
		"parallel-generation", o.ParallelGeneration,
	}
}

// Planner holds what both copies share: the components they read from and write through, and the executor.
type Planner struct {
	clock         clock.Clock
	kubeClient    client.Client
	cluster       *state.Cluster
	provisioner   *provisioning.Provisioner
	cloudProvider cloudprovider.CloudProvider
	recorder      events.Recorder
	queue         *disruption.Queue
	clusterCost   *cost.ClusterCost
	opts          Options

	executor     *disruption.Executor
	provisioning *ProvisioningCopy
}

func New(clk clock.Clock, kubeClient client.Client, cluster *state.Cluster, provisioner *provisioning.Provisioner,
	cloudProvider cloudprovider.CloudProvider, recorder events.Recorder, queue *disruption.Queue, clusterCost *cost.ClusterCost, opts Options,
) *Planner {
	p := &Planner{
		clock:         clk,
		kubeClient:    kubeClient,
		cluster:       cluster,
		provisioner:   provisioner,
		cloudProvider: cloudProvider,
		recorder:      recorder,
		queue:         queue,
		clusterCost:   clusterCost,
		opts:          opts,
		executor:      disruption.NewExecutor(disruption.NewChecks(clk, cluster, kubeClient, provisioner, cloudProvider, recorder, queue, clusterCost)),
	}
	p.provisioning = &ProvisioningCopy{planner: p}
	return p
}

// Provisioning is the copy that runs in the provisioner's loop.
func (p *Planner) Provisioning() *ProvisioningCopy { return p.provisioning }

// Execute runs moves on the executor shared with the disruption controller, which scores and orders them.
func (p *Planner) Execute(ctx context.Context, moves []*disruption.Move, earlier ...disruption.Footprint) disruption.Outcome {
	return p.executor.Execute(ctx, moves, earlier...)
}

// Install wires the planner into the provisioner and returns the options to build the disruption controller with, so
// that it shares the planner's executor. methods replace the default methods (disruption.NewMethods, with the joint
// generator configured from the planner's options) when given.
func (p *Planner) Install(ctx context.Context, methods ...disruption.Method) []option.Function[disruption.ControllerOptions] {
	p.provisioner.SetPlanner(p.provisioning)
	if len(methods) == 0 {
		methods = disruption.NewMethods(ctx, p.clock, p.cluster, p.kubeClient, p.provisioner, p.cloudProvider, p.recorder, p.queue, p.clusterCost,
			disruption.WithMaxJointSources(p.opts.MaxJointSources), disruption.WithJointReadyAllowance(p.opts.JointReadyAllowance))
	}
	return []option.Function[disruption.ControllerOptions]{disruption.WithExecutor(p.executor), disruption.WithMethods(methods...),
		disruption.WithGenerationBudget(p.opts.ConsolidationTimeBudget, clock.RealClock{}), disruption.WithParallelGeneration(p.opts.ParallelGeneration)}
}
