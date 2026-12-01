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
	"fmt"
	"math"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/serrors"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/utils/pretty"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	"sigs.k8s.io/karpenter/pkg/utils/pod"
)

const (
	GracefulDisruptionClass = metrics.TerminationModeGraceful // graceful disruption always respects blocking pod PDBs and the do-not-disrupt annotation
	EventualDisruptionClass = metrics.TerminationModeEventual // eventual disruption is bounded by a NodePool's TerminationGracePeriod, regardless of blocking pod PDBs and the do-not-disrupt annotation
	// RepairDisruptionClass is voluntary node repair. Like graceful, it drains and honors PDBs; unlike graceful, it
	// ignores the Node-level do-not-disrupt annotation and honors the separate do-not-repair veto. Pod-level
	// do-not-disrupt and PDB blockers are honored until a configured repair drain bound expires; 0 skips the drain.
	RepairDisruptionClass = "repair"
)

// MethodOptions configure the consolidation methods and the joint generator.
type MethodOptions struct {
	delay           *time.Duration
	jointTimeBudget *time.Duration
	maxJointSources *int
	// jointReadyAllowance is the joint moves' ready-no-later allowance.
	jointReadyAllowance *time.Duration
}

// DefaultJointReadyAllowance is how much later than an in-flight NodeClaim a joint move's new node may be ready, by
// default (WithJointReadyAllowance).
const DefaultJointReadyAllowance = 5 * time.Second

// WithJointReadyAllowance replaces how much later than an in-flight NodeClaim a joint move's new node may be ready
// (DefaultJointReadyAllowance): in effect, how old an in-flight NodeClaim a joint move may cancel.
func WithJointReadyAllowance(d time.Duration) option.Function[MethodOptions] {
	return func(o *MethodOptions) {
		o.jointReadyAllowance = &d
	}
}

// WithDelay replaces how long a consolidation method's moves wait before they are first checked (15 seconds).
func WithDelay(d time.Duration) option.Function[MethodOptions] {
	return func(o *MethodOptions) {
		o.delay = &d
	}
}

// WithJointSearch replaces how long the joint generator searches in each pass (2 seconds), and the most nodes a joint
// move deletes, its in-flight NodeClaim included (8).
func WithJointSearch(timeBudget time.Duration, maxSources int) option.Function[MethodOptions] {
	return func(o *MethodOptions) {
		o.jointTimeBudget, o.maxJointSources = &timeBudget, &maxSources
	}
}

// moveDelay is how long a consolidation method's moves wait before they are first checked.
func moveDelay(opts ...option.Function[MethodOptions]) time.Duration {
	return lo.FromPtrOr(option.Resolve(opts...).delay, consolidationDelay)
}

// Method is a disruption method: a move generator the disruption controller runs. The controller lists the
// candidates ShouldDisrupt accepts, with the method's class, builds the disruption budgets for its reason, and asks
// Generate for moves. Each move refers back to the method for its reason, class, labels, priority and delay, and
// carries its own actions and predicate.
type Method interface {
	Generator
	ShouldDisrupt(context.Context, *Candidate) bool
	Generate(context.Context, map[string]int, ...*Candidate) ([]*Move, error)
}

type CandidateFilter func(context.Context, *Candidate) bool

// Candidate is a state.StateNode that we are considering for disruption along with extra information to be used in
// making that determination
type Candidate struct {
	*state.StateNode
	instanceType      *cloudprovider.InstanceType
	NodePool          *v1.NodePool
	zone              string
	capacityType      string
	DisruptionCost    float64
	reschedulablePods []*corev1.Pod
	hasPodBlockers    bool

	// Price is this candidate's hourly price from the NodeClaimPriceProvider, or 0 if it's unknown.
	// Precomputed at creation to avoid repeated offering lookups.
	Price float64
	// RescheduleDisruptionCost is 1.0 (base) + sum of positive pod eviction costs
	// for reschedulable pods. Used by balanced scoring.
	RescheduleDisruptionCost float64
	// TerminationGracePeriod, when set, bounds this candidate's drain. After any required replacements are ready, the
	// queue stamps the absolute termination deadline (now + this) immediately before requesting deletion, so
	// replacement-launch latency doesn't erode the window. nil inherits the NodeClaim's own TerminationGracePeriod.
	// Repair sets it (min(policy, NodeClaim TGP)) in Generate.
	TerminationGracePeriod *time.Duration
	// RepairPolicyResult is the policy decision for this candidate's current node snapshot. ShouldDisrupt populates it,
	// so a repair pass evaluates each candidate once before sorting and constructing a command.
	RepairPolicyResult health.RepairResult
	// RebootEscalated reports that recent reboot history converted a reboot decision to replacement.
	RebootEscalated bool
	// inFlight marks a NodeClaim that hasn't initialized and has no pods bound to it (NewInFlightCandidate).
	inFlight bool
}

// InFlight reports whether the candidate is an in-flight NodeClaim rather than a node. Deleting it evicts nothing, so
// the queue deletes it as soon as the move's new NodeClaims are created, without waiting for them to initialize.
func (c *Candidate) InFlight() bool { return c.inFlight }

// NewInFlightCandidate makes a candidate of an in-flight NodeClaim in nodePool, for a joint move to cancel. Its price
// is its instance's price once it has launched, and before that the price it is expected to launch at: the cheapest
// launchable offering its requirements allow, the price the provisioning move that created it paid (LaunchPrice). It
// runs no pods, so its disruption cost is 0.
func NewInFlightCandidate(ctx context.Context, node *state.StateNode, nodePool *v1.NodePool, instanceTypes map[string]*cloudprovider.InstanceType) *Candidate {
	instanceType := instanceTypes[node.Labels()[corev1.LabelInstanceTypeStable]]
	price, ok := 0.0, false
	if instanceType != nil {
		price, ok = cloudprovider.PriceNodeClaim(ctx, node.NodeClaim, instanceType)
	}
	if !ok {
		reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(node.NodeClaim.Spec.Requirements...)
		offerings := lo.FlatMap(lo.Values(instanceTypes), func(it *cloudprovider.InstanceType, _ int) []*cloudprovider.Offering {
			if !reqs.IsCompatible(it.Requirements, scheduling.AllowUndefinedWellKnownLabels) {
				return nil
			}
			return it.Offerings.Launchable().Compatible(reqs)
		})
		price = lo.TernaryF(len(offerings) > 0, func() float64 { return cloudprovider.Offerings(offerings).Cheapest().Price }, func() float64 { return 0 })
	}
	return &Candidate{
		StateNode:    node,
		instanceType: instanceType,
		NodePool:     nodePool,
		capacityType: node.Labels()[v1.CapacityTypeLabelKey],
		zone:         node.Labels()[corev1.LabelTopologyZone],
		Price:        price,
		inFlight:     true,
	}
}

// ScoreResult holds the three values needed to decide whether a move passes.
type ScoreResult struct {
	SavingsFraction    float64
	DisruptionFraction float64
	K                  int32
}

// Score is savings/disruption, guarded for zero denominators and non-positive savings.
func (r ScoreResult) Score() float64 {
	if r.SavingsFraction <= 0 {
		return 0
	}
	if r.DisruptionFraction == 0 {
		return math.Inf(1)
	}
	return r.SavingsFraction / r.DisruptionFraction
}

func (r ScoreResult) Threshold() float64 { return 1.0 / float64(r.K) }
func (r ScoreResult) Approved() bool     { return r.Score() >= r.Threshold() }

// SavingsRatio returns cost per unit disruption (higher = prefer to disrupt).
// Delegates to disruptionutils.SavingsRatio so the balanced-consolidation
// candidate sort and pod-deletion-cost ranking read the same formula.
func (c *Candidate) SavingsRatio() float64 {
	return disruptionutils.SavingsRatio(c.Price, c.RescheduleDisruptionCost)
}

// ReschedulablePods are the candidate's pods that will be rescheduled when it is disrupted.
func (c *Candidate) ReschedulablePods() []*corev1.Pod { return c.reschedulablePods }

// InstanceType is the candidate's instance type, or nil if it isn't known.
func (c *Candidate) InstanceType() *cloudprovider.InstanceType { return c.instanceType }

func (c *Candidate) OwnedByStaticNodePool() bool {
	return c.NodePool.Spec.Replicas != nil
}

// IsEmpty reports that no pod contributes positive reschedule disruption cost.
// A node with running pods whose eviction costs all clamp to zero is Empty under
// this definition; the Empty disruption reason and Empty budgets govern its
// deletion through the Emptiness method.
func (c *Candidate) IsEmpty() bool {
	return c.RescheduleDisruptionCost <= disruptionutils.PerNodeBaseDisruptionCost
}

func NewCandidate(ctx context.Context, kubeClient client.Client, recorder events.Recorder, clk clock.Clock, node *state.StateNode, pdbs pdb.Limits,
	nodePoolMap map[string]*v1.NodePool, nodePoolToInstanceTypesMap map[string]map[string]*cloudprovider.InstanceType, queue *Queue, disruptionClass string,
) (*Candidate, error) {
	// If the orchestration queue is already considering a candidate we want to disrupt, don't consider it a candidate.
	if queue.HasAny(node.ProviderID()) {
		return nil, fmt.Errorf("candidate is already being disrupted")
	}
	if disruptionClass == RepairDisruptionClass && node.NodeClaim != nil && node.Labels()[v1.NodePoolLabelKey] == "" {
		recorder.Publish(disruptionevents.Blocked(node.Node, node.NodeClaim,
			"repair requires a NodePool to construct and budget a safe replacement")...)
		return nil, serrors.Wrap(fmt.Errorf("repair requires a nodepool"), "NodeClaim", klog.KObj(node.NodeClaim))
	}

	err := node.ValidateNodeDisruptable(clk)
	if err != nil {
		// Repair is voluntary but is NOT discretionary: do-not-disrupt was never intended to strand a broken node.
		// Nor is a node that never initializes left stranded, since nothing else replaces it.
		if disruptionClass == RepairDisruptionClass {
			err = state.IgnoreNodeUninitializedError(state.IgnoreNodeDoNotDisruptError(err))
		}
		if err != nil {
			// Only emit an event for Karpenter-managed nodes.
			if node.NodeClaim != nil {
				recorder.Publish(disruptionevents.Blocked(node.Node, node.NodeClaim, pretty.Sentence(err.Error()))...)
			}
			err = fmt.Errorf("validating node for disruption, %w", err)
			if node.Node == nil || !node.Registered() {
				return nil, serrors.Wrap(err, "NodeClaim", klog.KObj(node.NodeClaim))
			}
			return nil, serrors.Wrap(err, "Node", klog.KObj(node.Node))
		}
	}
	// We know that the node will have the label key because of the node.IsDisruptable check above
	nodePoolName := node.Labels()[v1.NodePoolLabelKey]
	// nodePool is a shared cache-backed pointer; treat as read-only. DeepCopy before mutating.
	nodePool := nodePoolMap[nodePoolName]
	instanceTypeMap := nodePoolToInstanceTypesMap[nodePoolName]
	// skip any candidates where we can't determine the nodePool
	if nodePool == nil || instanceTypeMap == nil {
		recorder.Publish(disruptionevents.Blocked(node.Node, node.NodeClaim, fmt.Sprintf("NodePool not found (NodePool=%s)", nodePoolName))...)
		return nil, serrors.Wrap(fmt.Errorf("nodepool not found"), "NodePool", klog.KRef("", nodePoolName))
	}
	// We only care if instanceType in non-empty consolidation to do price-comparison.
	instanceType := instanceTypeMap[node.Labels()[corev1.LabelInstanceTypeStable]]
	pods, err := node.ValidatePodsDisruptable(ctx, kubeClient, pdbs, clk, recorder)
	hasPodBlockers := false
	if err != nil {
		// Repair resolves its policy deadline after candidate construction, so retain whether pod blockers were ignored
		// and let Repair reject an unbounded candidate. Eventual disruption already knows its NodeClaim drain bound.
		validationErr := err
		switch {
		case disruptionClass == RepairDisruptionClass:
			validationErr = state.IgnorePodBlockEvictionError(err)
			hasPodBlockers = validationErr == nil
		case disruptionClass == EventualDisruptionClass && node.NodeClaim.Spec.TerminationGracePeriod != nil:
			validationErr = state.IgnorePodBlockEvictionError(err)
		}
		if validationErr != nil {
			recorder.Publish(disruptionevents.Blocked(node.Node, node.NodeClaim, pretty.Sentence(err.Error()))...)
			return nil, serrors.Wrap(fmt.Errorf("validating pod disruption, %w", err), "Node", klog.KObj(node.Node))
		}
	}
	reschedulable := lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return pod.IsReschedulable(p) })
	price, _ := cloudprovider.PriceNodeClaim(ctx, node.NodeClaim, instanceType)
	return &Candidate{
		StateNode:         node,
		instanceType:      instanceType,
		NodePool:          nodePool,
		capacityType:      node.Labels()[v1.CapacityTypeLabelKey],
		zone:              node.Labels()[corev1.LabelTopologyZone],
		reschedulablePods: reschedulable,
		hasPodBlockers:    hasPodBlockers,
		// We get the disruption cost from all pods in the candidate, not just the reschedulable pods
		DisruptionCost:           disruptionutils.ReschedulingCost(ctx, pods) * disruptionutils.LifetimeRemaining(clk, nodePool, node.NodeClaim),
		Price:                    price,
		RescheduleDisruptionCost: disruptionutils.ComputeRescheduleDisruptionCost(ctx, reschedulable),
	}, nil
}

type Replacement struct {
	*pscheduling.NodeClaim

	Name string
	// Use a bool track if a node has already been initialized so we can fire metrics for initialization once.
	// This intentionally does not capture nodes that go initialized then go NotReady after as other pods can
	// schedule to this node as well.
	Initialized bool
}

func replacementsFromNodeClaims(newNodeClaims ...*pscheduling.NodeClaim) []*Replacement {
	return lo.Map(newNodeClaims, func(n *pscheduling.NodeClaim, _ int) *Replacement { return &Replacement{NodeClaim: n} })
}

type Decision string

var (
	NoOpDecision    Decision = "no-op"
	ReplaceDecision Decision = "replace"
	DeleteDecision  Decision = "delete"
	// TerminateFirstDecision is a delete-only decision distinguished from DeleteDecision for terminate-first (RFC #3203).
	TerminateFirstDecision Decision = "terminate-first"
	RebootDecision         Decision = "reboot"
	// ApprovedDecision and RejectedDecision are the decision label values emitted
	// by the Balanced consolidation move metrics (consolidation_moves_total and
	// consolidation_score).
	ApprovedDecision Decision = "approved"
	RejectedDecision Decision = "rejected"
)

// TerminateFirstReason is why a terminate-first command couldn't stage its replacement first.
type TerminateFirstReason string

const (
	// TerminateFirstNoReservedCapacity means the replacement has no reserved capacity to launch into except the slot the
	// node holds in a full capacity reservation.
	TerminateFirstNoReservedCapacity TerminateFirstReason = "no-reserved-capacity"
	// TerminateFirstStaticAtLimit means a static NodePool at its node limit can't launch the replacement alongside the node.
	TerminateFirstStaticAtLimit TerminateFirstReason = "static-at-limit"
)

// Explanation says in plain words why the node goes before its replacement, and is empty when it doesn't.
func (r TerminateFirstReason) Explanation() string {
	switch r {
	case TerminateFirstNoReservedCapacity:
		return "its capacity reservation is full"
	case TerminateFirstStaticAtLimit:
		return "its NodePool is at its node limit"
	default:
		return string(r)
	}
}

// launchCapacityType returns the capacity type a replacement launches with: the first class in precedence order that
// the requirement allows, reported as its capacity type when only one is allowed, otherwise as the class.
func launchCapacityType(requirement *scheduling.Requirement) string {
	for _, class := range cloudprovider.CapacityTypeClassPrecedence {
		allowed := lo.Filter(cloudprovider.CapacityTypesOf(class), func(ct string, _ int) bool { return requirement.Has(ct) })
		if len(allowed) == 1 {
			return allowed[0]
		}
		if len(allowed) > 1 {
			return string(class)
		}
	}
	return v1.CapacityTypeOnDemand
}
