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

package disruption_test

import (
	"context"
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	disruptionmetrics "sigs.k8s.io/karpenter/pkg/controllers/disruption/metrics"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// instanceTypesErrorCloudProvider fails GetInstanceTypes for the named NodePools, so a disruption method given it hits a
// lookup error that candidate construction, which uses the unwrapped provider, doesn't.
type instanceTypesErrorCloudProvider struct {
	cloudprovider.CloudProvider
	nodePools []string
}

func (c *instanceTypesErrorCloudProvider) GetInstanceTypes(ctx context.Context, np *v1.NodePool) ([]*cloudprovider.InstanceType, error) {
	if np != nil && lo.Contains(c.nodePools, np.Name) {
		return nil, fmt.Errorf("injected instance type error")
	}
	return c.CloudProvider.GetInstanceTypes(ctx, np)
}

// Terminate-First Disruption (RFC kubernetes-sigs/karpenter#3203) end-to-end. A voluntary disruption of a
// capacity-constrained pool (a static NodePool at its replica count, or a reserved candidate whose reservation is
// full) issues a delete-only command and lets reactive provisioning refill the freed slot, instead of the
// replace-first it cannot stage.

var _ = Describe("TerminateFirstDrift", func() {
	// bindReschedulablePod places a ReplicaSet-owned (reschedulable) pod on the node so the scheduling simulation has a
	// workload to protect — the replacement it produces is what terminate-first suppresses.
	bindReschedulablePod := func(node *corev1.Node) {
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
		pod := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
		}}}})
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, node)
	}

	// bindAntiAffinityPods binds `count` reschedulable, ReplicaSet-owned pods to the node that cannot co-locate (host
	// anti-affinity), so rescheduling them requires `count` separate nodes.
	bindAntiAffinityPods := func(node *corev1.Node, count int) {
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
		for range count {
			pod := test.Pod(test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"tf-spread": "x"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
					}},
				},
				PodAntiRequirements: []corev1.PodAffinityTerm{{
					TopologyKey:   corev1.LabelHostname,
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"tf-spread": "x"}},
				}},
			})
			ExpectApplied(ctx, env.Client, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
		}
	}

	Context("StaticDrift", func() {
		var nodePool *v1.NodePool
		var nodeClaim *v1.NodeClaim
		var node *corev1.Node
		var staticDriftController *disruption.Controller

		BeforeEach(func() {
			nodePool = test.StaticNodePool(v1.NodePool{Spec: v1.NodePoolSpec{
				Replicas:   new(int64(1)),
				Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "100%"}}},
			}})
			nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
					v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
					corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
				}},
				Status: v1.NodeClaimStatus{
					ProviderID:  test.RandomProviderID(),
					Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")},
				},
			})
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
			staticDriftController = newPlannerController(plannerMethod[*disruption.StaticDrift]())
			disruptionController = staticDriftController
		})

		It("issues a delete-only command for a static NodePool at its node limit when TerminateFirstDrift is enabled", Label("P4.13"), func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true)}}))
			// At the node limit (limit == replicas == 1): the pool can't stage a replacement without bursting over the
			// limit, so terminate-first applies.
			nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("1")}
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

			ExpectSingletonReconciled(ctx, staticDriftController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
			ExpectMetricCounterValue(disruptionmetrics.TerminateFirstDecisionsTotal, 1, map[string]string{metrics.NodePoolLabel: nodePool.Name, metrics.ReasonLabel: "drifted", disruption.TerminateFirstReasonDim.Name: string(planner.TerminateFirstStaticAtLimit)})
			Expect(cmds[0].Launches()).To(HaveLen(0))
		})

		It("blocks instead of terminating first when the static NodePool at its node limit is NotReady", Label("P3.12", "P4.13"), func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true)}}))
			nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("1")}
			nodePool.StatusConditions().SetFalse(v1.ConditionTypeValidationSucceeded, "NotReady", "NotReady")
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

			ExpectSingletonReconciled(ctx, staticDriftController)

			Expect(steps().Moves()).To(HaveLen(0))
			Expect(recorder.DetectedEvent("static NodePool is at its node limit and cannot stage a replacement")).To(BeTrue())
		})

		It("replaces-first for a static NodePool below its node limit even when TerminateFirstDrift is enabled", Label("P4.13"), func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true)}}))
			// Below the node limit (limit 2 > replicas 1): the pool can stage a replacement without bursting over the
			// limit, so it replaces-first rather than terminating first even with the gate on.
			nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("2")}
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

			ExpectSingletonReconciled(ctx, staticDriftController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
			Expect(cmds[0].Launches()).To(HaveLen(1))
		})

		It("replaces-first for a static NodePool when TerminateFirstDrift is disabled", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(false)}}))
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

			ExpectSingletonReconciled(ctx, staticDriftController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
			Expect(cmds[0].Launches()).To(HaveLen(1))
		})

		// limits.nodes leaves headroom (limit 2 > replicas 1), but a reserved-only template can't launch a replacement
		// while its reservation is full, so a reserved candidate terminates first instead.
		Context("Capacity Reservations", func() {
			var reservationID string

			BeforeEach(func() {
				reservationID = "r-" + mostExpensiveInstance.Name
				mostExpensiveInstance.Requirements.Add(scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpIn, reservationID))
				mostExpensiveInstance.Requirements.Get(v1.CapacityTypeLabelKey).Insert(v1.CapacityTypeReserved)
				nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("2")}
				nodePool.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{
					{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{mostExpensiveInstance.Name}},
					{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeReserved}},
				}
				nodeClaim.Labels[v1.CapacityTypeLabelKey] = v1.CapacityTypeReserved
				nodeClaim.Labels[cloudprovider.ReservationIDLabel] = reservationID
				node.Labels[v1.CapacityTypeLabelKey] = v1.CapacityTypeReserved
				node.Labels[cloudprovider.ReservationIDLabel] = reservationID
			})

			withReservation := func(capacity int) {
				mostExpensiveInstance.Offerings = append(mostExpensiveInstance.Offerings, &cloudprovider.Offering{
					Price:               mostExpensiveOffering.Price / 1_000_000.0,
					Available:           true,
					Compatible:          true,
					ReservationCapacity: capacity,
					Requirements: scheduling.NewLabelRequirements(map[string]string{
						v1.CapacityTypeLabelKey:          v1.CapacityTypeReserved,
						corev1.LabelTopologyZone:         mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
						cloudprovider.ReservationIDLabel: reservationID,
					}),
				})
			}

			It("issues a delete-only command when the reservation is full", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				withReservation(0)
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
				ExpectMetricCounterValue(disruptionmetrics.TerminateFirstDecisionsTotal, 1, map[string]string{metrics.NodePoolLabel: nodePool.Name, metrics.ReasonLabel: "drifted", disruption.TerminateFirstReasonDim.Name: string(planner.TerminateFirstNoReservedCapacity)})
				Expect(cmds[0].Launches()).To(HaveLen(0))
				// The delete-only path must not hold the limits.nodes slot it never uses.
				Expect(cluster.NodePoolState.ReserveNodeCount(nodePool.Name, 2, 1)).To(BeEquivalentTo(int64(1)))
			})

			// One NodePool's lookup failure must neither stop drift for the others nor leak the limits.nodes slots they reserve.
			It("still drifts other static NodePools when one NodePool's instance types can't be resolved", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				withReservation(0)
				healthyPool := test.StaticNodePool(v1.NodePool{Spec: v1.NodePoolSpec{
					Replicas:   new(int64(1)),
					Limits:     v1.Limits{resources.Node: resource.MustParse("2")},
					Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "100%"}}},
				}})
				healthyNodeClaim, healthyNode := test.NodeClaimAndNode(v1.NodeClaim{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
						v1.NodePoolLabelKey:            healthyPool.Name,
						corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
						v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
						corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
					}},
					Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
				})
				healthyNodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node, healthyPool, healthyNodeClaim, healthyNode)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
					[]*corev1.Node{node, healthyNode}, []*v1.NodeClaim{nodeClaim, healthyNodeClaim})
				erroring := &instanceTypesErrorCloudProvider{CloudProvider: cloudProvider, nodePools: []string{nodePool.Name}}
				staticDriftController = newPlannerControllerOn(erroring, plannerMethod[*disruption.StaticDrift]())
				disruptionController = staticDriftController

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
				Expect(cmds[0].Sources()[0].NodeClaim.Name).To(Equal(healthyNodeClaim.Name))
			})

			// The on-demand fallback is only temporarily unavailable, so the NodePool waits for it instead of terminating first.
			It("replaces-first when the template's on-demand offerings are unavailable", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				for _, o := range mostExpensiveInstance.Offerings {
					o.Available = false
				}
				withReservation(0)
				nodePool.Spec.Template.Spec.Requirements[1].Values = []string{v1.CapacityTypeReserved, v1.CapacityTypeOnDemand}
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
			})

			It("issues a delete-only command when the template's on-demand offerings are not Compatible", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				for _, o := range mostExpensiveInstance.Offerings {
					o.Available = false
					o.Compatible = false
				}
				withReservation(0)
				nodePool.Spec.Template.Spec.Requirements[1].Values = []string{v1.CapacityTypeReserved, v1.CapacityTypeOnDemand}
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
				Expect(cmds[0].Launches()).To(HaveLen(0))
			})

			// e.g. a zone the type isn't offered in, or the NodeClass has no subnet in.
			It("issues a delete-only command when the template's on-demand offerings are unavailable only outside the instance type's zones", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				zone := mostExpensiveOffering.Zone()
				mostExpensiveInstance.Requirements.Add(scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zone))
				mostExpensiveInstance.Offerings = []*cloudprovider.Offering{{
					Compatible:   true,
					Price:        mostExpensiveOffering.Price,
					Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: zone + "-elsewhere"}),
				}}
				withReservation(0)
				nodePool.Spec.Template.Spec.Requirements[1].Values = []string{v1.CapacityTypeReserved, v1.CapacityTypeOnDemand}
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
				Expect(cmds[0].Launches()).To(HaveLen(0))
			})

			// The fake's offerings carry no instance-type label, as on AWS, so only filtering instance types by the template
			// keeps a reservation outside the template from counting as capacity for the replacement.
			It("treats the reservations as full when only an instance type outside the template has capacity", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				withReservation(0)
				leastExpensiveInstance.Offerings = append(leastExpensiveInstance.Offerings, &cloudprovider.Offering{
					Price:               leastExpensiveOffering.Price / 1_000_000.0,
					Available:           true,
					Compatible:          true,
					ReservationCapacity: 1,
					Requirements: scheduling.NewLabelRequirements(map[string]string{
						v1.CapacityTypeLabelKey:          v1.CapacityTypeReserved,
						corev1.LabelTopologyZone:         mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
						cloudprovider.ReservationIDLabel: "r-other",
					}),
				})
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
			})

			// Candidate order is arbitrary, so with a budget of 1 the one candidate that frees a usable slot must be moved
			// ahead of those that don't.
			It("terminates first the candidate holding an offered reservation slot ahead of those that don't", Label("P4.13"), func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				withReservation(0)
				const unoffered = 20
				nodePool.Spec.Replicas = lo.ToPtr(int64(unoffered + 1))
				nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse(fmt.Sprint(unoffered + 2))}
				nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "1"}}
				nodeClaims, nodes := []*v1.NodeClaim{nodeClaim}, []*corev1.Node{node}
				for range unoffered {
					nc, n := test.NodeClaimAndNode(v1.NodeClaim{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
							v1.NodePoolLabelKey:              nodePool.Name,
							corev1.LabelInstanceTypeStable:   mostExpensiveInstance.Name,
							v1.CapacityTypeLabelKey:          v1.CapacityTypeReserved,
							corev1.LabelTopologyZone:         mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
							cloudprovider.ReservationIDLabel: "r-canceled",
						}},
						Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
					})
					nc.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
					nodeClaims, nodes = append(nodeClaims, nc), append(nodes, n)
				}
				ExpectApplied(ctx, env.Client, nodePool)
				for i := range nodes {
					ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
				}
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
				Expect(cmds[0].Sources()[0].NodeClaim.Name).To(Equal(nodeClaim.Name))
			})

			// Only a reserved node holds a reservation slot, whatever reservation label it carries, so a NodePool with no
			// reserved candidates is still blocked rather than pre-spinning a replacement that can't launch.
			It("blocks a non-reserved node carrying a stale reservation label when the reservations are full", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				withReservation(0)
				nodeClaim.Labels[v1.CapacityTypeLabelKey] = v1.CapacityTypeOnDemand
				node.Labels[v1.CapacityTypeLabelKey] = v1.CapacityTypeOnDemand
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				Expect(steps().Moves()).To(HaveLen(0))
				Expect(recorder.DetectedEvent("static NodePool's capacity reservations are full and cannot stage a replacement")).To(BeTrue())
			})

			It("blocks a node whose reservation is no longer offered when the reservations are full", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				withReservation(0)
				nodeClaim.Labels[cloudprovider.ReservationIDLabel] = "r-canceled"
				node.Labels[cloudprovider.ReservationIDLabel] = "r-canceled"
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				Expect(steps().Moves()).To(HaveLen(0))
				Expect(recorder.DetectedEvent("static NodePool's capacity reservations are full and cannot stage a replacement")).To(BeTrue())
			})

			It("replaces-first when the reservation has capacity", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				withReservation(1)
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
				Expect(cmds[0].Launches()).To(HaveLen(1))
			})

			It("replaces-first regardless of the reservation when TerminateFirstDrift is disabled", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(false)}}))
				withReservation(0)
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
				Expect(cmds[0].Launches()).To(HaveLen(1))
			})

			// A non-reserved candidate frees no reservation slot, so terminating it first wouldn't let the refill launch.
			It("only terminates reserved candidates first when the reservation is full", func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
				withReservation(0)
				nodePool.Spec.Replicas = new(int64(2))
				nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("3")}
				odNodeClaim, odNode := test.NodeClaimAndNode(v1.NodeClaim{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
						v1.NodePoolLabelKey:            nodePool.Name,
						corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
						v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
						corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
					}},
					Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID()},
				})
				odNodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node, odNodeClaim, odNode)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node, odNode}, []*v1.NodeClaim{nodeClaim, odNodeClaim})

				ExpectSingletonReconciled(ctx, staticDriftController)

				cmds := steps().Moves()
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
				Expect(cmds[0].Sources()[0].NodeClaim.Name).To(Equal(nodeClaim.Name))
				Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0))
			})
		})
	})

	Context("Drift/Reserved", func() {
		var nodePool *v1.NodePool
		var nodeClaim *v1.NodeClaim
		var node *corev1.Node
		var driftController *disruption.Controller
		var reservationID string

		// setupReservedOffering appends a reserved offering to mostExpensiveInstance and constrains the NodePool to that
		// instance type. reservationCapacity is the remaining free slots (0 = full) and available reflects whether the
		// reservation is usable for non-capacity reasons — matching the provider model where Available is decoupled from
		// ReservationCapacity (full-but-healthy = available:true, cap:0; something-else-wrong = available:false).
		// capacityTypes are the capacity types the NodePool permits.
		setupReservedOffering := func(reservationCapacity int, available bool, capacityTypes ...string) {
			reservationID = "r-" + mostExpensiveInstance.Name
			mostExpensiveInstance.Requirements.Add(scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpIn, reservationID))
			mostExpensiveInstance.Requirements.Get(v1.CapacityTypeLabelKey).Insert(v1.CapacityTypeReserved)
			mostExpensiveInstance.Offerings = append(mostExpensiveInstance.Offerings, &cloudprovider.Offering{
				Price:               mostExpensiveOffering.Price / 1_000_000.0,
				Available:           available,
				Compatible:          true,
				ReservationCapacity: reservationCapacity,
				Requirements: scheduling.NewLabelRequirements(map[string]string{
					v1.CapacityTypeLabelKey:          v1.CapacityTypeReserved,
					corev1.LabelTopologyZone:         mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
					cloudprovider.ReservationIDLabel: reservationID,
				}),
			})
			ExpectSingletonReconciled(ctx, pricingController)

			nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{
				Disruption: v1.Disruption{ConsolidateAfter: v1.MustParseNillableDuration("1h"), Budgets: []v1.Budget{{Nodes: "100%"}}},
				Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{Requirements: []v1.NodeSelectorRequirementWithMinValues{
					{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{mostExpensiveInstance.Name}},
					{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: capacityTypes},
				}}},
			}})
			nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:              nodePool.Name,
					corev1.LabelInstanceTypeStable:   mostExpensiveInstance.Name,
					v1.CapacityTypeLabelKey:          v1.CapacityTypeReserved,
					corev1.LabelTopologyZone:         mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
					cloudprovider.ReservationIDLabel: reservationID,
				}},
				Status: v1.NodeClaimStatus{
					ProviderID:  test.RandomProviderID(),
					Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")},
				},
			})
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
			driftController = newPlannerController(plannerMethod[*disruption.Drift]())
			disruptionController = driftController
		}

		It("issues a delete-only command when the reservation is full and there is no fallback", Label("P3.12", "P4.11"), func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, true, v1.CapacityTypeReserved) // full but healthy (row 1), reserved-only pool
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
			ExpectMetricCounterValue(disruptionmetrics.TerminateFirstDecisionsTotal, 1, map[string]string{metrics.NodePoolLabel: nodePool.Name, metrics.ReasonLabel: "drifted", disruption.TerminateFirstReasonDim.Name: string(planner.TerminateFirstNoReservedCapacity)})
			Expect(cmds[0].Launches()).To(HaveLen(0))
			// The delete-only move is built from the pass-2 (credit-back) simulation: pass 2 places the pod on the credited
			// reservation, a new node, so the move binds it there; pass-1/empty results would leave it unplaced.
			Expect(newNodeBinds(cmds[0])).ToNot(BeEmpty())
		})

		It("stops a terminate-first move when a pod on the source can no longer be placed", Label("P3.12"), func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, true, v1.CapacityTypeReserved) // full but healthy, reserved-only pool
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			moves := generateMoves(plannerMethod[*disruption.Drift]())
			Expect(moves).To(HaveLen(1))
			Expect(moves[0].Decision()).To(Equal(planner.TerminateFirstDecision))
			// The move's pod is planned onto the slot its source frees, which reactive provisioning refills.
			Expect(moves[0].Refills).To(HaveLen(1))

			// After planning, a pod that no node can take binds to the source.
			bindPodTo(node, map[string]string{deviceLabel: "nowhere"})
			expectStoppedBy(executeMoves(moves...), planner.CheckDestinations, node)
			ExpectExists(ctx, env.Client, nodeClaim)
		})
		It("starts a terminate-first move whose pods still fit the slot its source frees", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, true, v1.CapacityTypeReserved) // full but healthy, reserved-only pool
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			moves := generateMoves(plannerMethod[*disruption.Drift]())
			Expect(moves).To(HaveLen(1))
			out := executeMoves(moves...)
			Expect(out.Stopped).To(BeEmpty())
			Expect(out.Started).To(HaveLen(1))
		})
		// kubectl describe node shows this event, so it should say why the node goes first.
		It("says why the node goes before its replacement in the termination event", Label("P0.7", "P3.12"), func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, true, v1.CapacityTypeReserved) // full but healthy, reserved-only pool
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)
			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
			recorder.Reset()
			ExpectStepsReconciled(cmds[0].Sources()[0].NodeClaim)

			// The RFC allows a distinct reason or message, so check them together.
			// The drain publishes its own events on the node too; this is the one saying the node is disrupted.
			nodeEvents := lo.FilterMap(recorder.Events(), func(e events.Event, _ int) (string, bool) {
				_, onNode := e.InvolvedObject.(*corev1.Node)
				return e.Reason + ": " + e.Message, onNode && strings.HasPrefix(e.Message, "Disrupting")
			})
			Expect(nodeEvents).To(HaveLen(1))
			// A replace-first drift gets this event.
			Expect(nodeEvents[0]).NotTo(Equal(events.DisruptionTerminating + ": Disrupting Node: Drifted"))
			// Here the node goes first because its reservation is full.
			Expect(nodeEvents[0]).To(MatchRegexp(`(?i)reserv`))
		})

		It("does NOT terminate-first when more reschedulable pods need the reservation than the freed slot can hold", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, true, v1.CapacityTypeReserved) // full but healthy, reserved-only pool
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			// Two reschedulable pods that can't co-locate need two nodes, but crediting the candidate's reservation frees
			// only one slot. Pass 2 runs strict, so the surplus pod fails and we must NOT terminate-first — a fallback
			// pass-2 would phantom-schedule both and wrongly terminate-first. Pins strict-vs-fallback in pass 2 (G1).
			bindAntiAffinityPods(node, 2)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)
			Expect(steps().Moves()).To(HaveLen(0))
			Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0)) // the candidate is reported Blocked, not silently skipped
		})

		It("does NOT terminate-first when the reservation is full AND otherwise unavailable (something else wrong)", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, false, v1.CapacityTypeReserved) // full AND unavailable (row 2): expiring / ICE'd / incompatible
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)

			// The offering is unavailable, so the simulation can't stage a reserved replacement and drift is Blocked.
			// Freeing the candidate's slot wouldn't fix an expiring/ICE'd reservation, so we must NOT terminate-first.
			Expect(steps().Moves()).To(HaveLen(0))
			Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0)) // the candidate is reported Blocked, not silently skipped
		})

		It("does NOT drift when TerminateFirstDrift is disabled and the reservation is full with no fallback (Blocked)", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(false), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, true, v1.CapacityTypeReserved) // full but healthy (row 1), reserved-only pool
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)

			// With the gate off, drift takes its normal replace-first path. In fallback mode a full reservation no longer
			// yields a phantom reserved-only replacement — it can't stage a replacement, so drift is Blocked and issues
			// no command (matching upstream behavior for a full reserved-only node). Terminate-first is exactly what
			// unblocks this case, and it's gated off here.
			Expect(steps().Moves()).To(HaveLen(0))
			Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0)) // the candidate is reported Blocked, not silently skipped
		})

		It("replaces-first when the reservation is full but an on-demand fallback exists", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, true, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand) // full but healthy, on-demand fallback allowed
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
			Expect(cmds[0].Launches()).To(HaveLen(1))
		})

		DescribeTable("a full reservation with unavailable on-demand offerings",
			func(mutate func(), nodeSelector map[string]string, terminateFirst bool) {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
				for _, o := range mostExpensiveInstance.Offerings {
					o.Available = false
				}
				mutate()
				setupReservedOffering(0, true, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
				ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
				ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
				rs := test.ReplicaSet()
				ExpectApplied(ctx, env.Client, rs)
				Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
				pod := test.Pod(test.PodOptions{NodeSelector: nodeSelector, ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true),
				}}}})
				ExpectApplied(ctx, env.Client, pod)
				ExpectManualBinding(ctx, env.Client, pod, node)
				ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

				ExpectSingletonReconciled(ctx, driftController)

				cmds := steps().Moves()
				if !terminateFirst {
					Expect(cmds).To(HaveLen(0))
					Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0))
					return
				}
				Expect(cmds).To(HaveLen(1))
				Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
				Expect(cmds[0].Launches()).To(HaveLen(0))
				Expect(newNodeBinds(cmds[0])).ToNot(BeEmpty())
			},
			Entry("waits when on-demand is transiently unavailable", func() {}, nil, false),
			Entry("terminates first when on-demand is not Compatible", func() {
				for _, o := range mostExpensiveInstance.Offerings {
					o.Compatible = false
				}
			}, nil, true),
			Entry("terminates first when the instance type has no on-demand offering", func() {
				mostExpensiveInstance.Offerings = nil
			}, nil, true),
			// e.g. a zone the type isn't offered in, or the NodeClass has no subnet in.
			Entry("terminates first when on-demand is unavailable only outside the instance type's zones", func() {
				zone := mostExpensiveOffering.Zone()
				mostExpensiveInstance.Requirements.Add(scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zone))
				mostExpensiveInstance.Offerings = []*cloudprovider.Offering{{
					Compatible:   true,
					Price:        mostExpensiveOffering.Price,
					Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: zone + "-elsewhere"}),
				}}
			}, nil, true),
			Entry("terminates first when the pod can't use on-demand", func() {}, map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeReserved}, true),
		)

		// The transient fallback is another instance type than the candidate's.
		It("waits when only another instance type in the NodePool has transiently unavailable on-demand", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			for _, o := range mostExpensiveInstance.Offerings {
				o.Available, o.Compatible = false, false // the candidate's own type has no on-demand fallback, ever
			}
			for _, o := range leastExpensiveInstance.Offerings {
				o.Available = false // another type in the NodePool is ICE'd, but may come back
			}
			setupReservedOffering(0, true, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
			nodePool.Spec.Template.Spec.Requirements[0].Values = []string{mostExpensiveInstance.Name, leastExpensiveInstance.Name}
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)

			Expect(steps().Moves()).To(HaveLen(0))
			Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0))
		})

		It("terminates first when another instance type in the NodePool has on-demand that's not Compatible", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			for _, o := range mostExpensiveInstance.Offerings {
				o.Available, o.Compatible = false, false
			}
			for _, o := range leastExpensiveInstance.Offerings {
				o.Available, o.Compatible = false, false
			}
			setupReservedOffering(0, true, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
			nodePool.Spec.Template.Spec.Requirements[0].Values = []string{mostExpensiveInstance.Name, leastExpensiveInstance.Name}
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.TerminateFirstDecision))
		})

		It("replaces-first when the reservation still has a spare slot", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(5, true, v1.CapacityTypeReserved) // spare reservation capacity -> can grow in place
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)

			cmds := steps().Moves()
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
		})

		// Two weighted NodePools — reserved-only NP1 (higher weight) + on-demand NP2 (lower weight). Drift of the NP1
		// node should fall through to NP2 (replace-first onto on-demand) rather than terminate-first, whenever the OD
		// NodePool can host the pods. This is the two-pass behavior: pass 1 (RequireReservedCapacity) makes NP1's full
		// reservation not satisfy the pod, so the scheduler falls through to NP2.
		setupODFallbackNodePool := func() *v1.NodePool {
			nodePool.Spec.Weight = new(int32(100))
			od := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{
				Weight:     new(int32(1)),
				Disruption: v1.Disruption{ConsolidateAfter: v1.MustParseNillableDuration("1h"), Budgets: []v1.Budget{{Nodes: "100%"}}},
				Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{Requirements: []v1.NodeSelectorRequirementWithMinValues{
					{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeOnDemand}},
				}}},
			}})
			return od
		}

		It("weighted: a full-but-healthy reserved NodePool replaces-first onto a lower-weight on-demand NodePool (does NOT terminate-first)", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, true, v1.CapacityTypeReserved) // full but healthy (Available=true, cap=0)
			od := setupODFallbackNodePool()
			ExpectApplied(ctx, env.Client, nodePool, od, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)
			cmds := steps().Moves()
			// Pass 1 (RequireReservedCapacity): NP1's full reservation doesn't satisfy the pod, so it falls through to
			// the lower-weight on-demand NP2 and we replace-first there — no terminate-first when the pool can grow
			// elsewhere.
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
			Expect(cmds[0].Launches()[0].Requirements.Get(v1.CapacityTypeLabelKey).Has(v1.CapacityTypeOnDemand)).To(BeTrue())
		})

		It("weighted: an unavailable reserved NodePool replaces-first onto a lower-weight on-demand NodePool", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
			setupReservedOffering(0, false, v1.CapacityTypeReserved) // full AND unavailable (Available=false)
			od := setupODFallbackNodePool()
			ExpectApplied(ctx, env.Client, nodePool, od, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			bindReschedulablePod(node)
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))

			ExpectSingletonReconciled(ctx, driftController)
			cmds := steps().Moves()
			// NP1's reserved offering is unavailable (skipped entirely), so NP1 can't host the pod and it falls through
			// to the lower-weight OD NP2 -> replace-first with an on-demand replacement.
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(planner.ReplaceDecision))
			Expect(cmds[0].Launches()[0].Requirements.Get(v1.CapacityTypeLabelKey).Has(v1.CapacityTypeOnDemand)).To(BeTrue())
		})
	})
})

// newPlannerControllerOn is newPlannerController with the planner reading cp as the cloud provider.
func newPlannerControllerOn(cp cloudprovider.CloudProvider, methods ...planner.Method) *disruption.Controller {
	evictionQueue = terminator.NewQueue(env.Clock, env.Client, recorder)
	clients := plannerClients(env.Clock)
	clients.CloudProvider = cp
	return disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, nodePoolBackoff, clusterCost,
		disruption.WithExecutor(planner.Install(clients, recorder)), disruption.WithRounds(planner.Rounds{Second: methods}))
}

// deviceLabel is a node label no node has, for a pod that no node can take.
const deviceLabel = "example.com/device"

// generateMoves runs the method in a pass of its own (generate) and returns its moves.
func generateMoves(m planner.Method) []*planner.Move {
	GinkgoHelper()
	moves, err := generate(m)
	Expect(err).ToNot(HaveOccurred())
	return moves
}

// executeMoves runs moves through the disruption controller's executor, as the planner does.
func executeMoves(moves ...*planner.Move) planner.Result {
	return disruptionController.Executor().Execute(ctx, moves)
}

// expectStoppedBy expects each of the result's moves stopped, by check, and its sources untainted.
func expectStoppedBy(out planner.Result, check string, nodes ...*corev1.Node) {
	GinkgoHelper()
	Expect(out.Started).To(BeEmpty())
	Expect(out.Failed).To(BeEmpty())
	Expect(out.Stopped).ToNot(BeEmpty())
	for m, err := range out.Stopped {
		Expect(planner.StoppedBy(err)).To(Equal(check), "%s: %v", m, err)
	}
	for _, n := range nodes {
		n = ExpectExists(ctx, env.Client, n)
		Expect(lo.ContainsBy(n.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) })).To(BeFalse())
	}
}

// newNodeBinds are the names of the pods the move binds to a new node.
func newNodeBinds(m *planner.Move) []string {
	return lo.FilterMap(m.Of(planner.BindPod), func(a planner.Action, _ int) (string, bool) {
		return a.Pod.Name, planner.IsNewNode(a.Node)
	})
}
