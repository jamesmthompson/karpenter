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

package planner_test

// The three reproductions from "Simple Abstractions for Provisioning and Consolidation", run against the planner. The
// same scenarios against today's controllers are in pkg/controllers/disruption/*_repro_test.go. Consolidation is the
// test method consolidating, a simplified single-node consolidation.

import (
	"context"
	"math"
	"regexp"
	"sort"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/state/informer"
	karpevents "sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// consolidating is a test method that consolidates one node at a time, as single-node consolidation does without its
// time budget: in order of disruption cost, it deletes the first node whose pods fit elsewhere, or replaces it with one
// cheaper node.
func consolidating() *testMethod {
	return &testMethod{
		facts: planner.Facts{Reason: v1.DisruptionReasonUnderutilized, Class: planner.Graceful, Priority: planner.PriorityCost,
			Delay: 15 * time.Second, Metric: "single"},
		accept: func(c *planner.Candidate) (bool, string) {
			return c.NodeClaim.StatusConditions().Get(v1.ConditionTypeConsolidatable).IsTrue(), "not consolidatable"
		},
		generate: func(ctx context.Context, p *planner.Plan, cs []*planner.Candidate) error {
			cs = append([]*planner.Candidate(nil), cs...)
			sort.SliceStable(cs, func(i, j int) bool { return cs[i].DisruptionCost < cs[j].DisruptionCost })
			for _, c := range cs {
				sim, err := p.Simulate(ctx, []*planner.Candidate{c})
				if err != nil {
					return err
				}
				if !sim.AllPlaced() {
					continue
				}
				var m *planner.Move
				switch ncs := sim.NewNodeClaims(); len(ncs) {
				case 0:
					m = sim.Move()
				case 1:
					// Cheaper than c: at most the largest price below c's.
					capped, err := planner.CapLaunchPrice(math.Nextafter(c.Price, 0), ncs[0])
					if err != nil {
						continue
					}
					m = sim.Move(planner.Launching(capped...))
				default:
					continue
				}
				if p.Add(ctx, m) {
					return nil
				}
			}
			return nil
		},
	}
}

// consolidationPass plans with m and executes the plan on exec. While the plan's moves wait their delay, it calls
// during, then steps the clock past the delay. It returns what became of the moves.
func consolidationPass(exec *planner.Executor, m planner.Method, during func()) planner.Result {
	GinkgoHelper()
	p, err := planner.NewPass(exec.Reader(), recorder, planner.NewMemory()).Generate(ctx, m, nil)
	Expect(err).ToNot(HaveOccurred())
	var res planner.Result
	finished := atomic.Bool{}
	// A deadline on the pass, so a pass stuck on a wait the clock is never stepped past fails the spec instead of
	// hanging it.
	passCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	ExpectParallelized(
		func() { defer finished.Store(true); res = exec.Execute(passCtx, p.Moves()) },
		func() {
			if len(p.Moves()) == 0 {
				return
			}
			Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
			Expect(finished.Load()).To(BeFalse())
			if during != nil {
				during()
			}
			env.Clock.Step(31 * time.Second)
			Eventually(finished.Load, 10*time.Second).Should(BeTrue())
		},
	)
	return res
}

// planProvisioning runs one pass of the provisioning copy on exec, as Provisioner.Reconcile does once a batch closes.
func planProvisioning(exec *planner.Executor) {
	GinkgoHelper()
	results, err := prov.Simulate(ctx)
	Expect(err).ToNot(HaveOccurred())
	Expect(planner.NewProvisioning(exec).PlanProvisioning(ctx, results)).To(Succeed())
}

func pricesFor(its ...*cloudprovider.InstanceType) {
	GinkgoHelper()
	cloudProvider.InstanceTypes = its
	ExpectSingletonReconciled(ctx, informer.NewPricingController(env.Client, cloudProvider, clusterCost))
}

const zone = "test-zone-1"

func instanceType(name, cpu, mem string, price float64) *cloudprovider.InstanceType {
	return fake.NewInstanceType(name,
		fake.WithResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(cpu),
			corev1.ResourceMemory: resource.MustParse(mem),
			corev1.ResourcePods:   resource.MustParse("110"),
		}),
		fake.WithOfferings(cloudprovider.Offering{
			Available: true, Compatible: true, Price: price,
			Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone: zone,
			}),
		}),
	)
}

func nodeLabels(pool *v1.NodePool, it *cloudprovider.InstanceType) map[string]string {
	return map[string]string{
		v1.NodePoolLabelKey:            pool.Name,
		corev1.LabelInstanceTypeStable: it.Name,
		v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
		corev1.LabelTopologyZone:       zone,
	}
}

func ownedBy(rs metav1.Object) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.GetName(), UID: rs.GetUID(),
		Controller: lo.ToPtr(true), BlockOwnerDeletion: lo.ToPtr(true)}}
}

func requests(cpu, mem string) corev1.ResourceRequirements {
	return corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}
}

var _ = Describe("Churn", func() {
	// Node A (general 4 vCPU / 16 GiB) is underutilized: its two pods use 0.5 vCPU and 8 GiB. Pod P (12 GiB) is pending
	// and doesn't fit in A's free capacity. Today provisioning launches N for P, and once N is ready multi-node
	// consolidation replaces A and N with one memory-optimized node C, evicting A's pods and P.
	var general4x16, memory4x32, general8x32 *cloudprovider.InstanceType
	var nodePool *v1.NodePool
	var ncA *v1.NodeClaim
	var nodeA *corev1.Node
	var aPods []*corev1.Pod
	var podP *corev1.Pod

	BeforeEach(func() {
		// us-east-1 on-demand list prices for m5.xlarge, r5.xlarge and m5.2xlarge.
		general4x16 = instanceType("general-4x16", "4", "16Gi", 0.192)
		memory4x32 = instanceType("memory-4x32", "4", "32Gi", 0.252)
		general8x32 = instanceType("general-8x32", "8", "32Gi", 0.384)
		pricesFor(general4x16, memory4x32, general8x32)
		nodePool = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: "default"},
			Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
				ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
				Budgets:             []v1.Budget{{Nodes: "100%"}},
				ConsolidateAfter:    v1.MustParseNillableDuration("30s"),
			}},
		})
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		aPods = test.Pods(2, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownedBy(rs)}, ResourceRequirements: requests("250m", "4Gi")})
		podP = test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Name: "pod-p", OwnerReferences: ownedBy(rs)}, ResourceRequirements: requests("500m", "12Gi")})
		ncA, nodeA = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: nodeLabels(nodePool, general4x16)},
			Status:     v1.NodeClaimStatus{Allocatable: general4x16.Allocatable(), Capacity: general4x16.Capacity},
		})
		ncA.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		ExpectApplied(ctx, env.Client, nodePool, ncA, nodeA, aPods[0], aPods[1])
		ExpectManualBinding(ctx, env.Client, aPods[0], nodeA)
		ExpectManualBinding(ctx, env.Client, aPods[1], nodeA)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
			[]*corev1.Node{nodeA}, []*v1.NodeClaim{ncA})
		ExpectApplied(ctx, env.Client, podP)
	})

	It("launches N for P at once, and consolidation leaves N alone while it is in flight", Label("P1.6", "P6.2"), func() {
		// Provisioning first: the batch's provisioning move launches N for P, exactly as today.
		exec := newExecutor()
		planProvisioning(exec)
		Expect(exec.Steps().Moves()).To(BeEmpty())
		ncs := ExpectNodeClaims(ctx, env.Client)
		Expect(ncs).To(HaveLen(2))
		ncN, _ := lo.Find(ncs, func(nc *v1.NodeClaim) bool { return nc.Name != ncA.Name })
		// N launches but hasn't initialized, and P hasn't bound to it: N is in flight. Consolidation counts it as
		// capacity, as today, and never deletes it.
		ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, ncN)
		consolidationPass(exec, consolidating(), nil)
		Expect(lo.SomeBy(exec.Steps().Moves(), func(m *planner.Move) bool {
			return lo.SomeBy(m.Sources(), func(c *planner.Candidate) bool { return c.NodeClaim.Name == ncN.Name })
		})).To(BeFalse())
		ExpectExists(ctx, env.Client, ncN)
	})
})

var _ = Describe("Missed plans", func() {
	// Pod P arrives while a large node E is empty. Today provisioning nominates E for P, kube-scheduler binds P to E,
	// and single-node consolidation later replaces E with a small node, evicting P.
	var large, medium, small *cloudprovider.InstanceType
	var nodePool *v1.NodePool
	var ncE *v1.NodeClaim
	var nodeE *corev1.Node
	var podP *corev1.Pod

	BeforeEach(func() {
		large = instanceType("large", "16", "64Gi", 1.60)
		medium = instanceType("medium", "4", "16Gi", 0.40)
		small = instanceType("small", "2", "8Gi", 0.20)
		pricesFor(large, medium, small)
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		ncE, nodeE = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: nodeLabels(nodePool, large)},
			Status:     v1.NodeClaimStatus{Allocatable: large.Allocatable(), Capacity: large.Capacity},
		})
		ncE.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs, nodePool, ncE, nodeE)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
			[]*corev1.Node{nodeE}, []*v1.NodeClaim{ncE})
		podP = test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Name: "pod-p", OwnerReferences: ownedBy(rs)}, ResourceRequirements: requests("1", "1Gi")})
		ExpectApplied(ctx, env.Client, podP)
	})

	It("binds P to E, as today", Label("P1.14"), func() {
		// Provisioning acts first, so P is nominated to E, and E is no longer a candidate for any move. Once P binds,
		// single-node consolidation may replace E with a small node and evict P, as today.
		exec := newExecutor()
		planProvisioning(exec)
		Expect(exec.Steps().Moves()).To(BeEmpty())
		Expect(cluster.IsNodeNominated(nodeE.Spec.ProviderID)).To(BeTrue())
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
		Expect(cloudProvider.CreateCalls).To(BeEmpty())
		consolidationPass(exec, consolidating(), nil)
		Expect(exec.Steps().Moves()).To(BeEmpty())
	})
})

var rejectionReasonRE = regexp.MustCompile(`reason: (\w+) \(`)

var _ = Describe("Invalidation", func() {
	// Two nodes in NodePool "main"; single-node consolidation deletes the one-pod node. A pod for an unrelated NodePool
	// "ci" arrives during the 15-second wait. Today's validation re-simulates the whole cluster, sees a new NodeClaim
	// for the CI pod, and throws the delete away. The predicate only re-simulates the move's own pods and destinations.
	var mainPool, ciPool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	var pods []*corev1.Pod
	var rs *appsv1.ReplicaSet

	BeforeEach(func() {
		it := fake.InstanceTypesAssorted()[0]
		pricesFor(fake.InstanceTypesAssorted()...)
		mainPool = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "main"}, Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
		}}})
		ciPool = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "ci"}, Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmpty,
			ConsolidateAfter:    v1.MustParseNillableDuration("Never"),
		}}})
		res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}
		labels := map[string]string{
			v1.NodePoolLabelKey:            mainPool.Name,
			corev1.LabelInstanceTypeStable: it.Name,
			v1.CapacityTypeLabelKey:        it.Offerings[0].Requirements.Get(v1.CapacityTypeLabelKey).Any(),
			corev1.LabelTopologyZone:       it.Offerings[0].Requirements.Get(corev1.LabelTopologyZone).Any(),
		}
		nodeClaims, nodes = test.NodeClaimsAndNodes(2, v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Status: v1.NodeClaimStatus{Allocatable: res, Capacity: res}})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
		rs = test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		pods = test.Pods(3, test.PodOptions{NodeSelector: map[string]string{v1.NodePoolLabelKey: mainPool.Name}, ObjectMeta: metav1.ObjectMeta{OwnerReferences: ownedBy(rs)}})
		ExpectApplied(ctx, env.Client, mainPool, ciPool, pods[0], pods[1], pods[2], nodeClaims[0], nodes[0], nodeClaims[1], nodes[1])
		ExpectManualBinding(ctx, env.Client, pods[0], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[1], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[2], nodes[1])
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
	})

	// run runs one consolidation pass and calls during while its move waits.
	run := func(during func()) (cmds []*planner.Move, rejections []string) {
		exec := newExecutor()
		consolidationPass(exec, consolidating(), during)
		recorder.ForEachEvent(func(evt karpevents.Event) {
			if m := rejectionReasonRE.FindStringSubmatch(evt.Message); evt.Reason == karpevents.ConsolidationRejected && m != nil {
				rejections = append(rejections, m[1])
			}
		})
		return exec.Steps().Moves(), rejections
	}

	expectDeleteOfNode1 := func(cmds []*planner.Move) {
		GinkgoHelper()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(planner.DeleteDecision))
		Expect(cmds[0].Sources()).To(HaveLen(1))
		Expect(cmds[0].Sources()[0].Name()).To(Equal(nodes[1].Name))
	}

	It("executes the delete when nothing else happens", func() {
		cmds, rejections := run(func() {})
		expectDeleteOfNode1(cmds)
		Expect(rejections).To(BeEmpty())
	})
	It("executes the delete when an unrelated CI pod is pending without a NodeClaim", func() {
		cmds, rejections := run(func() {
			ExpectApplied(ctx, env.Client, test.UnschedulablePod(test.PodOptions{
				NodeSelector:         map[string]string{v1.NodePoolLabelKey: ciPool.Name},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
			}))
		})
		expectDeleteOfNode1(cmds)
		Expect(rejections).To(BeEmpty())
	})
	bindLate := func(cpu string) {
		late := test.Pod(test.PodOptions{
			NodeSelector:         map[string]string{v1.NodePoolLabelKey: mainPool.Name},
			ObjectMeta:           metav1.ObjectMeta{OwnerReferences: ownedBy(rs)},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}},
		})
		ExpectApplied(ctx, env.Client, late)
		ExpectManualBinding(ctx, env.Client, late, nodes[1])
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(nodes[1]))
	}
	It("executes the delete when a pod that fits on the destination binds to the source during the wait", func() {
		cmds, rejections := run(func() { bindLate("1") })
		expectDeleteOfNode1(cmds)
		Expect(rejections).To(BeEmpty())
	})
	It("stops the delete when a pod that doesn't fit on the destination binds to the source during the wait", Label("P3.10"), func() {
		cmds, rejections := run(func() { bindLate("33") })
		Expect(cmds).To(BeEmpty())
		Expect(rejections).To(ContainElement(planner.CheckDestinations))
		Expect(ExpectStateNodeExists(cluster, nodes[1]).Taints()).ToNot(ContainElement(v1.DisruptedNoScheduleTaint))
	})
	It("stops the delete when the budget drops to zero during the wait", Label("P3.1"), func() {
		cmds, rejections := run(func() {
			mainPool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "0"}}
			ExpectApplied(ctx, env.Client, mainPool)
		})
		Expect(cmds).To(BeEmpty())
		Expect(rejections).To(ContainElement(planner.CheckBudget))
	})
})
