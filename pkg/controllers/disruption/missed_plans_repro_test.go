package disruption_test

// Reproduces the "missed plans" sequence against the real provisioner and the real disruption methods/validators:
//
//   Pod P arrives while a large node E is empty and emptiness has not yet deleted it. Provisioning nominates E for
//   P, so consolidation skips E for 20 seconds, and kube-scheduler binds P to E. E is now underutilized, so
//   single-node consolidation can replace it with a smaller node, which evicts P. Launching the small node for P and
//   deleting E would have avoided the eviction, but provisioning never deletes nodes.
//
// Three instance types (on-demand, one zone) are installed so that "large", "medium" and "small" all fit P and the
// prices are easy to read. E is a "large" node.

import (
	"fmt"
	"math"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("Missed plans repro", func() {
	const zone = "test-zone-1"
	var nodePool *v1.NodePool
	var large, medium, small *cloudprovider.InstanceType
	var nodeClaimE *v1.NodeClaim
	var nodeE *corev1.Node
	var podP *corev1.Pod
	pRequests := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}

	onDemand := func(price float64) cloudprovider.Offering {
		return cloudprovider.Offering{Available: true, Compatible: true, Price: price,
			Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: zone})}
	}
	newType := func(name string, cpu, memGi int, price float64) *cloudprovider.InstanceType {
		return fake.NewInstanceType(name, fake.WithOfferings(onDemand(price)), fake.WithResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprint(cpu)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", memGi)),
			corev1.ResourcePods:   resource.MustParse("110"),
		}))
	}
	priceOf := func(name string) float64 {
		it, ok := lo.Find(cloudProvider.InstanceTypes, func(it *cloudprovider.InstanceType) bool { return it.Name == name })
		Expect(ok).To(BeTrue(), name)
		return it.Offerings.Cheapest().Price
	}
	nominationWindow := func() time.Duration {
		// pkg/controllers/state/statenode.go:611-614
		return max(2*options.FromContext(ctx).BatchMaxDuration, 10*time.Second)
	}
	emptinessCandidates := func() []*disruption.Candidate {
		emptiness := disruption.NewEmptiness(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		cands, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, emptiness.ShouldDisrupt, emptiness.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		return cands
	}
	logCmds := func(stage string) {
		for _, c := range queue.GetCommands() {
			fmt.Fprintf(GinkgoWriter, "MISSED %s: method=%T type=%s decision=%s candidates=%v replacements=%d\n", stage, c.Method, c.ConsolidationType(), c.Decision(),
				lo.Map(c.Candidates, func(cd *disruption.Candidate, _ int) string { return cd.Name() }), len(c.Replacements))
		}
	}
	// runDisruption runs one disruption reconcile with the real validators, stepping the fake clock past the 15 s
	// command validation delay (consolidation.go:45) if a method blocks on it. Returns whether it blocked.
	runDisruption := func(step time.Duration) bool {
		finished := atomic.Bool{}
		blocked := atomic.Bool{}
		ExpectParallelized(
			func() { defer finished.Store(true); ExpectSingletonReconciled(ctx, disruptionController) },
			func() {
				for !finished.Load() {
					if env.Clock.HasWaiters() {
						blocked.Store(true)
						env.Clock.Step(step)
					}
					time.Sleep(10 * time.Millisecond)
				}
			},
		)
		return blocked.Load()
	}
	// provision runs the real provisioner's scheduling pass (the same Schedule() that Provisioner.Reconcile
	// calls, provisioner.go:163) and creates NodeClaims only if it asks for them (provisioner.go:179-184).
	provision := func() (newNodeClaims int, nominatedForP []string) {
		results, err := prov.Schedule(ctx)
		Expect(err).ToNot(HaveOccurred())
		if len(results.NewNodeClaims) > 0 {
			_, err = prov.CreateNodeClaims(ctx, results.NewNodeClaims)
			Expect(err).ToNot(HaveOccurred())
		}
		for _, en := range results.ExistingNodes {
			if lo.ContainsBy(en.Pods, func(p *corev1.Pod) bool { return p.UID == podP.UID }) {
				nominatedForP = append(nominatedForP, en.Name())
			}
		}
		return len(results.NewNodeClaims), nominatedForP
	}

	BeforeEach(func() {
		large = newType("large", 16, 64, 1.60)
		medium = newType("medium", 4, 16, 0.40)
		small = newType("small", 2, 8, 0.20)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, medium, small}
		ExpectSingletonReconciled(ctx, pricingController)
		disruptionController = disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, queue, clusterCost,
			disruption.WithMethods(NewMethodsWithRealValidator()...))

		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaimE, nodeE = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: large.Name,
				v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone:       zone,
			}},
			Status: v1.NodeClaimStatus{Allocatable: large.Allocatable(), Capacity: large.Capacity},
		})
		nodeClaimE.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)

		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		podP = test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{Requests: pRequests},
			ObjectMeta: metav1.ObjectMeta{Name: "pod-p", OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet",
				Name: rs.Name, UID: rs.UID, Controller: lo.ToPtr(true), BlockOwnerDeletion: lo.ToPtr(true)}}},
		})

		// Step 1: large empty node E exists, is initialized and consolidatable, and is an emptiness candidate.
		ExpectApplied(ctx, env.Client, nodePool, nodeClaimE, nodeE)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
			[]*corev1.Node{nodeE}, []*v1.NodeClaim{nodeClaimE})
		cands := emptinessCandidates()
		Expect(cands).To(HaveLen(1))
		Expect(cands[0].Name()).To(Equal(nodeE.Name))
		Expect(cands[0].IsEmpty()).To(BeTrue())
		// P fits on E (and on every type).
		for _, it := range cloudProvider.InstanceTypes {
			Expect(resources.Fits(pRequests, it.Allocatable())).To(BeTrue(), it.Name)
		}
	})

	// continueAfterNomination runs steps 3-5, starting with E nominated for P and P still pending.
	continueAfterNomination := func(nominatedAt time.Time) {
		// Step 3: while E is nominated, the disruption controller produces no command for it. Nominated nodes are not
		// candidates for any method (statenode.go:307-310, reached via GetCandidates -> NewCandidate).
		Expect(cluster.IsNodeNominated(nodeE.Spec.ProviderID)).To(BeTrue())
		Expect(emptinessCandidates()).To(BeEmpty())
		blocked := runDisruption(time.Second) // step small so we never accidentally expire the nomination here
		Expect(blocked).To(BeFalse(), "no method should even reach validation: E is not a candidate")
		logCmds("step3")
		Expect(queue.GetCommands()).To(BeEmpty())
		ExpectExists(ctx, env.Client, nodeClaimE)

		// Step 4: kube-scheduler binds P to E. Let the nomination expire, then run disruption again.
		ExpectManualBinding(ctx, env.Client, podP, nodeE)
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(podP), podP)).To(Succeed())
		Expect(cluster.UpdatePod(ctx, podP)).To(Succeed()) // what the pod informer does on bind
		env.Clock.SetTime(nominatedAt.Add(nominationWindow() + time.Second))
		Expect(cluster.IsNodeNominated(nodeE.Spec.ProviderID)).To(BeFalse())
		Expect(emptinessCandidates()).To(BeEmpty(), "E is no longer empty")

		blocked = runDisruption(16 * time.Second) // past the 15 s validation delay, consolidation.go:45
		Expect(blocked).To(BeTrue(), "consolidation should have waited on the real validator")
		logCmds("step4")
		cmds := queue.GetCommands()
		Expect(cmds).To(HaveLen(1))
		cmd := cmds[0]
		AddReportEntry("consolidation type", cmd.ConsolidationType())
		Expect(cmd.Decision()).To(Equal(disruption.ReplaceDecision))
		Expect(cmd.Candidates).To(HaveLen(1))
		Expect(cmd.Candidates[0].Name()).To(Equal(nodeE.Name))
		Expect(cmd.Replacements).To(HaveLen(1))
		repl := cmd.Replacements[0]
		// The replacement carries P: executing the command moves P off E, i.e. evicts it.
		Expect(lo.Map(repl.Pods, func(p *corev1.Pod, _ int) string { return p.Name })).To(ConsistOf(podP.Name))
		replTypes := lo.Map(repl.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
		fmt.Fprintf(GinkgoWriter, "MISSED replacement instance types: %v\n", replTypes)
		Expect(replTypes).ToNot(ContainElement(large.Name))
		// The launch takes the cheapest compatible offering among the replacement's instance types.
		replacementPrice := lo.Min(lo.Map(repl.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) float64 { return it.Offerings.Cheapest().Price }))
		Expect(replacementPrice).To(BeNumerically("<", priceOf(large.Name)))

		// Execute the command: replacement becomes ready, the queue deletes E's NodeClaim with P still bound to E.
		ExpectMakeNewNodeClaimsReady(ctx, env.Client, env.Clock, cluster, cloudProvider, cmd)
		ExpectObjectReconciled(ctx, env.Client, queue, nodeClaimE)
		ExpectNodeClaimsCascadeDeletion(ctx, env.Client, nodeClaimE)
		ExpectNotFound(ctx, env.Client, nodeClaimE)
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(podP), podP)).To(Succeed())
		Expect(podP.Spec.NodeName).To(Equal(nodeE.Name), "P was running on E when E was disrupted: one eviction")
		observedEvictions := 1

		// Step 5: the plan "launch the cheapest instance that fits P; delete E" computed from the provider's prices.
		fits := lo.Filter(cloudProvider.InstanceTypes, func(it *cloudprovider.InstanceType, _ int) bool {
			return resources.Fits(pRequests, it.Allocatable())
		})
		cheapest := lo.MinBy(fits, func(a, b *cloudprovider.InstanceType) bool { return a.Offerings.Cheapest().Price < b.Offerings.Cheapest().Price })
		planPrice := cheapest.Offerings.Cheapest().Price
		planEvictions := 0 // P is still pending when the plan acts, so nothing is evicted
		Expect(cheapest.Name).To(Equal(small.Name))
		Expect(math.Abs(planPrice - replacementPrice)).To(BeNumerically("<", 1e-9),
			"the plan and the observed path end in the same state (one small node), at the same hourly price")
		Expect(observedEvictions - planEvictions).To(Equal(1),
			"the observed path pays one eviction of P that the plan does not")
		AddReportEntry("comparison", fmt.Sprintf(
			"end state: observed %s @ %.2f/h, plan %s @ %.2f/h; E (%s @ %.2f/h) ran for ~%s+15s extra on the observed path; evictions: observed %d, plan %d",
			replTypes, replacementPrice, cheapest.Name, planPrice, large.Name, priceOf(large.Name), nominationWindow(), observedEvictions, planEvictions))
		fmt.Fprintf(GinkgoWriter, "MISSED comparison: observed end price=%.2f evictions=%d; plan end price=%.2f evictions=%d\n",
			replacementPrice, observedEvictions, planPrice, planEvictions)
	}

	It("control: without P, emptiness deletes E", func() {
		Expect(runDisruption(16 * time.Second)).To(BeTrue())
		logCmds("control")
		cmds := queue.GetCommands()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(disruption.DeleteDecision))
		Expect(cmds[0].Candidates[0].Name()).To(Equal(nodeE.Name))
		Expect(cmds[0].Reason()).To(Equal(v1.DisruptionReasonEmpty))
	})

	It("P arrives before emptiness runs: provisioning nominates E, then consolidation replaces E and evicts P", func() {
		// Step 2: P arrives; the real provisioner places it on E and creates no NodeClaim.
		ExpectApplied(ctx, env.Client, podP)
		nominatedAt := env.Clock.Now()
		newNCs, nominated := provision()
		Expect(newNCs).To(Equal(0))
		Expect(nominated).To(ConsistOf(nodeE.Name))
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
		Expect(cluster.IsNodeNominated(nodeE.Spec.ProviderID)).To(BeTrue())
		Expect(cloudProvider.CreateCalls).To(BeEmpty())

		continueAfterNomination(nominatedAt)
	})

	It("P arrives during emptiness's 15 s validation wait: the nomination makes emptiness drop its delete of E", func() {
		var nominatedAt time.Time
		finished := atomic.Bool{}
		ExpectParallelized(
			func() { defer finished.Store(true); ExpectSingletonReconciled(ctx, disruptionController) },
			func() {
				// Emptiness has chosen to delete E and is blocked in its validation wait (emptiness.go:96).
				Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
				Expect(finished.Load()).To(BeFalse())
				ExpectExists(ctx, env.Client, nodeClaimE)
				// Step 2 (inside the wait): P arrives; the real provisioner places it on E and creates no NodeClaim.
				ExpectApplied(ctx, env.Client, podP)
				nominatedAt = env.Clock.Now()
				newNCs, nominated := provision()
				Expect(newNCs).To(Equal(0))
				Expect(nominated).To(ConsistOf(nodeE.Name))
				Expect(cluster.IsNodeNominated(nodeE.Spec.ProviderID)).To(BeTrue())
				// Wake the validator after 16 s, still inside the 20 s nomination window.
				env.Clock.Step(16 * time.Second)
				for !finished.Load() {
					if env.Clock.HasWaiters() { // a later method should not reach validation; step a little if it does
						env.Clock.Step(time.Second)
					}
					time.Sleep(10 * time.Millisecond)
				}
			},
		)
		logCmds("during-wait")
		// The EmptinessValidator rejects the nominated candidate (validation.go:239), so E survives.
		Expect(queue.GetCommands()).To(BeEmpty())
		ExpectExists(ctx, env.Client, nodeClaimE)
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
		Expect(cloudProvider.CreateCalls).To(BeEmpty())

		continueAfterNomination(nominatedAt)
	})
})
