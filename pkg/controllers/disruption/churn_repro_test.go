package disruption_test

// Reproduces the provisioning/consolidation churn mechanism with provisioning done outside the planner
// (ExpectProvisioned), as upstream's separate provisioning loop does. pkg/controllers/planner/repros_test.go runs the
// same scenario through the planner, which makes one joint move instead.
//
// Scenario (from the single-actor consolidation paper's worked example):
//   - Node A (general purpose, 4 vCPU / 16 GiB) is underutilized: its two pods use 0.5 vCPU and 8 GiB.
//   - Pod P (12 GiB) is pending and does not fit in A's unrequested capacity.
//   - The provisioner launches a new node N (4 vCPU / 16 GiB) for P alone.
//   - Once N is initialized and consolidateAfter has passed, multi-node consolidation replaces A and N with
//     one memory-optimized node C (4 vCPU / 32 GiB), launching a second node and evicting every pod on A and N,
//     including P, which has only just started.
//   - A single planner would have launched one node B (= the cheapest type that fits P plus A's pods), bound P to
//     it once, and deleted A.
//
// Uses the real provisioner, the real NodeClaim consolidatable-condition controller for N, and the real disruption
// methods, whose moves wait 15 s before their predicates are checked.

import (
	"fmt"
	"sort"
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
	nodeclaimdisruption "sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	karpevents "sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

const churnZone = "test-zone-1"

func churnInstanceType(name, cpu, mem string, price float64) *cloudprovider.InstanceType {
	return fake.NewInstanceType(name,
		fake.WithResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(cpu),
			corev1.ResourceMemory: resource.MustParse(mem),
			corev1.ResourcePods:   resource.MustParse("110"),
		}),
		fake.WithOfferings(cloudprovider.Offering{
			Available:  true,
			Compatible: true,
			Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone: churnZone,
			}),
			Price: price,
		}),
	)
}

func churnPrice(it *cloudprovider.InstanceType) float64 { return it.Offerings.Cheapest().Price }

// cheapestFitting returns the cheapest instance type whose allocatable fits the summed requests of pods.
func cheapestFitting(its []*cloudprovider.InstanceType, pods ...*corev1.Pod) *cloudprovider.InstanceType {
	req := resources.RequestsForPods(pods...)
	fitting := lo.Filter(its, func(it *cloudprovider.InstanceType, _ int) bool { return resources.Fits(req, it.Allocatable()) })
	sort.Slice(fitting, func(i, j int) bool { return churnPrice(fitting[i]) < churnPrice(fitting[j]) })
	if len(fitting) == 0 {
		return nil
	}
	return fitting[0]
}

// runDisruption runs one disruption reconcile. If the pass blocks on the moves' 15 s wait, it steps the fake clock
// past it.
func runDisruption() {
	GinkgoHelper()
	finished := atomic.Bool{}
	ExpectParallelized(
		func() { defer finished.Store(true); ExpectSingletonReconciled(ctx, disruptionController) },
		func() {
			Eventually(func() bool { return finished.Load() || env.Clock.HasWaiters() }, 10*time.Second).Should(BeTrue())
			if !finished.Load() {
				env.Clock.Step(31 * time.Second)
			}
			Eventually(finished.Load, 10*time.Second).Should(BeTrue())
		},
	)
}

func churnEvents(reason string) []string {
	var msgs []string
	recorder.ForEachEvent(func(evt karpevents.Event) {
		if evt.Reason == reason {
			msgs = append(msgs, evt.Message)
		}
	})
	return lo.Uniq(msgs)
}

var _ = Describe("Churn repro", func() {
	var general4x16, memory4x32, general8x32 *cloudprovider.InstanceType
	var nodePool *v1.NodePool

	BeforeEach(func() {
		// Prices are us-east-1 on-demand list prices for m5.xlarge, r5.xlarge and m5.2xlarge.
		general4x16 = churnInstanceType("general-4x16", "4", "16Gi", 0.192)
		memory4x32 = churnInstanceType("memory-4x32", "4", "32Gi", 0.252)
		general8x32 = churnInstanceType("general-8x32", "8", "32Gi", 0.384)
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{general4x16, memory4x32, general8x32}
		ExpectSingletonReconciled(ctx, pricingController)

		disruptionController = newController(env.Client, prov, queue, true)
		nodePool = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: "default"},
			Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
				ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
				Budgets:             []v1.Budget{{Nodes: "100%"}},
				ConsolidateAfter:    v1.MustParseNillableDuration("30s"),
			}},
		})
	})

	It("launches N for P, then replaces A and N with C, evicting P; a joint move launches one node", func() {
		report := func(format string, a ...any) {
			line := fmt.Sprintf(format, a...)
			fmt.Fprintln(GinkgoWriter, "CHURN "+line)
			AddReportEntry("churn", line)
		}

		// ---- Step 1: A exists with its pods bound; P is pending and does not fit on A. ----
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		owner := []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID,
			Controller: lo.ToPtr(true), BlockOwnerDeletion: lo.ToPtr(true)}}
		aPods := test.Pods(2, test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: owner},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("4Gi")}}})
		podP := test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Name: "pod-p", OwnerReferences: owner},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("12Gi")}}})

		ncA, nodeA := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: general4x16.Name,
				v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone:       churnZone,
			}},
			Status: v1.NodeClaimStatus{Allocatable: general4x16.Allocatable(), Capacity: general4x16.Capacity},
		})
		// A is long-lived: its consolidateAfter has long since elapsed.
		ncA.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		ExpectApplied(ctx, env.Client, nodePool, ncA, nodeA, aPods[0], aPods[1])
		ExpectManualBinding(ctx, env.Client, aPods[0], nodeA)
		ExpectManualBinding(ctx, env.Client, aPods[1], nodeA)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
			[]*corev1.Node{nodeA}, []*v1.NodeClaim{ncA})
		ExpectApplied(ctx, env.Client, podP)

		aFree := resources.Subtract(general4x16.Allocatable(), resources.RequestsForPods(aPods...))
		Expect(resources.Fits(resources.RequestsForPods(podP), aFree)).To(BeFalse(), "P must not fit in A's unrequested capacity")
		report("step1: A=%s ($%.3f) holds %d pods requesting %v; P requests %v; A free %s memory",
			general4x16.Name, churnPrice(general4x16), len(aPods), resources.String(resources.RequestsForPods(aPods...)),
			resources.String(resources.RequestsForPods(podP)), lo.ToPtr(aFree[corev1.ResourceMemory]).String())

		// ---- Step 1b: while P is pending, consolidation already sees the joint move (it simulates pending pods)
		// but rejects it, because it prices the replacement only against A, not against the N that provisioning is
		// about to launch. ----
		nodePoolMap, nodePoolToInstanceTypesMap, err := disruption.BuildNodePoolMap(ctx, env.Client, cloudProvider)
		Expect(err).ToNot(HaveOccurred())
		pdbs, err := pdb.NewLimits(ctx, env.Client)
		Expect(err).ToNot(HaveOccurred())
		candA, err := disruption.NewCandidate(ctx, env.Client, recorder, env.Clock, ExpectStateNodeExists(cluster, nodeA), pdbs,
			nodePoolMap, nodePoolToInstanceTypesMap, queue, disruption.GracefulDisruptionClass)
		Expect(err).ToNot(HaveOccurred())
		simA, err := disruption.SimulateScheduling(ctx, env.Client, cluster, prov, env.Clock, recorder,
			[]pscheduling.Options{pscheduling.IsConsolidationSimulation}, disruption.SimulationOptions{}, candA)
		Expect(err).ToNot(HaveOccurred())
		Expect(simA.NewNodeClaims).To(HaveLen(1))
		simAPods := lo.Map(simA.NewNodeClaims[0].Pods, func(p *corev1.Pod, _ int) string { return p.Name })
		Expect(simAPods).To(ConsistOf(podP.Name, aPods[0].Name, aPods[1].Name), "the joint move is in consolidation's simulation")
		simAOptions := lo.Map(simA.NewNodeClaims[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
		Expect(simAOptions[0]).To(Equal(memory4x32.Name))
		report("step1b: consolidation simulation of deleting A (P pending) -> 1 new NodeClaim for %v, options %v", simAPods, simAOptions)

		runDisruption()
		Expect(queue.GetMoves()).To(BeEmpty(), "consolidation does not act on A while P is pending")
		unconsolidatable := churnEvents(karpevents.Unconsolidatable)
		report("step1b: disruption with P pending -> no command; Unconsolidatable events: %v", unconsolidatable)
		Expect(unconsolidatable).To(ContainElement("Can't replace with a cheaper node"))
		recorder.Reset()

		// ---- Step 2: the provisioner creates exactly one NodeClaim N, for P only. ----
		results, err := prov.Schedule(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(results.NewNodeClaims).To(HaveLen(1))
		Expect(results.NewNodeClaims[0].Pods).To(HaveLen(1))
		Expect(results.NewNodeClaims[0].Pods[0].Name).To(Equal(podP.Name))
		for _, en := range results.ExistingNodes {
			Expect(en.Pods).To(BeEmpty(), "provisioning places nothing on existing nodes")
		}
		nOptions := lo.Map(results.NewNodeClaims[0].InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
		ncNName, err := prov.Create(ctx, results.NewNodeClaims[0], provisioning.WithReason(metrics.ProvisionedReason))
		Expect(err).ToNot(HaveOccurred())
		ncN := &v1.NodeClaim{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: ncNName}, ncN)).To(Succeed())
		ncN, nodeN := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, ncN)
		Expect(nodeN).ToNot(BeNil())
		nType := ncN.Labels[corev1.LabelInstanceTypeStable]
		Expect(nType).To(Equal(general4x16.Name))
		Expect(lo.Filter(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim, _ int) bool { return nc.Name != ncA.Name })).To(HaveLen(1))
		report("step2: provisioner created 1 NodeClaim N=%s for [P]; options=%v; launched %s ($%.3f)",
			ncN.Name, nOptions, nType, churnPrice(general4x16))

		// ---- Step 3: N registers and initializes, P binds to N, consolidateAfter elapses, consolidation runs. ----
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController,
			[]*corev1.Node{nodeN}, []*v1.NodeClaim{ncN})
		ExpectManualBinding(ctx, env.Client, podP, nodeN)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(nodeN))

		// The real NodeClaim disruption controller sets Consolidatable once consolidateAfter (30 s) has elapsed since
		// N initialized.
		ncDisruption := nodeclaimdisruption.NewController(env.Clock, env.Client, cloudProvider)
		ExpectObjectReconciled(ctx, env.Client, ncDisruption, ncN)
		ncN = ExpectExists(ctx, env.Client, ncN)
		Expect(ncN.StatusConditions().Get(v1.ConditionTypeConsolidatable).IsTrue()).To(BeFalse(), "N is inside consolidateAfter")
		env.Clock.Step(31 * time.Second)
		ExpectObjectReconciled(ctx, env.Client, ncDisruption, ncN)
		ncN = ExpectExists(ctx, env.Client, ncN)
		Expect(ncN.StatusConditions().Get(v1.ConditionTypeConsolidatable).IsTrue()).To(BeTrue(), "N is consolidatable after consolidateAfter")
		ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(ncN))
		cluster.MarkUnconsolidated()

		runDisruption()
		for _, m := range churnEvents(karpevents.ConsolidationRejected) {
			report("step3: rejected: %s", m)
		}
		cmds := queue.GetMoves()
		Expect(cmds).To(HaveLen(1))
		cmd := cmds[0]
		Expect(cmd.Decision()).To(Equal(disruption.ReplaceDecision))
		Expect(lo.Map(cmd.Sources(), func(c *disruption.Candidate, _ int) string { return c.Name() })).
			To(ConsistOf(nodeA.Name, nodeN.Name))
		Expect(cmd.Launches()).To(HaveLen(1))
		method := cmd.ConsolidationType()
		Expect(cmd.ConsolidationType()).To(Equal(disruption.MultiNodeConsolidationType.Name))

		cOptions := cmd.Launches()[0].InstanceTypeOptions
		cNames := lo.Map(cOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
		Expect(cNames).To(Equal([]string{memory4x32.Name}), "only types cheaper than A+N survive the price filter")
		cType := cOptions[0]
		cPods := lo.Map(cmd.Launches()[0].Pods, func(p *corev1.Pod, _ int) string { return p.Name })
		Expect(cPods).To(ConsistOf(aPods[0].Name, aPods[1].Name, podP.Name))

		// Evictions: every reschedulable pod bound to a candidate node.
		podList := &corev1.PodList{}
		Expect(env.Client.List(ctx, podList)).To(Succeed())
		evicted := lo.FilterMap(podList.Items, func(p corev1.Pod, _ int) (string, bool) {
			return p.Name, p.Spec.NodeName == nodeA.Name || p.Spec.NodeName == nodeN.Name
		})
		Expect(evicted).To(ConsistOf(aPods[0].Name, aPods[1].Name, podP.Name))
		Expect(evicted).To(ContainElement(podP.Name), "P, which just started on N, would be evicted")

		// The queue has already created C's NodeClaim (createReplacementNodeClaims) and tainted A and N.
		ncC, ok := lo.Find(ExpectNodeClaims(ctx, env.Client), func(nc *v1.NodeClaim) bool { return nc.Name != ncA.Name && nc.Name != ncN.Name })
		Expect(ok).To(BeTrue(), "replacement NodeClaim C was created")
		report("step3: method=%s decision=%s candidates=[A,N] (source $%.3f) -> C options=%v ($%.3f), C NodeClaim=%s; pods on C=%v; evicted=%v; estimated savings $%.3f",
			method, cmd.Decision(), cmd.SourceCost(), cNames, churnPrice(cType), ncC.Name, cPods, evicted, cmd.Savings())

		// ---- Step 4: compare with the single-planner alternative. ----
		typeB := cheapestFitting(cloudProvider.InstanceTypes, append([]*corev1.Pod{podP}, aPods...)...)
		Expect(typeB).ToNot(BeNil())
		priceA, priceN, priceC, priceB := churnPrice(general4x16), churnPrice(general4x16), churnPrice(cType), churnPrice(typeB)

		observedLaunches, jointLaunches := 2, 1                       // N and C, vs B
		observedEvictions, jointEvictions := len(evicted), len(aPods) // A's pods + P, vs A's pods
		observedPBinds, jointPBinds := 2, 1                           // N then C, vs B
		observedEnd, jointEnd := priceC, priceB                       // $/h of the end state
		jointSavingsVsObservedPeak := priceA + priceN - priceB

		Expect(jointEnd).To(BeNumerically("<=", observedEnd))
		Expect(jointLaunches).To(BeNumerically("<", observedLaunches))
		Expect(jointEvictions).To(BeNumerically("<", observedEvictions))
		Expect(jointSavingsVsObservedPeak).To(BeNumerically(">", 0))
		report("step4: observed: launches=%d (N %s, C %s) evictions=%d binds-of-P=%d end=$%.3f/h (peak A+N=$%.3f/h, plus A+N+C=$%.3f/h while C launches)",
			observedLaunches, nType, cType.Name, observedEvictions, observedPBinds, observedEnd, priceA+priceN, priceA+priceN+priceC)
		report("step4: joint move: launches=%d (B %s) evictions=%d binds-of-P=%d end=$%.3f/h (peak A+B=$%.3f/h); A+N-B=$%.3f/h",
			jointLaunches, typeB.Name, jointEvictions, jointPBinds, jointEnd, priceA+priceB, jointSavingsVsObservedPeak)
	})
})
