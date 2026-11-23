package disruption_test

// Reproduces the Consolidation Invalidation mechanism against upstream code:
// a correct delete in NodePool "main" is thrown away by validation because a
// pod in an unrelated NodePool "ci" is pending during the 15-second wait.
//
// Modeled on the "TTL" context in consolidation_test.go ("should wait for the
// node TTL for non-empty nodes before consolidating" and "should not
// consolidate if the action becomes invalid during the node TTL wait"), using
// the real validator (NewMethodsWithRealValidator).

import (
	"fmt"
	"regexp"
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
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	karpevents "sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

type ciPod int

const (
	ciNone          ciPod = iota // no CI activity during the wait
	ciNeedsNewNode               // CI pod pending, no NodeClaim yet (inside provisioning's batch window)
	ciFitsExisting               // CI pod pending, fits on an existing initialized CI node
	ciHasInFlightNC              // CI pod pending, provisioning already created its NodeClaim (no Node yet)
)

type reproOutcome struct {
	cmds             []*disruption.Command
	rejectionReasons []string // parsed "reason: X" from ConsolidationRejected events
	rejectionMsgs    []string
}

var rejectionReasonRE = regexp.MustCompile(`reason: (\w+) \(`)

var _ = Describe("Invalidation repro", func() {
	var mainPool, ciPool *v1.NodePool
	var nodeClaims []*v1.NodeClaim
	var nodes []*corev1.Node
	appLabels := map[string]string{"app": "main"}

	instanceLabels := func(pool string) map[string]string {
		return map[string]string{
			v1.NodePoolLabelKey:            pool,
			corev1.LabelInstanceTypeStable: leastExpensiveInstance.Name,
			v1.CapacityTypeLabelKey:        leastExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
			corev1.LabelTopologyZone:       leastExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
		}
	}
	resources := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}

	BeforeEach(func() {
		// The suite BeforeEach has already reset cluster state, the queue, the recorder and the provisioner.
		disruptionController = disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, queue, clusterCost,
			disruption.WithMethods(NewMethodsWithRealValidator()...))
		mainPool = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: "main"},
			Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
				ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
				Budgets:             []v1.Budget{{Nodes: "100%"}},
				ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			}},
		})
		ciPool = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: "ci"},
			Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
				ConsolidationPolicy: v1.ConsolidationPolicyWhenEmpty,
				ConsolidateAfter:    v1.MustParseNillableDuration("Never"),
			}},
		})
		// Both main nodes are the cheapest on-demand type, with 32 cpu allocatable. The three app pods have no
		// requests, so all of them fit on either node. Deleting both would need a replacement of the same (or an
		// equally priced) type, which multi-node consolidation filters out (filterOutSameInstanceType), so the only
		// valid action is single-node consolidation deleting the one-pod node (nodes[1]).
		nodeClaims, nodes = test.NodeClaimsAndNodes(2, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: instanceLabels(mainPool.Name)},
			Status:     v1.NodeClaimStatus{Allocatable: resources, Capacity: resources},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
	})

	run := func(ci ciPod) reproOutcome {
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		// The app pods are pinned to NodePool "main". Without this, an initialized, untainted CI node is a valid
		// destination for them, and multi-node consolidation deletes BOTH main nodes onto the CI node (observed).
		pods := test.Pods(3, test.PodOptions{NodeSelector: map[string]string{v1.NodePoolLabelKey: mainPool.Name}, ObjectMeta: metav1.ObjectMeta{Labels: appLabels,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID,
				Controller: lo.ToPtr(true), BlockOwnerDeletion: lo.ToPtr(true)}}}})
		ExpectApplied(ctx, env.Client, mainPool, ciPool, pods[0], pods[1], pods[2], nodeClaims[0], nodes[0], nodeClaims[1], nodes[1])
		ExpectManualBinding(ctx, env.Client, pods[0], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[1], nodes[0])
		ExpectManualBinding(ctx, env.Client, pods[2], nodes[1])
		stateNodes := []*corev1.Node{nodes[0], nodes[1]}
		stateClaims := []*v1.NodeClaim{nodeClaims[0], nodeClaims[1]}

		var ciNodeClaim *v1.NodeClaim
		var ciNode *corev1.Node
		if ci == ciFitsExisting || ci == ciHasInFlightNC {
			ciNodeClaim, ciNode = test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: instanceLabels(ciPool.Name)},
				Status:     v1.NodeClaimStatus{Allocatable: resources, Capacity: resources},
			})
			if ci == ciFitsExisting {
				ExpectApplied(ctx, env.Client, ciNodeClaim, ciNode)
				stateNodes = append(stateNodes, ciNode)
				stateClaims = append(stateClaims, ciNodeClaim)
			}
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, stateNodes, stateClaims)
		if ci == ciHasInFlightNC {
			// Launched but not yet registered: a NodeClaim in cluster state with no Node.
			ExpectApplied(ctx, env.Client, ciNodeClaim)
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(ciNodeClaim))
			sn, ok := lo.Find(cluster.DeepCopyNodes(), func(n *state.StateNode) bool { return n.NodeClaim != nil && n.NodeClaim.Name == ciNodeClaim.Name })
			Expect(ok).To(BeTrue(), "in-flight CI NodeClaim should be in cluster state")
			Expect(sn.Node).To(BeNil(), "in-flight CI NodeClaim should have no Node")
		}

		finished := atomic.Bool{}
		ExpectParallelized(
			func() { defer finished.Store(true); ExpectSingletonReconciled(ctx, disruptionController) },
			func() {
				// wait for the controller to block on the 15s validation wait
				Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
				Expect(finished.Load()).To(BeFalse())
				ExpectExists(ctx, env.Client, nodeClaims[0])
				ExpectExists(ctx, env.Client, nodeClaims[1])
				if ci != ciNone {
					// a CI job's pod arrives during the 15-second wait
					ExpectApplied(ctx, env.Client, test.UnschedulablePod(test.PodOptions{
						NodeSelector:         map[string]string{v1.NodePoolLabelKey: ciPool.Name},
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
					}))
				}
				env.Clock.Step(31 * time.Second)
				Eventually(finished.Load, 10*time.Second).Should(BeTrue())
			},
		)

		out := reproOutcome{cmds: queue.GetCommands()}
		recorder.ForEachEvent(func(evt karpevents.Event) {
			if evt.Reason != karpevents.ConsolidationRejected {
				return
			}
			out.rejectionMsgs = append(out.rejectionMsgs, evt.Message)
			if m := rejectionReasonRE.FindStringSubmatch(evt.Message); m != nil {
				out.rejectionReasons = append(out.rejectionReasons, m[1])
			}
		})
		for _, c := range out.cmds {
			fmt.Fprintf(GinkgoWriter, "REPRO command: decision=%s candidates=%v replacements=%d\n", c.Decision(),
				lo.Map(c.Candidates, func(cd *disruption.Candidate, _ int) string { return cd.Name() }), len(c.Replacements))
		}
		for _, m := range out.rejectionMsgs {
			fmt.Fprintf(GinkgoWriter, "REPRO rejected: %s\n", m)
		}
		return out
	}

	expectSingleNodeDelete := func(out reproOutcome) {
		Expect(out.cmds).To(HaveLen(1))
		Expect(out.cmds[0].Decision()).To(Equal(disruption.DeleteDecision))
		Expect(out.cmds[0].Replacements).To(BeEmpty())
		Expect(out.cmds[0].Candidates).To(HaveLen(1))
		Expect(out.cmds[0].Candidates[0].Name()).To(Equal(nodes[1].Name))
		Expect(out.rejectionReasons).To(BeEmpty())
	}

	It("executes the delete when nothing else happens", func() {
		expectSingleNodeDelete(run(ciNone))
	})
	It("throws away the delete when an unrelated CI pod is pending without a NodeClaim", func() {
		out := run(ciNeedsNewNode)
		Expect(out.cmds).To(BeEmpty())
		Expect(out.rejectionReasons).ToNot(BeEmpty())
		AddReportEntry("rejection reason", out.rejectionReasons[0])
		Expect(out.rejectionReasons).To(HaveEach("scheduling"))
	})
	It("executes the delete when the CI pod fits on an existing CI node", func() {
		expectSingleNodeDelete(run(ciFitsExisting))
	})
	It("executes the delete when provisioning already created the CI pod's NodeClaim", func() {
		expectSingleNodeDelete(run(ciHasInFlightNC))
	})
})
