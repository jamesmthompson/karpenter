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

// The Consolidation Invalidation scenario: a correct delete in NodePool "main" while a pod in an unrelated NodePool
// "ci" is pending during the 15-second wait. Upstream's validation threw the delete away; the planner's checks keep
// it. pkg/controllers/planner/repros_test.go runs the first two cases with a simplified test method; these run the
// disruption controller's own methods, whose moves wait 15 s (newRealController).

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
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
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
	moves            []*planner.Move
	rejectionReasons []string // parsed "reason: X" from ConsolidationRejected events
	rejectionMsgs    []string
}

var rejectionReasonRE = regexp.MustCompile(`reason: (\w+) \(`)

// expectReconciledWaiting runs one disruption reconcile whose moves wait. Once the pass blocks on the wait it calls
// during, then steps the clock past each wait until the pass ends.
func expectReconciledWaiting(during func()) {
	GinkgoHelper()
	finished := atomic.Bool{}
	ExpectParallelized(
		func() { defer finished.Store(true); ExpectSingletonReconciled(ctx, disruptionController) },
		func() {
			Eventually(env.Clock.HasWaiters, 10*time.Second).Should(BeTrue())
			Expect(finished.Load()).To(BeFalse())
			during()
			Eventually(func() bool {
				if env.Clock.HasWaiters() {
					env.Clock.Step(31 * time.Second)
				}
				return finished.Load()
			}, 10*time.Second, 10*time.Millisecond).Should(BeTrue())
		},
	)
}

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
		disruptionController = newRealController()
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
		// equally priced) type, which multi-node consolidation filters out, so the only valid action is single-node
		// consolidation deleting the one-pod node (nodes[1]).
		nodeClaims, nodes = test.NodeClaimsAndNodes(2, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: instanceLabels(mainPool.Name)},
			Status:     v1.NodeClaimStatus{Allocatable: resources, Capacity: resources},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
	})

	run := func(ci ciPod) reproOutcome {
		GinkgoHelper()
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		// The app pods are pinned to NodePool "main". Without this, an initialized, untainted CI node is a valid
		// destination for them, and multi-node consolidation deletes BOTH main nodes onto the CI node.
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
			sn, ok := lo.Find(cluster.ListNodes(), func(n *state.StateNode) bool { return n.NodeClaim != nil && n.NodeClaim.Name == ciNodeClaim.Name })
			Expect(ok).To(BeTrue(), "in-flight CI NodeClaim should be in cluster state")
			Expect(sn.Node).To(BeNil(), "in-flight CI NodeClaim should have no Node")
		}

		expectReconciledWaiting(func() {
			ExpectExists(ctx, env.Client, nodeClaims[0])
			ExpectExists(ctx, env.Client, nodeClaims[1])
			if ci != ciNone {
				// a CI job's pod arrives during the 15-second wait
				ExpectApplied(ctx, env.Client, test.UnschedulablePod(test.PodOptions{
					NodeSelector:         map[string]string{v1.NodePoolLabelKey: ciPool.Name},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
				}))
			}
		})

		out := reproOutcome{moves: steps().Moves()}
		recorder.ForEachEvent(func(evt karpevents.Event) {
			if evt.Reason != karpevents.ConsolidationRejected {
				return
			}
			out.rejectionMsgs = append(out.rejectionMsgs, evt.Message)
			if m := rejectionReasonRE.FindStringSubmatch(evt.Message); m != nil {
				out.rejectionReasons = append(out.rejectionReasons, m[1])
			}
		})
		for _, m := range out.moves {
			fmt.Fprintf(GinkgoWriter, "REPRO move: decision=%s sources=%v launches=%d\n", m.Decision(),
				lo.Map(m.Sources(), func(c *planner.Candidate, _ int) string { return c.Name() }), len(m.Launches()))
		}
		for _, m := range out.rejectionMsgs {
			fmt.Fprintf(GinkgoWriter, "REPRO rejected: %s\n", m)
		}
		return out
	}

	expectSingleNodeDelete := func(out reproOutcome) {
		GinkgoHelper()
		Expect(out.moves).To(HaveLen(1))
		Expect(out.moves[0].Decision()).To(Equal(planner.DeleteDecision))
		Expect(out.moves[0].Launches()).To(BeEmpty())
		Expect(out.moves[0].Sources()).To(HaveLen(1))
		Expect(out.moves[0].Sources()[0].Name()).To(Equal(nodes[1].Name))
		Expect(out.rejectionReasons).To(BeEmpty())
	}

	It("executes the delete when nothing else happens", func() {
		expectSingleNodeDelete(run(ciNone))
	})
	It("executes the delete when an unrelated CI pod is pending without a NodeClaim", func() {
		// Upstream's validation re-simulated the whole cluster and threw the delete away. The destinations check
		// simulates only the move's own pods and destinations, so the delete runs.
		expectSingleNodeDelete(run(ciNeedsNewNode))
	})
	It("executes the delete when the CI pod fits on an existing CI node", func() {
		expectSingleNodeDelete(run(ciFitsExisting))
	})
	It("executes the delete when provisioning already created the CI pod's NodeClaim", func() {
		expectSingleNodeDelete(run(ciHasInFlightNC))
	})
})
