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
	"fmt"
	"math/rand"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// The destinations check replays the record of its last simulation before simulating again (placementRecord). These
// specs make one kind of change to the cluster between a move's checks and compare what the replay decides with what
// is expected; the random ones make many changes, and shadow mode (instrumented builds) replays every kept record
// against every node, failing the spec on a replayed pod that doesn't fit there. Each kind of change a
// placement step reads has a case here (TestPlacementSteps in the scheduling package lists the steps).
var _ = Describe("Replaying the destinations check's record", func() {
	var nodePool *v1.NodePool
	var nodes []*corev1.Node
	var nodeClaims []*v1.NodeClaim
	var move *disruption.Move
	var sourcePods []*corev1.Pod
	var owner []metav1.OwnerReference

	cpu := func(q string) corev1.ResourceRequirements {
		return corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q)}}
	}
	// destinations are the nodes other than the move's source.
	destinations := func() []*corev1.Node {
		return lo.Filter(nodes, func(n *corev1.Node, _ int) bool { return n.Name != move.Sources()[0].Name() })
	}
	update := func(n *corev1.Node, f func(*corev1.Node)) {
		n = ExpectExists(ctx, env.Client, n)
		f(n)
		ExpectApplied(ctx, env.Client, n)
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
	}
	bind := func(n *corev1.Node, opts test.PodOptions) *corev1.Pod {
		opts.OwnerReferences = owner
		p := test.Pod(opts)
		ExpectApplied(ctx, env.Client, p)
		ExpectManualBinding(ctx, env.Client, p, n)
		ExpectPodsStateUpdated(p)
		return p
	}
	// regenerate is single-node consolidation's move, of node 0.
	regenerate := func(nodePool *v1.NodePool) *disruption.Move {
		GinkgoHelper()
		single := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).ToNot(BeEmpty())
		Expect(moves[0].Sources()[0].Name()).To(Equal(nodes[0].Name))
		return moves[0]
	}
	pend := func(opts test.PodOptions) *corev1.Pod {
		p := test.UnschedulablePod(opts)
		ExpectApplied(ctx, env.Client, p)
		ExpectPodsStateUpdated(p)
		return p
	}

	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaims, nodes = test.NodeClaimsAndNodes(4, v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		for _, nc := range nodeClaims {
			nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		}
		set := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, set)
		owner = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: set.Name, UID: set.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}
		ExpectApplied(ctx, env.Client, nodePool)
		for i := range nodes {
			ExpectApplied(ctx, env.Client, nodeClaims[i], nodes[i])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
		// Node 0 is the one to consolidate (1 cpu used); the others are three quarters full, with room for node 0's pods.
		sourcePods = []*corev1.Pod{bind(nodes[0], test.PodOptions{ResourceRequirements: cpu("500m")}), bind(nodes[0], test.PodOptions{ResourceRequirements: cpu("500m")})}
		for _, n := range nodes[1:] {
			// Their pods can't be disrupted, so node 0 is the only candidate.
			bind(n, test.PodOptions{ResourceRequirements: cpu("6"), ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})
		}

		move = regenerate(nodePool)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		resetCounters()
	})

	// The move keeps its planning simulation's record, so the check before step 1 replays it; the counters are reset
	// after that check. expectKept and expectSimulated say whether the check before step 2 kept the record or simulated.
	expectKept := func() {
		GinkgoHelper()
		expectCounter("destinations/kept", 1)
		expectCounter("destinations/simulations", 0)
	}
	// A failing check also runs again in shadow mode, simulating once more.
	expectSimulated := func() {
		GinkgoHelper()
		expectCounter("destinations/kept", 0)
		expectCounterAtLeast("destinations/simulations", 1)
	}

	It("keeps the record when nothing changed", func() {
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		expectKept()
	})
	It("keeps the record when a pod binds to a destination and leaves room", func() {
		for _, n := range destinations() {
			bind(n, test.PodOptions{ResourceRequirements: cpu("500m")})
		}
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		expectKept()
	})
	It("simulates when pods fill the destinations, and the simulation fails the move", func() {
		for _, n := range destinations() {
			bind(n, test.PodOptions{ResourceRequirements: cpu("1900m")})
		}
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).ToNot(Succeed())
		expectSimulated()
	})
	It("simulates when a destination gets a taint the pods don't tolerate", func() {
		for _, n := range destinations() {
			update(n, func(n *corev1.Node) {
				n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{Key: "example.com/dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule})
			})
		}
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).ToNot(Succeed())
		expectSimulated()
	})
	It("keeps the record when a destination's unrelated label changes", func() {
		for _, n := range destinations() {
			update(n, func(n *corev1.Node) { n.Labels["example.com/unrelated"] = "yes" })
		}
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		expectKept()
	})
	It("keeps the record when a small pending pod could take a destination's room", func() {
		pend(test.PodOptions{ResourceRequirements: cpu("1")})
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		expectKept()
	})
	It("keeps the record when the pending pods it placed are still pending", func() {
		for range 2 {
			pend(test.PodOptions{ResourceRequirements: cpu("1")})
		}
		move = regenerate(nodePool)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		resetCounters()
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		expectKept()
	})
	It("simulates when pending pods could take all of every destination's room", func() {
		for range 2 {
			pend(test.PodOptions{ResourceRequirements: cpu("1")})
		}
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		expectSimulated()
	})
	It("simulates when a destination is under consolidateAfter", func() {
		nodePool.Spec.Disruption.ConsolidateAfter = v1.MustParseNillableDuration("1h")
		ExpectApplied(ctx, env.Client, nodePool)
		for _, nc := range nodeClaims {
			nc = ExpectExists(ctx, env.Client, nc)
			nc.Status.LastPodEventTime = metav1.Now()
			ExpectApplied(ctx, env.Client, nc)
			ExpectReconcileSucceeded(ctx, nodeClaimStateController, client.ObjectKeyFromObject(nc))
		}
		_ = move.Check(ctx, nil, disruption.StepLaunch)
		expectCounter("destinations/kept", 0)
	})
	It("simulates when a DaemonSet that needs most of each node is added", func() {
		ExpectApplied(ctx, env.Client, test.DaemonSet(test.DaemonSetOptions{PodOptions: test.PodOptions{ResourceRequirements: cpu("1900m")}}))
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).ToNot(Succeed())
		expectSimulated()
	})
	It("simulates when a new pod appears on the source", func() {
		bind(nodes[0], test.PodOptions{ResourceRequirements: cpu("100m")})
		_ = move.Check(ctx, nil, disruption.StepLaunch)
		expectCounter("destinations/fallback/new source pod", 1)
	})
	// A pending pod the planning simulation couldn't place (it selects a label only the source has, and the simulation
	// removes the source) is in the record but not replayed. It binds to the source during the wait, so it is one of the move's
	// pods now: the check must simulate, and the simulation can't place it.
	It("simulates when a pending pod the record didn't place binds to the source", func() {
		update(nodes[0], func(n *corev1.Node) { n.Labels["example.com/only"] = "source" })
		p := test.UnschedulablePod(test.PodOptions{ResourceRequirements: cpu("100m"), ObjectMeta: metav1.ObjectMeta{OwnerReferences: owner},
			NodeSelector: map[string]string{"example.com/only": "source"}})
		ExpectApplied(ctx, env.Client, p)
		ExpectPodsStateUpdated(p)
		move = regenerate(nodePool)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		resetCounters()
		ExpectManualBinding(ctx, env.Client, p, nodes[0])
		ExpectPodsStateUpdated(p)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).ToNot(Succeed())
		// A failing check runs again in shadow mode, falling back again.
		expectCounterAtLeast("destinations/fallback/new source pod", 1)
	})
	// Two pending pods of 1 cpu that could land on every destination leave none the room for the move's pods. The replay
	// charges a pending pod to each destination it could land on after the scheduler's relaxation.
	It("simulates when pending pods could land on the destinations through their second required node-affinity term", func() {
		for range 2 {
			p := test.UnschedulablePod(test.PodOptions{ResourceRequirements: cpu("1")})
			p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"nowhere"}}}},
					{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{nodes[1].Labels[corev1.LabelTopologyZone]}}}},
				}}}}
			ExpectApplied(ctx, env.Client, p)
			ExpectPodsStateUpdated(p)
		}
		_ = move.Check(ctx, nil, disruption.StepLaunch)
		expectSimulated()
	})
	It("simulates when pending pods could land on the destinations by tolerating their PreferNoSchedule taint", func() {
		prefer := corev1.Taint{Key: "example.com/prefer", Value: "x", Effect: corev1.TaintEffectPreferNoSchedule}
		// A NodePool with a PreferNoSchedule taint makes the scheduler tolerate them in its last relaxation.
		nodePool.Spec.Template.Spec.Taints = []corev1.Taint{prefer}
		ExpectApplied(ctx, env.Client, nodePool)
		for _, n := range destinations() {
			update(n, func(n *corev1.Node) { n.Spec.Taints = append(n.Spec.Taints, prefer) })
		}
		// The move's pods tolerate the taint, so only the pending pods' relaxation matters.
		for _, p := range sourcePods {
			ExpectDeleted(ctx, env.Client, p)
			ExpectPodsStateUpdated(p)
		}
		for range 2 {
			bind(nodes[0], test.PodOptions{ResourceRequirements: cpu("500m"), Tolerations: []corev1.Toleration{{Key: prefer.Key, Operator: corev1.TolerationOpExists}}})
		}
		move = regenerate(nodePool)
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		resetCounters()
		for range 2 {
			pend(test.PodOptions{ResourceRequirements: cpu("1")})
		}
		_ = move.Check(ctx, nil, disruption.StepLaunch)
		expectSimulated()
	})

	Context("host ports and volume limits", func() {
		// The move's pods are replaced by ones with a host port and a volume each.
		BeforeEach(func() {
			csi := "csi.example.com"
			sc := test.StorageClass(test.StorageClassOptions{ObjectMeta: metav1.ObjectMeta{Name: "replay-sc"}, Provisioner: lo.ToPtr(csi)})
			ExpectApplied(ctx, env.Client, sc)
			for _, n := range nodes {
				ExpectApplied(ctx, env.Client, &storagev1.CSINode{ObjectMeta: metav1.ObjectMeta{Name: n.Name}, Spec: storagev1.CSINodeSpec{
					Drivers: []storagev1.CSINodeDriver{{Name: csi, NodeID: n.Name, Allocatable: &storagev1.VolumeNodeResources{Count: lo.ToPtr(int32(2))}}}}})
				ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(n))
			}
			for _, p := range sourcePods {
				ExpectDeleted(ctx, env.Client, p)
				ExpectPodsStateUpdated(p)
			}
			for i := range 2 {
				pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("replay-claim-%d", i)}, StorageClassName: lo.ToPtr(sc.Name)})
				ExpectApplied(ctx, env.Client, pvc)
				bind(nodes[0], test.PodOptions{ResourceRequirements: cpu("500m"), PersistentVolumeClaims: []string{pvc.Name},
					HostPorts: []int32{int32(8080 + i)}})
			}
			move = regenerate(nodePool)
			Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
			resetCounters()
		})
		It("keeps the record when nothing changed", func() {
			Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
			expectKept()
		})
		It("simulates when a pod using the same host port lands on every destination", func() {
			for _, n := range destinations() {
				bind(n, test.PodOptions{HostPorts: []int32{8080}})
			}
			_ = move.Check(ctx, nil, disruption.StepLaunch)
			expectCounter("destinations/kept", 0)
		})
		It("simulates when every destination's volumes reach their limit", func() {
			for _, n := range destinations() {
				for i := range 2 {
					pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%d", n.Name, i)}, StorageClassName: lo.ToPtr("replay-sc")})
					ExpectApplied(ctx, env.Client, pvc)
					bind(n, test.PodOptions{PersistentVolumeClaims: []string{pvc.Name}})
				}
			}
			_ = move.Check(ctx, nil, disruption.StepLaunch)
			expectCounter("destinations/kept", 0)
		})
	})

	Context("topology", func() {
		// Nodes 0 and 1 are in zone 1, 2 in zone 2 and 3 in zone 3. Only node 1 has room for node 0's pods; nodes 2 and 3
		// are full. Each case replaces node 0's pods with two pods with one kind of topology constraint.
		zone := func(i int) string { return fmt.Sprintf("test-zone-%d", i) }
		spread := map[string]string{"app": "spread"}
		BeforeEach(func() {
			for i, n := range nodes {
				// The kubelet sets the hostname label, which inverse anti-affinity reads.
				update(n, func(n *corev1.Node) {
					n.Labels[corev1.LabelTopologyZone] = zone(max(i, 1))
					n.Labels[corev1.LabelHostname] = n.Name
				})
			}
			for _, n := range nodes[2:] {
				bind(n, test.PodOptions{ResourceRequirements: cpu("1900m"), ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})
			}
			for _, p := range sourcePods {
				ExpectDeleted(ctx, env.Client, p)
				ExpectPodsStateUpdated(p)
			}
		})
		// moving replaces node 0's pods with two of opts, and plans and checks the move again.
		moving := func(opts test.PodOptions) {
			GinkgoHelper()
			opts.ResourceRequirements = cpu("500m")
			for range 2 {
				bind(nodes[0], opts)
			}
			move = regenerate(nodePool)
			Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
			resetCounters()
		}
		// matching binds a pod with labels to node i, which no move disrupts.
		matching := func(i int, labels map[string]string) *corev1.Pod {
			return bind(nodes[i], test.PodOptions{ResourceRequirements: cpu("10m"), ObjectMeta: metav1.ObjectMeta{Labels: labels,
				Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}}})
		}
		Context("spread", func() {
			var zone2 []*corev1.Pod
			BeforeEach(func() {
				// Zone 1 has no matching pod, zones 2 and 3 two each, so both moved pods fit in zone 1 with a skew of 1.
				zone2 = []*corev1.Pod{matching(2, spread), matching(2, spread)}
				matching(3, spread)
				matching(3, spread)
				moving(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: spread}, TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
					MaxSkew: 1, TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: corev1.DoNotSchedule,
					LabelSelector: &metav1.LabelSelector{MatchLabels: spread}}}})
			})
			It("keeps the record when nothing changed", func() {
				Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
				expectKept()
			})
			It("keeps the record when a zone-2 pod leaves, and the skew still allows zone 1", func() {
				ExpectDeleted(ctx, env.Client, zone2[0])
				ExpectPodsStateUpdated(zone2[0])
				Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
				expectKept()
			})
			It("simulates when both zone-2 pods leave, and the skew no longer allows both pods in zone 1", func() {
				for _, p := range zone2 {
					ExpectDeleted(ctx, env.Client, p)
					ExpectPodsStateUpdated(p)
				}
				Expect(move.Check(ctx, nil, disruption.StepLaunch)).ToNot(Succeed())
				expectCounter("destinations/kept", 0)
			})
			It("simulates when a pending pod the spread counts appears", func() {
				pend(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: spread}, NodeSelector: map[string]string{corev1.LabelTopologyZone: zone(3)}})
				_ = move.Check(ctx, nil, disruption.StepLaunch)
				expectCounter("destinations/kept", 0)
				expectCounter("destinations/fallback/competing pod", 1)
			})
		})
		// randomly makes many changes to the pods a topology counts, checking after each; shadow mode checks every kept
		// record.
		randomly := func(labels map[string]string) {
			r := rand.New(rand.NewSource(GinkgoRandomSeed()))
			var added []*corev1.Pod
			for i := 0; i < 30; i++ {
				switch r.Intn(4) {
				case 0, 1:
					added = append(added, matching(1+r.Intn(3), labels))
				case 2:
					if len(added) > 0 {
						k := r.Intn(len(added))
						ExpectDeleted(ctx, env.Client, added[k])
						ExpectPodsStateUpdated(added[k])
						added = append(added[:k], added[k+1:]...)
					}
				case 3:
					update(nodes[1+r.Intn(3)], func(n *corev1.Node) { n.Labels[corev1.LabelTopologyZone] = zone(1 + r.Intn(3)) })
				}
				_ = move.Check(ctx, nil, disruption.StepLaunch)
			}
		}
		It("agrees with shadow mode through random changes to the spread's pods and zones", func() {
			matching(2, spread)
			moving(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: spread}, TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
				MaxSkew: 1, TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: corev1.DoNotSchedule,
				LabelSelector: &metav1.LabelSelector{MatchLabels: spread}}}})
			randomly(spread)
		})
		Context("volume zones", func() {
			It("keeps the record while the volume may be anywhere, and simulates when it binds to another zone", func() {
				sc := test.StorageClass(test.StorageClassOptions{ObjectMeta: metav1.ObjectMeta{Name: "replay-wffc"}, Provisioner: lo.ToPtr("csi.example.com"),
					VolumeBindingMode: lo.ToPtr(storagev1.VolumeBindingWaitForFirstConsumer)})
				pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{ObjectMeta: metav1.ObjectMeta{Name: "replay-zonal"}, StorageClassName: lo.ToPtr(sc.Name)})
				ExpectApplied(ctx, env.Client, sc, pvc)
				moving(test.PodOptions{PersistentVolumeClaims: []string{pvc.Name}})
				Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
				expectKept()
				pv := test.PersistentVolume(test.PersistentVolumeOptions{ObjectMeta: metav1.ObjectMeta{Name: "replay-zonal-pv"}, Zones: []string{zone(2)}, StorageClassName: sc.Name})
				ExpectApplied(ctx, env.Client, pv)
				pvc = ExpectExists(ctx, env.Client, pvc)
				pvc.Spec.VolumeName = pv.Name
				ExpectApplied(ctx, env.Client, pvc)
				resetCounters()
				_ = move.Check(ctx, nil, disruption.StepLaunch)
				expectCounter("destinations/kept", 0)
			})
		})
		Context("affinity and anti-affinity", func() {
			anchor := map[string]string{"app": "anchor"}
			mover := map[string]string{"app": "mover"}
			It("keeps a zone affinity while the pod it needs stays in the zone, and simulates when it leaves", func() {
				a := matching(1, anchor)
				moving(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: mover}, PodRequirements: []corev1.PodAffinityTerm{{
					TopologyKey: corev1.LabelTopologyZone, LabelSelector: &metav1.LabelSelector{MatchLabels: anchor}}}})
				matching(2, anchor)
				Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
				expectKept()
				ExpectDeleted(ctx, env.Client, a)
				ExpectPodsStateUpdated(a)
				resetCounters()
				_ = move.Check(ctx, nil, disruption.StepLaunch)
				expectCounter("destinations/kept", 0)
			})
			It("simulates when a pod the moved pods' anti-affinity selects lands on the destination", func() {
				moving(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: mover}, PodAntiRequirements: []corev1.PodAffinityTerm{{
					TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: anchor}}}})
				matching(2, anchor)
				Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
				expectKept()
				matching(1, anchor)
				resetCounters()
				_ = move.Check(ctx, nil, disruption.StepLaunch)
				expectCounter("destinations/kept", 0)
			})
			It("simulates when a pod with anti-affinity to the moved pods lands on the destination", func() {
				moving(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: mover}})
				bind(nodes[1], test.PodOptions{ResourceRequirements: cpu("10m"), ObjectMeta: metav1.ObjectMeta{Labels: anchor,
					Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"}},
					PodAntiRequirements: []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: mover}}}})
				_ = move.Check(ctx, nil, disruption.StepLaunch)
				expectCounter("destinations/kept", 0)
			})
			It("simulates when a pending pod with anti-affinity to the moved pods appears", func() {
				moving(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: mover}})
				pend(test.PodOptions{ResourceRequirements: cpu("10m"), PodAntiRequirements: []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname,
					LabelSelector: &metav1.LabelSelector{MatchLabels: mover}}}})
				_ = move.Check(ctx, nil, disruption.StepLaunch)
				expectCounter("destinations/fallback/competing pod", 1)
			})
			It("agrees with shadow mode through random changes to the affinity's pods and zones", func() {
				matching(1, anchor)
				moving(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: mover}, PodRequirements: []corev1.PodAffinityTerm{{
					TopologyKey: corev1.LabelTopologyZone, LabelSelector: &metav1.LabelSelector{MatchLabels: anchor}}},
					PodAntiRequirements: []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: mover}}}})
				randomly(anchor)
			})
		})
	})

	// The random spec: many changes of the kinds above, each followed by the check before step 2. Shadow mode checks
	// every kept record.
	It("agrees with shadow mode through random changes", func() {
		r := rand.New(rand.NewSource(GinkgoRandomSeed()))
		var added []*corev1.Pod
		for i := 0; i < 40; i++ {
			dests := destinations()
			d := dests[r.Intn(len(dests))]
			switch r.Intn(9) {
			case 0, 1:
				added = append(added, bind(d, test.PodOptions{ResourceRequirements: cpu(lo.Sample([]string{"100m", "500m", "1"}))}))
			case 2:
				if len(added) > 0 {
					k := r.Intn(len(added))
					ExpectDeleted(ctx, env.Client, added[k])
					ExpectPodsStateUpdated(added[k])
					added = append(added[:k], added[k+1:]...)
				}
			case 3:
				opts := test.PodOptions{ResourceRequirements: cpu(lo.Sample([]string{"100m", "1"}))}
				if r.Intn(2) == 0 {
					opts.NodeSelector = map[string]string{corev1.LabelTopologyZone: "no-such-zone"}
				}
				added = append(added, pend(opts))
			case 4:
				update(d, func(n *corev1.Node) { n.Labels[fmt.Sprintf("example.com/label-%d", r.Intn(3))] = fmt.Sprint(i) })
			case 5:
				update(d, func(n *corev1.Node) {
					n.Spec.Taints = lo.Ternary(len(n.Spec.Taints) > 0, nil,
						[]corev1.Taint{{Key: "example.com/dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule}})
				})
			case 6:
				// A pod on another destination is resized.
				if len(added) > 0 {
					k := r.Intn(len(added))
					if p := ExpectExists(ctx, env.Client, added[k]); p.Spec.NodeName != "" {
						ExpectDeleted(ctx, env.Client, p)
						ExpectPodsStateUpdated(p)
						added[k] = bind(d, test.PodOptions{ResourceRequirements: cpu(lo.Sample([]string{"500m", "1"}))})
					}
				}
			case 7:
				// A pending pod the move's pods can't share a node with by its taints is irrelevant; one it can is not.
				added = append(added, pend(test.PodOptions{ResourceRequirements: cpu("1"), Tolerations: []corev1.Toleration{{Operator: corev1.TolerationOpExists}}}))
			case 8:
				ExpectApplied(ctx, env.Client, test.DaemonSet(test.DaemonSetOptions{PodOptions: test.PodOptions{ResourceRequirements: cpu(lo.Sample([]string{"100m", "500m"}))}}))
			}
			_ = move.Check(ctx, nil, disruption.StepLaunch)
		}
		expectCounterAtLeast("destinations/kept", 1)
	})
})

// A move that launches a NodeClaim: its pods are replayed on a new NodeClaim of the recorded NodePool, with the
// NodePool's template, limits, instance types and prices as they are then.
var _ = Describe("Replaying the record of a move that launches a NodeClaim", func() {
	var nodePool *v1.NodePool
	var move *disruption.Move
	cpu := func(q string) corev1.ResourceRequirements {
		return corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q)}}
	}
	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        mostExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs, nodePool, nodeClaim, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
		p := test.Pod(test.PodOptions{ResourceRequirements: cpu("1"), ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}}})
		ExpectApplied(ctx, env.Client, p)
		ExpectManualBinding(ctx, env.Client, p, node)
		ExpectPodsStateUpdated(p)

		single := disruption.NewSingleNodeConsolidation(disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue))
		candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, single.ShouldDisrupt, single.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		moves, err := single.Generate(ctx, map[string]int{nodePool.Name: 10}, candidates...)
		Expect(err).ToNot(HaveOccurred())
		Expect(moves).To(HaveLen(1))
		move = moves[0]
		Expect(move.Launches()).To(HaveLen(1))
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		resetCounters()
	})
	It("keeps the record when nothing changed", func() {
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		expectCounter("destinations/kept", 1)
	})
	It("simulates when the NodePool gets a taint the pods don't tolerate", func() {
		nodePool.Spec.Template.Spec.Taints = []corev1.Taint{{Key: "example.com/dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule}}
		ExpectApplied(ctx, env.Client, nodePool)
		_ = move.Check(ctx, nil, disruption.StepLaunch)
		expectCounter("destinations/kept", 0)
	})
	It("simulates when the NodePool's limits leave no room for the NodeClaim", func() {
		nodePool.Spec.Limits = v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
		ExpectApplied(ctx, env.Client, nodePool)
		_ = move.Check(ctx, nil, disruption.StepLaunch)
		expectCounter("destinations/kept", 0)
	})
	It("simulates when a pending pod could go on a new NodeClaim of the NodePool", func() {
		p := test.UnschedulablePod(test.PodOptions{ResourceRequirements: cpu("1")})
		ExpectApplied(ctx, env.Client, p)
		ExpectPodsStateUpdated(p)
		_ = move.Check(ctx, nil, disruption.StepLaunch)
		expectCounterAtLeast("destinations/fallback/competing pod", 1)
	})
	It("keeps the record when an existing node with room for the pods appears", func() {
		// Whether the pods now fit with no new node is a question of a cheaper move, which the checks leave to the next
		// planning simulation (README, "How a predicate is evaluated again").
		nc, n := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: leastExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:        leastExpensiveOffering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
				corev1.LabelTopologyZone:       leastExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
			}},
			Status: v1.NodeClaimStatus{Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourcePods: resource.MustParse("100")}},
		})
		ExpectApplied(ctx, env.Client, nc, n)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{n}, []*v1.NodeClaim{nc})
		Expect(move.Check(ctx, nil, disruption.StepLaunch)).To(Succeed())
		expectCounter("destinations/kept", 1)
	})
})
