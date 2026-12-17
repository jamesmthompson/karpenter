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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// These specs model a fleet where every workload is a 2-replica Deployment with a hard zone spread
// (maxSkew=1, minDomains=2, DoNotSchedule), so the two replicas of one Deployment never share a zone.
// Three small nodes can be merged into one larger node that costs less than the three combined, but only if
// all of their pods can land on the single replacement node without breaking their zone spread.
var _ = Describe("MultiNodeConsolidation with zone-spread pods", func() {
	var (
		nodePool     *v1.NodePool
		rs           *appsv1.ReplicaSet
		small, large *cloudprovider.InstanceType
		zones        = []string{"test-zone-1", "test-zone-2", "test-zone-3"}
		anchors      map[string]*corev1.Node
	)

	offerings := func(price float64) []cloudprovider.Offering {
		out := []cloudprovider.Offering{}
		for _, z := range zones {
			out = append(out, cloudprovider.Offering{
				Available:  true,
				Compatible: true,
				Requirements: scheduling.NewLabelRequirements(map[string]string{
					v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
					corev1.LabelTopologyZone: z,
				}),
				Price: price,
			})
		}
		return out
	}

	zoneSpread := func(app string) []corev1.TopologySpreadConstraint {
		return []corev1.TopologySpreadConstraint{{
			TopologyKey:       corev1.LabelTopologyZone,
			MaxSkew:           1,
			MinDomains:        new(int32(2)),
			WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}},
		}}
	}

	owner := func() []metav1.OwnerReference {
		return []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID,
			Controller: new(true), BlockOwnerDeletion: new(true),
		}}
	}

	// makeNode returns a registered, consolidatable node of the given instance type in the given zone.
	makeNode := func(it *cloudprovider.InstanceType, zone string, cpu, memory string) (*v1.NodeClaim, *corev1.Node) {
		nc, n := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: it.Name,
				v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone:       zone,
			}},
			Status: v1.NodeClaimStatus{Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse(cpu),
				corev1.ResourceMemory: resource.MustParse(memory),
				corev1.ResourcePods:   resource.MustParse("110"),
			}},
		})
		nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		return nc, n
	}

	// partnerZone is where the second replica of a Deployment lives: the zone after the first replica's zone.
	partnerZone := func(zone string) string {
		for i, z := range zones {
			if z == zone {
				return zones[(i+1)%len(zones)]
			}
		}
		panic("unknown zone " + zone)
	}

	// setup creates one small candidate node per entry of candidateZones. Candidate i runs replica 1 of Deployment
	// i, and the other replica runs on an anchor node in a different zone. Anchors hold a do-not-disrupt pod and
	// have no spare room, so they are neither candidates nor a place for the candidates' pods to move.
	// deletionCosts orders the candidates: a lower pod-deletion-cost gives a lower disruption cost, so the node
	// sorts earlier in the multi-node candidate list.
	setup := func(candidateZones []string, deletionCosts []int) {
		ExpectApplied(ctx, env.Client, nodePool, rs)
		anchors = map[string]*corev1.Node{}
		var nodeClaims []*v1.NodeClaim
		var nodes []*corev1.Node
		for _, z := range zones {
			nc, n := makeNode(small, z, "1", "8Gi")
			ExpectApplied(ctx, env.Client, nc, n)
			anchors[z] = n
			nodeClaims = append(nodeClaims, nc)
			nodes = append(nodes, n)
			filler := test.Pod(test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: owner(),
					Annotations:     map[string]string{v1.DoNotDisruptAnnotationKey: "true"},
				},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}},
			})
			ExpectApplied(ctx, env.Client, filler)
			ExpectManualBinding(ctx, env.Client, filler, n)
		}
		for i, z := range candidateZones {
			app := fmt.Sprintf("ctl-%d", i)
			nc, n := makeNode(small, z, "2500m", "8Gi")
			ExpectApplied(ctx, env.Client, nc, n)
			nodeClaims = append(nodeClaims, nc)
			nodes = append(nodes, n)

			// replica 1: 2 vCPU, on the candidate node
			p1 := test.Pod(test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					Labels:          map[string]string{"app": app},
					OwnerReferences: owner(),
					Annotations:     map[string]string{corev1.PodDeletionCost: fmt.Sprint(deletionCosts[i])},
				},
				ResourceRequirements:      corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}},
				TopologySpreadConstraints: zoneSpread(app),
			})
			// replica 2: small, on the anchor in another zone, and not disruptable
			p2 := test.Pod(test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					Labels:          map[string]string{"app": app},
					OwnerReferences: owner(),
					Annotations:     map[string]string{v1.DoNotDisruptAnnotationKey: "true"},
				},
				ResourceRequirements:      corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m")}},
				TopologySpreadConstraints: zoneSpread(app),
			})
			ExpectApplied(ctx, env.Client, p1, p2)
			ExpectManualBinding(ctx, env.Client, p1, n)
			ExpectManualBinding(ctx, env.Client, p2, anchors[partnerZone(z)])
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, nodeClaims)
	}

	BeforeEach(func() {
		small = fake.NewInstanceType("small", fake.WithOfferings(offerings(1.0)...),
			fake.WithResources(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi"), corev1.ResourcePods: resource.MustParse("110")}))
		large = fake.NewInstanceType("large", fake.WithOfferings(offerings(2.0)...),
			fake.WithResources(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("16Gi"), corev1.ResourcePods: resource.MustParse("110")}))
		// Each node loses 1.5 vCPU to system daemons whatever its size, like the DaemonSet and system overhead on a
		// real node. A small node has 2.5 vCPU left and a large node 6.5, so 3 full small nodes fit on 1 large node.
		for _, it := range []*cloudprovider.InstanceType{small, large} {
			it.Overhead = &cloudprovider.InstanceTypeOverhead{KubeReserved: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1500m")}}
		}
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{small, large}
		ExpectSingletonReconciled(ctx, pricingController)

		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			Budgets:             []v1.Budget{{Nodes: "5"}},
		}}})
		rs = test.ReplicaSet()
	})

	// Prefixes are tried by binary search over the sorted candidate list, so with 5 candidates the first prefix
	// tried is 3 nodes, which is the smallest group that costs less on one large node than on 3 small ones.
	It("merges the first 3 candidates into 1 large node when they are in the same zone", func() {
		setup([]string{"test-zone-1", "test-zone-1", "test-zone-1", "test-zone-2", "test-zone-3"}, []int{0, 1, 2, 3, 4})
		ExpectSingletonReconciled(ctx, disruptionController)

		cmds := queue.GetCommands()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Candidates).To(HaveLen(3))
		Expect(cmds[0].Replacements).To(HaveLen(1))
	})

	It("does not merge the first 3 candidates when they are in 3 different zones", func() {
		// Each Deployment's other replica is in the next zone, so no single zone can take all three pods
		// without putting two replicas of one Deployment in the same zone.
		setup([]string{"test-zone-1", "test-zone-2", "test-zone-3", "test-zone-1", "test-zone-2"}, []int{0, 1, 2, 3, 4})
		ExpectSingletonReconciled(ctx, disruptionController)

		Expect(queue.GetCommands()).To(BeEmpty())
	})

	It("finds 3 same-zone candidates that are not at the front of the sorted list", Label("fails-on-main"), func() {
		// Candidates 0 and 1 are the cheapest to disrupt and sit in other zones. Candidates 2-4 are in
		// test-zone-1 and could be merged, but multi-node only tries prefixes of the sorted list.
		setup([]string{"test-zone-2", "test-zone-3", "test-zone-1", "test-zone-1", "test-zone-1"}, []int{0, 1, 2, 3, 4})
		ExpectSingletonReconciled(ctx, disruptionController)

		cmds := queue.GetCommands()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Candidates).To(HaveLen(3))
	})

	It("merges exactly 3 same-zone candidates", Label("fails-on-main"), func() {
		// With 3 candidates the first prefix tried is 2 nodes. Two small nodes cost the same as one large node,
		// so that prefix is rejected, and the search then only tries smaller prefixes and never reaches 3.
		setup([]string{"test-zone-1", "test-zone-1", "test-zone-1"}, []int{0, 1, 2})
		ExpectSingletonReconciled(ctx, disruptionController)

		cmds := queue.GetCommands()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Candidates).To(HaveLen(3))
	})

	It("merges the first 3 of 4 same-zone candidates", func() {
		// Control for the previous spec: with 4 candidates the first prefix tried is 3 nodes.
		setup([]string{"test-zone-1", "test-zone-1", "test-zone-1", "test-zone-1"}, []int{0, 1, 2, 3})
		ExpectSingletonReconciled(ctx, disruptionController)

		cmds := queue.GetCommands()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Candidates).To(HaveLen(3))
	})

	It("finds the merge when the search is given only the candidates from one zone", func() {
		// Same node layout as the "not at the front" spec, but the candidate list is cut to test-zone-1
		// before the search, which is what a zone-local multi-node search would do.
		setup([]string{"test-zone-2", "test-zone-3", "test-zone-1", "test-zone-1", "test-zone-1", "test-zone-1"}, []int{0, 1, 2, 3, 4, 5})
		c := disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue)
		m := disruption.NewMultiNodeConsolidation(c, disruption.WithValidator(NewTestMultiConsolidationValidator(nodePool)))
		budgets, err := disruption.BuildDisruptionBudgetMapping(ctx, cluster, env.Clock, env.Client, cloudProvider, recorder, m.Reason())
		Expect(err).ToNot(HaveOccurred())
		all, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, m.ShouldDisrupt, m.Class(), queue)
		Expect(err).ToNot(HaveOccurred())
		Expect(all).To(HaveLen(6))

		sameZone := lo.Filter(all, func(cd *disruption.Candidate, _ int) bool {
			return cd.Node.Labels[corev1.LabelTopologyZone] == "test-zone-1"
		})
		Expect(sameZone).To(HaveLen(4))
		cmds, err := m.ComputeCommands(ctx, budgets, sameZone...)
		Expect(err).ToNot(HaveOccurred())
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Candidates).To(HaveLen(3))
		Expect(cmds[0].Replacements).To(HaveLen(1))

		// the same call on the unfiltered list finds nothing
		m2 := disruption.NewMultiNodeConsolidation(c, disruption.WithValidator(NewTestMultiConsolidationValidator(nodePool)))
		cmds, err = m2.ComputeCommands(ctx, budgets, all...)
		Expect(err).ToNot(HaveOccurred())
		Expect(cmds).To(BeEmpty())
	})
})
