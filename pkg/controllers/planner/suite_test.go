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

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"

	coreapis "sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/dynamicresources/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/controllers/state/informer"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
	"sigs.k8s.io/karpenter/pkg/state/prediction"
	"sigs.k8s.io/karpenter/pkg/state/virtualpods"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context
var env *test.Environment
var cloudProvider *fake.CloudProvider
var clusterCost *cost.ClusterCost
var pricingController *informer.PricingController
var recorder *test.EventRecorder
var cluster *state.Cluster
var nodeStateController *informer.NodeController
var nodeClaimStateController *informer.NodeClaimController
var prov *provisioning.Provisioner
var queue *disruption.Queue
var pl *planner.Planner
var disruptionController *disruption.Controller

func TestPlanner(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Planner")
}

var _ = BeforeSuite(func() {
	disruption.EnableShadowMode(true)
	env = test.NewEnvironment(test.WithCRDs(coreapis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	ctx = options.ToContext(ctx, test.Options())
	cloudProvider = fake.NewCloudProvider()
	clusterCost = cost.NewClusterCost(ctx, cloudProvider, env.Client)
	pricingController = informer.NewPricingController(env.Client, cloudProvider, clusterCost)
	recorder = test.NewEventRecorder()
	cluster = state.NewCluster(env.Clock, env.Client, cloudProvider)
	nodeStateController = informer.NewNodeController(env.Client, cluster)
	nodeClaimStateController = informer.NewNodeClaimController(env.Client, cloudProvider, cluster, clusterCost)
})

var _ = AfterSuite(func() {
	fmt.Printf("shadow mode: %d reused values and results compared with fresh ones, %d mismatches\n", shadowCompared, shadowFailed)
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

// shadowCompared and shadowFailed count, over the suite, the reused values and check results shadow mode recomputed,
// and the specs that recorded a mismatch.
var shadowCompared, shadowFailed int64

// expectNoShadowMismatches fails a spec in which a value or check result reused by the view or a move differed from a
// fresh one. Shadow mode is on for the whole suite.
func expectNoShadowMismatches() {
	mismatches, n := disruption.ShadowMismatches()
	shadowCompared += n
	if len(mismatches) > 0 {
		shadowFailed++
	}
	Expect(mismatches).To(BeEmpty(), "shadow mode: reused values or check results differ from fresh ones")
}

var _ = BeforeEach(func() {
	cloudProvider.Reset()
	cloudProvider.InstanceTypes = fake.InstanceTypesAssorted()
	clusterCost.Reset()
	recorder.Reset()
	env.Clock.SetTime(time.Now())
	cluster.Reset()

	store := prediction.NewStore(env.Client)
	metaScheme := runtime.NewScheme()
	Expect(metav1.AddMetaToScheme(metaScheme)).To(Succeed())
	Expect(store.RegisterTargetKinds(ctx, &informertest.FakeInformers{Scheme: metaScheme}, prediction.SupportedTargets.UnsortedList()...)).To(Succeed())
	prov = provisioning.NewProvisioner(env.Client, recorder, cloudProvider, cluster, env.Clock, deviceallocation.NewController(env.Client), virtualpods.NewVirtualPodCache(env.Client), store)
	queue = disruption.NewQueue(env.Client, recorder, cluster, env.Clock, prov, nodepoolbackoff.NewState(env.Clock))
	usePlanner(planner.DefaultOptions())
	cluster.MarkUnconsolidated()
})

var _ = AfterEach(func() {
	expectNoShadowMismatches()
	ExpectCleanedUp(ctx, env.Client)
})

// usePlanner rebuilds the planner with opts and installs it in the provisioner and a new disruption controller, as the
// operator does when the SingleActorPlanner gate is on.
func usePlanner(opts planner.Options) {
	pl = planner.New(env.Clock, env.Client, cluster, prov, cloudProvider, recorder, queue, clusterCost, opts)
	disruptionController = disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, queue, clusterCost, pl.Install(ctx)...)
}

// planProvisioning runs one pass of the provisioning copy, exactly as Provisioner.Reconcile does once a batch closes.
func planProvisioning() {
	GinkgoHelper()
	results, err := prov.Simulate(ctx)
	Expect(err).ToNot(HaveOccurred())
	Expect(pl.Provisioning().PlanProvisioning(ctx, results)).To(Succeed())
}

// runDisruption runs one disruption reconcile, stepping the fake clock past the validation delay if the consolidation
// copy waits on it. It returns whether it waited.
func runDisruption() bool {
	GinkgoHelper()
	finished, waited := atomic.Bool{}, atomic.Bool{}
	ExpectParallelized(
		func() { defer finished.Store(true); ExpectSingletonReconciled(ctx, disruptionController) },
		func() {
			for !finished.Load() {
				if env.Clock.HasWaiters() {
					waited.Store(true)
					env.Clock.Step(16 * time.Second)
				}
				time.Sleep(10 * time.Millisecond)
			}
		},
	)
	return waited.Load()
}

// expectReplacementsLaunched launches a command's replacement NodeClaims, as the NodeClaim lifecycle controller would,
// so that cluster state knows their capacity. It returns their NodeClaims and Nodes.
func expectReplacementsLaunched(cmd *disruption.Move) ([]*v1.NodeClaim, []*corev1.Node) {
	GinkgoHelper()
	var ncs []*v1.NodeClaim
	var nodes []*corev1.Node
	for _, r := range cmd.Launches() {
		nc := &v1.NodeClaim{}
		Expect(env.Client.Get(ctx, types.NamespacedName{Name: r.Name}, nc)).To(Succeed())
		nc, n := ExpectNodeClaimDeployedAndStateUpdated(ctx, env.Client, cluster, cloudProvider, nc)
		ncs, nodes = append(ncs, nc), append(nodes, n)
	}
	return ncs, nodes
}

// expectInitialized initializes launched NodeClaims and their Nodes and updates cluster state.
func expectInitialized(ncs []*v1.NodeClaim, nodes []*corev1.Node) {
	GinkgoHelper()
	ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, nodes, ncs)
}

func priceOf(it *cloudprovider.InstanceType) float64 { return it.Offerings.Cheapest().Price }

func names(its []*cloudprovider.InstanceType) []string {
	return lo.Map(its, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
}

func podNames(pods []*corev1.Pod) []string {
	return lo.Map(pods, func(p *corev1.Pod, _ int) string { return p.Name })
}
