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

// The world the promise tests (promises_test.go) run in: a random cluster in envtest with the real disruption
// controller, its methods, the planner's executor and steps, and the provisioner, and the test acting as the parts of
// Kubernetes envtest doesn't run: kube-scheduler (binds pending pods where they fit), kubelet (removes evicted pods and
// marks bound pods Ready), the ReplicaSet controller (recreates a removed pod), the PDB controller (keeps each PDB's
// status), the cloud provider's launches (with an occasional launch failure) and the termination controller (removes a
// deleted NodeClaim and its Node). Each step makes a few random changes (pods added or removed, PDB, budget and price
// changes, nodes drifting or becoming unhealthy, a do-not-disrupt annotation, a controller restart), then runs one
// disruption pass, provisioning, the launches, the steps of every move in flight, the evictions, and the scheduler, and
// lets time pass. A promise's check runs at each point of the step (hook).

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/status"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/dynamicresources/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/controllers/state/informer"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
	"sigs.k8s.io/karpenter/pkg/state/prediction"
	"sigs.k8s.io/karpenter/pkg/state/virtualpods"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// promiseCases is how many random worlds each promise test runs (PROMISE_CASES), and promiseSeed the first world's
// seed (PROMISE_SEED); world i has seed promiseSeed+i. promiseSteps is the number of steps in a world (PROMISE_STEPS).
var (
	promiseCases = envInt("PROMISE_CASES", 5)
	promiseSeed  = int64(envInt("PROMISE_SEED", 1))
	promiseSteps = envInt("PROMISE_STEPS", 14)
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

// hook is a point in a world's step where a promise's check runs.
type hook string

const (
	// afterPass: the disruption pass ran; the moves it started have done step 1.
	afterPass hook = "after the pass"
	// afterLaunch: provisioning ran, and every NodeClaim created so far is launched.
	afterLaunch hook = "after the launches"
	// afterSteps: the steps of every move in flight were reconciled; the evictions they queued have not gone out.
	afterSteps hook = "after the moves' steps"
	// afterEvictions: the eviction queue ran and kubelet removed the evicted pods; nothing rescheduled them yet.
	afterEvictions hook = "after the evictions"
	// endOfStep: kube-scheduler bound what fits, and the clock moved on.
	endOfStep hook = "at the end of the step"
)

// event is a kind of random change a world makes before a step's pass.
type event string

const (
	addPod       event = "add a pod"
	removePod    event = "remove a pod"
	changePDB    event = "change a PDB"
	changeBudget event = "change a budget"
	unhealthy    event = "make a node unhealthy"
	drift        event = "drift a node"
	restart      event = "restart the controller"
	changePrice  event = "change a price"
	doNotDisrupt event = "toggle do-not-disrupt on a node"
	podDND       event = "toggle do-not-disrupt on a pod"
	quiet        event = "nothing"
)

// scenario says what a world's cluster has, and how often each event happens.
type scenario struct {
	// repair turns on NodeRepair (repair moves, with a drain bound).
	repair bool
	// tgp gives about half the NodeClaims a terminationGracePeriod, which bounds a drift move's drain.
	tgp bool
	// balanced makes the second NodePool's policy Balanced.
	balanced bool
	// limits gives each NodePool a cpu limit.
	limits bool
	// zones makes some apps select a zone.
	zones bool
	// launchFailures fails about one launch in ten.
	launchFailures bool
	weights        map[event]int
	// ownChecks gives every method two checks of its own that fail now and then (checkedMethod, promise F18).
	ownChecks bool
}

func defaultScenario() scenario {
	return scenario{repair: true, tgp: true, balanced: true, limits: true, zones: true, launchFailures: true, ownChecks: true, weights: map[event]int{
		addPod: 4, removePod: 4, changePDB: 2, changeBudget: 2, unhealthy: 1, drift: 2, restart: 1, changePrice: 2, doNotDisrupt: 2, podDND: 2, quiet: 2,
	}}
}

// app is a ReplicaSet's pods: how many it wants, what each requests, and their PDB.
type app struct {
	name     string
	rs       *appsv1.ReplicaSet
	replicas int
	cpu      resource.Quantity
	zone     string
	dnd      bool
	pdb      *policyv1.PodDisruptionBudget
	// maxUnavailable is the PDB's maxUnavailable, if it has one.
	maxUnavailable int
}

// removal is a pod Karpenter removed (evicted, or deleted at a drain's deadline), from the node it was on, and the
// move that had that node as a source then, if any.
type removal struct {
	pod  *corev1.Pod
	node string
	move *planner.Move
}

// world is one random cluster and what the test records about it.
type world struct {
	seed  int64
	rng   *rand.Rand
	sc    scenario
	trace []string
	step  int

	ctx              context.Context
	cluster          *state.Cluster
	nodeCtl          *informer.NodeController
	nodeClaimCtl     *informer.NodeClaimController
	podCtl           *informer.PodController
	pricingCtl       *informer.PricingController
	prov             *provisioning.Provisioner
	queue            *terminator.Queue
	exec             *planner.Executor
	ctrl             *disruption.Controller
	backoff          *nodepoolbackoff.State
	instanceTypes    []*cloudprovider.InstanceType
	pools            []*v1.NodePool
	apps             []*app
	harnessRemoved   sets.Set[string]
	known            map[string]*corev1.Pod
	seenNodeClaims   map[string]string
	seenNodes        map[string]string
	seenPods         map[string]seenPod
	removalsRecorded sets.Set[string]

	// What a step records for the checks.
	restarted      bool
	sourcesBefore  []*planner.Move
	movesBefore    map[string]*planner.Move
	started        []*planner.Move
	gone           []*planner.Move
	removals       []removal
	newlyDeleting  []*v1.NodeClaim
	newNodeClaims  []*v1.NodeClaim
	drainsStarted  []*planner.Move
	disruptingPre  map[string]sets.Set[string]
	unavailablePre map[string]int
	drainSeen      sets.Set[string]
	ownChecks      map[string][]ownCheckRun
	ownMu          sync.Mutex
	poolCostPre    map[string]float64
	disruptionPre  map[string]map[string]float64
	current        *promiseResult
	seq            map[string]int
	counter        int
	resumed        []*planner.Move
	resumedIDs     sets.Set[string]
	initialized    sets.Set[string]
}

// ownCheckRun is one run of promise F18's checks on a move: before which step, in which step of the world, and whether
// it failed.
type ownCheckRun struct {
	step planner.Step
	// at is the world's step.
	at     int
	failed bool
}

func (w *world) logf(format string, args ...any) {
	w.trace = append(w.trace, fmt.Sprintf("step %d: ", w.step)+fmt.Sprintf(format, args...))
}

// String is the world's seed and what happened in it, for a failing check's message.
func (w *world) String() string {
	return fmt.Sprintf("world seed %d (rerun: PROMISE_SEED=%d PROMISE_CASES=1), trace:\n  %s", w.seed, w.seed, strings.Join(w.trace, "\n  "))
}

// instantBatches is the provisioner's clock: its batch timers fire at once, so a provisioning pass doesn't wait. The
// batcher's wait for a first trigger (one second) never fires: the test triggers before each pass.
type instantBatches struct{ clock.Clock }

func (c instantBatches) NewTimer(d time.Duration) clock.Timer {
	if d == time.Second {
		return &firedTimer{c: make(chan time.Time)}
	}
	ch := make(chan time.Time)
	close(ch)
	return &firedTimer{c: ch}
}

type firedTimer struct{ c chan time.Time }

func (t *firedTimer) C() <-chan time.Time      { return t.c }
func (t *firedTimer) Stop() bool               { return false }
func (t *firedTimer) Reset(time.Duration) bool { return false }

// promiseInstanceTypes are four sizes, on-demand in two zones, priced about 0.1 per cpu.
func promiseInstanceTypes(rng *rand.Rand) []*cloudprovider.InstanceType {
	var out []*cloudprovider.InstanceType
	for _, cpu := range []int{2, 4, 8, 16} {
		var offerings []cloudprovider.Offering
		for _, zone := range []string{"test-zone-1", "test-zone-2"} {
			offerings = append(offerings, cloudprovider.Offering{Available: true, Compatible: true,
				Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: zone}),
				Price:        float64(cpu) * 0.1 * (0.9 + 0.2*rng.Float64())})
		}
		out = append(out, fake.NewInstanceType(fmt.Sprintf("p-%dcpu", cpu), fake.WithResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(strconv.Itoa(cpu)),
			corev1.ResourceMemory: resource.MustParse(strconv.Itoa(cpu*4) + "Gi"),
			corev1.ResourcePods:   resource.MustParse("20"),
		}), fake.WithOfferings(offerings...)))
	}
	return out
}

var budgetChoices = []string{"100%", "50%", "2", "1", "0"}

// newWorld builds a random cluster from seed.
func newWorld(seed int64, sc scenario) *world {
	GinkgoHelper()
	w := &world{seed: seed, rng: rand.New(rand.NewSource(seed)), sc: sc, harnessRemoved: sets.New[string](), known: map[string]*corev1.Pod{},
		seenNodeClaims: map[string]string{}, seenNodes: map[string]string{}, seenPods: map[string]seenPod{}, removalsRecorded: sets.New[string](),
		drainSeen: sets.New[string](), ownChecks: map[string][]ownCheckRun{},
		resumedIDs: sets.New[string](), initialized: sets.New[string](), seq: map[string]int{}}
	w.ctx = options.ToContext(ctx, test.Options(test.OptionsFields{
		FeatureGates:      test.FeatureGates{NodeRepair: lo.ToPtr(sc.repair)},
		BatchIdleDuration: lo.ToPtr(time.Millisecond), BatchMaxDuration: lo.ToPtr(2 * time.Millisecond),
	}))
	w.instanceTypes = promiseInstanceTypes(w.rng)
	cloudProvider.Reset()
	cloudProvider.InstanceTypes = w.instanceTypes
	cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse,
		TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode}}
	clusterCost.Reset()
	matcher := lo.Must(health.NewRepairPolicyMatcher(w.ctx, cloudProvider))
	w.cluster = state.NewCluster(env.Clock, env.Client, cloudProvider, state.WithRepairPolicyMatcher(matcher))
	w.nodeCtl = informer.NewNodeController(env.Client, w.cluster)
	w.nodeClaimCtl = informer.NewNodeClaimController(env.Client, cloudProvider, w.cluster, clusterCost)
	w.podCtl = informer.NewPodController(env.Client, w.cluster)
	w.pricingCtl = informer.NewPricingController(env.Client, cloudProvider, clusterCost)
	ExpectSingletonReconciled(w.ctx, w.pricingCtl)
	w.prov = provisioning.NewProvisioner(env.Client, recorder, cloudProvider, w.cluster, instantBatches{env.Clock}, deviceallocation.NewController(env.Client),
		virtualpods.NewVirtualPodCache(env.Client), prediction.NewStore(env.Client))
	w.start()

	// One or two NodePools, each with a few nodes, under their limits.
	for i := range 1 + w.rng.Intn(2) {
		np := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: lo.Ternary(i == 1 && sc.balanced, v1.ConsolidationPolicyBalanced, v1.ConsolidationPolicyWhenEmptyOrUnderutilized),
			Budgets:             []v1.Budget{{Nodes: budgetChoices[w.rng.Intn(len(budgetChoices)-1)]}},
		}}})
		n := 2 + w.rng.Intn(4)
		var its []*cloudprovider.InstanceType
		used := 0
		for range n {
			it := w.instanceTypes[w.rng.Intn(3)]
			its = append(its, it)
			used += int(it.Capacity.Cpu().Value())
		}
		if sc.limits {
			np.Spec.Limits = v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(strconv.Itoa(used + 4 + 4*w.rng.Intn(4)))})
		}
		ExpectApplied(w.ctx, env.Client, np)
		w.pools = append(w.pools, np)
		var ncs []*v1.NodeClaim
		var nodes []*corev1.Node
		for _, it := range its {
			offering := it.Offerings[w.rng.Intn(len(it.Offerings))]
			nc, node := test.NodeClaimAndNode(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					v1.NodePoolLabelKey:            np.Name,
					corev1.LabelInstanceTypeStable: it.Name,
					v1.CapacityTypeLabelKey:        offering.Requirements.Get(v1.CapacityTypeLabelKey).Any(),
					corev1.LabelTopologyZone:       offering.Requirements.Get(corev1.LabelTopologyZone).Any(),
				}},
				Status: v1.NodeClaimStatus{ProviderID: test.RandomProviderID(), Capacity: it.Capacity, Allocatable: it.Capacity},
			})
			if sc.tgp && w.rng.Intn(2) == 0 {
				nc.Spec.TerminationGracePeriod = &metav1.Duration{Duration: 10 * time.Minute}
			}
			ExpectApplied(w.ctx, env.Client, nc, node)
			cloudProvider.CreatedNodeClaims[nc.Status.ProviderID] = nc
			w.seq[nc.Status.ProviderID] = w.next()
			ncs, nodes = append(ncs, nc), append(nodes, node)
		}
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(w.ctx, env.Client, env.Clock, w.nodeCtl, w.nodeClaimCtl, nodes, ncs)
	}
	// A few apps, placed where they fit.
	for range 2 + w.rng.Intn(4) {
		a := w.newApp()
		for range a.replicas {
			w.createPod(a)
		}
	}
	w.schedule()
	w.sync()
	w.logf("built %d NodePools, %d nodes, %d apps", len(w.pools), len(ExpectNodes(w.ctx, env.Client)), len(w.apps))
	return w
}

// start builds, as the operator does at startup, the eviction queue, the planner's executor and steps (installed in
// the provisioner), and the disruption controller with its methods, whose moves don't wait.
func (w *world) start() {
	w.queue = terminator.NewQueue(env.Clock, env.Client, recorder)
	c := planner.Clients{Cluster: w.cluster, KubeClient: env.Client, CloudProvider: cloudProvider, ClusterCost: clusterCost,
		Terminator: terminator.NewTerminator(env.Clock, env.Client, w.queue, recorder), Provisioner: w.prov, Clock: env.Clock}
	w.exec = planner.Install(c, recorder)
	w.backoff = nodepoolbackoff.NewState(env.Clock)
	rounds := disruption.NewRounds(w.ctx, w.cluster, env.Client, env.Clock, cloudProvider, w.backoff, disruption.WithDelay(0))
	if w.sc.ownChecks {
		wrap := func(m planner.Method, _ int) planner.Method { return &checkedMethod{Method: m, w: w} }
		rounds.First, rounds.Second = lo.Map(rounds.First, wrap), lo.Map(rounds.Second, wrap)
	}
	w.ctrl = disruption.NewController(w.ctx, env.Clock, env.Client, w.prov, cloudProvider, recorder, w.cluster, w.backoff, clusterCost,
		disruption.WithExecutor(w.exec), disruption.WithRounds(rounds))
}

func (w *world) steps() *planner.Steps { return w.exec.Steps() }

func (w *world) newApp() *app {
	rs := test.ReplicaSet()
	ExpectApplied(w.ctx, env.Client, rs)
	a := &app{name: fmt.Sprintf("app-%d", len(w.apps)), rs: rs, replicas: 1 + w.rng.Intn(4),
		cpu: *resource.NewMilliQuantity(int64(100*(1+w.rng.Intn(15))), resource.DecimalSI)}
	if w.sc.zones && w.rng.Intn(4) == 0 {
		a.zone = []string{"test-zone-1", "test-zone-2"}[w.rng.Intn(2)]
	}
	a.dnd = w.rng.Intn(6) == 0
	if w.rng.Intn(2) == 0 {
		w.setPDB(a, w.rng.Intn(3))
	}
	w.apps = append(w.apps, a)
	return a
}

// setPDB gives the app a PDB with maxUnavailable n, or changes its PDB's.
func (w *world) setPDB(a *app, n int) {
	GinkgoHelper()
	a.maxUnavailable = n
	if a.pdb == nil {
		a.pdb = test.PodDisruptionBudget(test.PDBOptions{Labels: map[string]string{"app": a.name}, MaxUnavailable: lo.ToPtr(intstr.FromInt32(int32(n)))})
		ExpectApplied(w.ctx, env.Client, a.pdb)
		return
	}
	stored := &policyv1.PodDisruptionBudget{}
	Expect(env.Client.Get(w.ctx, client.ObjectKeyFromObject(a.pdb), stored)).To(Succeed())
	stored.Spec.MaxUnavailable = lo.ToPtr(intstr.FromInt32(int32(n)))
	Expect(env.Client.Update(w.ctx, stored)).To(Succeed())
	a.pdb = stored
}

// createPod creates a pending pod of the app, as its ReplicaSet does.
func (w *world) createPod(a *app) *corev1.Pod {
	GinkgoHelper()
	opts := test.PodOptions{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": a.name}, OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: a.rs.Name, UID: a.rs.UID, Controller: lo.ToPtr(true), BlockOwnerDeletion: lo.ToPtr(true)}}},
		ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: a.cpu}},
	}
	if a.dnd {
		opts.ObjectMeta.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "true"}
	}
	if a.zone != "" {
		opts.NodeSelector = map[string]string{corev1.LabelTopologyZone: a.zone}
	}
	p := test.UnschedulablePod(opts)
	ExpectApplied(w.ctx, env.Client, p)
	w.known[string(p.UID)] = p
	w.seq[string(p.UID)] = w.next()
	return p
}

// appOf is the app a pod belongs to, or nil.
func (w *world) appOf(p *corev1.Pod) *app {
	a, _ := lo.Find(w.apps, func(a *app) bool { return p.Labels["app"] == a.name })
	return a
}

// pods are the pods in the API server.
func (w *world) pods() []*corev1.Pod {
	GinkgoHelper()
	list := &corev1.PodList{}
	Expect(env.Client.List(w.ctx, list)).To(Succeed())
	pods := lo.Map(list.Items, func(p corev1.Pod, _ int) *corev1.Pod { return &p })
	sort.SliceStable(pods, func(i, j int) bool { return w.seq[string(pods[i].UID)] < w.seq[string(pods[j].UID)] })
	return pods
}

// The test's choices among pods, nodes and NodeClaims follow the order the world made them in (seq), not their
// names, which are random, so a seed makes the same choices.

// nodeClaims are the NodeClaims in the API server, in the order they launched; those not launched yet last, in an
// order of what they are.
func (w *world) nodeClaims() []*v1.NodeClaim {
	GinkgoHelper()
	ncs := ExpectNodeClaims(w.ctx, env.Client)
	key := lo.SliceToMap(ncs, func(nc *v1.NodeClaim) (*v1.NodeClaim, string) {
		if s, ok := w.seq[nc.Status.ProviderID]; ok && nc.Status.ProviderID != "" {
			return nc, fmt.Sprintf("a%09d", s)
		}
		pool := lo.IndexOf(lo.Map(w.pools, func(np *v1.NodePool, _ int) string { return np.Name }), nc.Labels[v1.NodePoolLabelKey])
		reqs := lo.Filter(nc.Spec.Requirements, func(r v1.NodeSelectorRequirementWithMinValues, _ int) bool { return r.Key != v1.NodePoolLabelKey })
		return nc, fmt.Sprintf("b%d %v %v", pool, reqs, nc.Spec.Resources.Requests)
	})
	sort.SliceStable(ncs, func(i, j int) bool { return key[ncs[i]] < key[ncs[j]] })
	return ncs
}

// nodes are the nodes in the API server, in the order they launched.
func (w *world) nodes() []*corev1.Node {
	GinkgoHelper()
	nodes := ExpectNodes(w.ctx, env.Client)
	sort.SliceStable(nodes, func(i, j int) bool { return w.seq[nodes[i].Spec.ProviderID] < w.seq[nodes[j].Spec.ProviderID] })
	return nodes
}

// seqOfNode is where a node is in the order the world made things in, for the trace.
func (w *world) seqOfNode(name string) int {
	n, ok := w.nodesByName()[name]
	return lo.Ternary(ok, w.seq[lo.Ternary(ok, n, &corev1.Node{}).Spec.ProviderID], 0)
}

// next is the next number in the order the world makes things in.
func (w *world) next() int {
	w.counter++
	return w.counter
}

// nodeClaimOf is the NodeClaim of a node, by provider ID, or nil.
func (w *world) nodeClaimOf(n *corev1.Node, ncs []*v1.NodeClaim) *v1.NodeClaim {
	nc, _ := lo.Find(ncs, func(nc *v1.NodeClaim) bool { return nc.Status.ProviderID == n.Spec.ProviderID })
	return nc
}

// sync tells cluster state about every node, NodeClaim and pod, and those gone, as the informers do, and sets
// Consolidatable on every initialized NodeClaim (consolidateAfter is 0s), as the NodeClaim disruption controller does.
func (w *world) sync() {
	GinkgoHelper()
	for _, nc := range w.nodeClaims() {
		if nc.StatusConditions().IsTrue(v1.ConditionTypeInitialized) && !nc.StatusConditions().IsTrue(v1.ConditionTypeConsolidatable) && nc.DeletionTimestamp.IsZero() {
			stored := nc.DeepCopy()
			nc.StatusConditions(status.WithClock(env.Clock)).SetTrue(v1.ConditionTypeConsolidatable)
			_ = env.Client.Status().Patch(w.ctx, nc, client.MergeFrom(stored))
		}
	}
	// As the informers do: reconcile each object that changed since the last sync, and each one gone.
	ncRVs := map[string]string{}
	for _, nc := range w.nodeClaims() {
		ncRVs[nc.Name] = nc.ResourceVersion
		if w.seenNodeClaims[nc.Name] != nc.ResourceVersion {
			ExpectReconcileSucceeded(w.ctx, w.nodeClaimCtl, client.ObjectKeyFromObject(nc))
		}
	}
	for name := range w.seenNodeClaims {
		if _, ok := ncRVs[name]; !ok {
			ExpectReconcileSucceeded(w.ctx, w.nodeClaimCtl, client.ObjectKey{Name: name})
		}
	}
	w.seenNodeClaims = ncRVs
	nodeRVs := map[string]string{}
	for _, n := range w.nodes() {
		nodeRVs[n.Name] = n.ResourceVersion
		if w.seenNodes[n.Name] != n.ResourceVersion {
			ExpectReconcileSucceeded(w.ctx, w.nodeCtl, client.ObjectKeyFromObject(n))
		}
	}
	for name := range w.seenNodes {
		if _, ok := nodeRVs[name]; !ok {
			ExpectReconcileSucceeded(w.ctx, w.nodeCtl, client.ObjectKey{Name: name})
		}
	}
	w.seenNodes = nodeRVs
	pods := map[string]seenPod{}
	for _, p := range w.pods() {
		pods[string(p.UID)] = seenPod{key: client.ObjectKeyFromObject(p), rv: p.ResourceVersion}
		if _, ok := w.known[string(p.UID)]; ok {
			w.known[string(p.UID)] = p
		}
		if w.seenPods[string(p.UID)].rv != p.ResourceVersion {
			ExpectReconcileSucceeded(w.ctx, w.podCtl, client.ObjectKeyFromObject(p))
		}
	}
	for uid, seen := range w.seenPods {
		if _, ok := pods[uid]; !ok {
			ExpectReconcileSucceeded(w.ctx, w.podCtl, seen.key)
		}
	}
	w.seenPods = pods
}

// seenPod is a pod as the last sync saw it.
type seenPod struct {
	key client.ObjectKey
	rv  string
}

// randomEvent makes one change, chosen by the scenario's weights.
func (w *world) randomEvent() {
	GinkgoHelper()
	var choices []event
	for _, e := range []event{addPod, removePod, changePDB, changeBudget, unhealthy, drift, restart, changePrice, doNotDisrupt, podDND, quiet} {
		for range w.sc.weights[e] {
			choices = append(choices, e)
		}
	}
	e := choices[w.rng.Intn(len(choices))]
	switch e {
	case addPod:
		if len(w.apps) == 0 || w.rng.Intn(4) == 0 {
			a := w.newApp()
			for range a.replicas {
				w.createPod(a)
			}
			w.logf("%s: new app %s, %d pods of %s cpu, zone %q, dnd %v, PDB %v", e, a.name, a.replicas, a.cpu.String(), a.zone, a.dnd, a.pdb != nil)
			return
		}
		a := w.apps[w.rng.Intn(len(w.apps))]
		a.replicas++
		w.createPod(a)
		w.logf("%s: %s now wants %d", e, a.name, a.replicas)
	case removePod:
		bound := lo.Filter(w.pods(), func(p *corev1.Pod, _ int) bool {
			return p.Spec.NodeName != "" && p.DeletionTimestamp.IsZero() && w.appOf(p) != nil
		})
		if len(bound) == 0 {
			return
		}
		p := bound[w.rng.Intn(len(bound))]
		a := w.appOf(p)
		a.replicas--
		w.harnessRemoved.Insert(string(p.UID))
		ExpectDeleted(w.ctx, env.Client, p)
		w.logf("%s: %s from %s; %s now wants %d", e, p.Name, p.Spec.NodeName, a.name, a.replicas)
	case changePDB:
		if len(w.apps) == 0 {
			return
		}
		a := w.apps[w.rng.Intn(len(w.apps))]
		n := w.rng.Intn(3)
		w.setPDB(a, n)
		w.logf("%s: %s's PDB allows %d unavailable", e, a.name, n)
	case changeBudget:
		np := w.pools[w.rng.Intn(len(w.pools))]
		stored := ExpectExists(w.ctx, env.Client, np)
		stored.Spec.Disruption.Budgets = []v1.Budget{{Nodes: budgetChoices[w.rng.Intn(len(budgetChoices))]}}
		ExpectApplied(w.ctx, env.Client, stored)
		w.logf("%s: NodePool %s budget %s", e, np.Name, stored.Spec.Disruption.Budgets[0].Nodes)
	case unhealthy:
		if !w.sc.repair {
			return
		}
		n, ok := w.randomNode()
		if !ok {
			return
		}
		n.Status.Conditions = append(n.Status.Conditions, corev1.NodeCondition{Type: "BadNode", Status: corev1.ConditionFalse,
			LastTransitionTime: metav1.Time{Time: env.Clock.Now().Add(-31 * time.Minute)}})
		ExpectApplied(w.ctx, env.Client, n)
		w.logf("%s: %s", e, n.Name)
	case drift:
		ncs := lo.Filter(w.nodeClaims(), func(nc *v1.NodeClaim, _ int) bool {
			return nc.DeletionTimestamp.IsZero() && nc.StatusConditions().IsTrue(v1.ConditionTypeInitialized)
		})
		if len(ncs) == 0 {
			return
		}
		nc := ncs[w.rng.Intn(len(ncs))]
		stored := nc.DeepCopy()
		nc.StatusConditions(status.WithClock(env.Clock)).SetTrueWithReason(v1.ConditionTypeDrifted, v1.ConditionTypeDrifted, v1.ConditionTypeDrifted)
		Expect(client.IgnoreNotFound(env.Client.Status().Patch(w.ctx, nc, client.MergeFrom(stored)))).To(Succeed())
		w.logf("%s: %s", e, nc.Name)
	case restart:
		w.restartController()
	case changePrice:
		it := w.instanceTypes[w.rng.Intn(len(w.instanceTypes))]
		o := it.Offerings[w.rng.Intn(len(it.Offerings))]
		o.Price *= 0.6 + 0.8*w.rng.Float64()
		ExpectSingletonReconciled(w.ctx, w.pricingCtl)
		w.logf("%s: %s in %s now %.4f", e, it.Name, o.Requirements.Get(corev1.LabelTopologyZone).Any(), o.Price)
	case doNotDisrupt:
		n, ok := w.randomNode()
		if !ok {
			return
		}
		if _, on := n.Annotations[v1.DoNotDisruptAnnotationKey]; on {
			delete(n.Annotations, v1.DoNotDisruptAnnotationKey)
		} else {
			n.Annotations = lo.Assign(n.Annotations, map[string]string{v1.DoNotDisruptAnnotationKey: "true"})
		}
		ExpectApplied(w.ctx, env.Client, n)
		w.logf("%s: %s now %v", e, n.Name, n.Annotations[v1.DoNotDisruptAnnotationKey] != "")
	case podDND:
		// Half the time, a pod on a node a move is draining: a drain with no deadline then stops (neverEmpties).
		bound := lo.Filter(w.pods(), func(p *corev1.Pod, _ int) bool { return p.Spec.NodeName != "" && p.DeletionTimestamp.IsZero() })
		byNode := w.movesByNode()
		if onSources := lo.Filter(bound, func(p *corev1.Pod, _ int) bool { _, ok := byNode[p.Spec.NodeName]; return ok }); len(onSources) > 0 && w.rng.Intn(2) == 0 {
			bound = onSources
		}
		if len(bound) == 0 {
			return
		}
		p := bound[w.rng.Intn(len(bound))]
		if p.Annotations[v1.DoNotDisruptAnnotationKey] == "true" {
			delete(p.Annotations, v1.DoNotDisruptAnnotationKey)
		} else {
			p.Annotations = lo.Assign(p.Annotations, map[string]string{v1.DoNotDisruptAnnotationKey: "true"})
		}
		Expect(client.IgnoreNotFound(env.Client.Update(w.ctx, p))).To(Succeed())
		w.logf("%s: %s (#%d) on %s (#%d) now %v", e, p.Name, w.seq[string(p.UID)], p.Spec.NodeName, w.seqOfNode(p.Spec.NodeName), p.Annotations[v1.DoNotDisruptAnnotationKey] != "")
	case quiet:
	}
}

func (w *world) randomNode() (*corev1.Node, bool) {
	nodes := lo.Filter(w.nodes(), func(n *corev1.Node, _ int) bool { return n.DeletionTimestamp.IsZero() })
	if len(nodes) == 0 {
		return nil, false
	}
	return nodes[w.rng.Intn(len(nodes))], true
}

// restartController is a restart: the controller, its executor and steps with their moves, the eviction queue and
// cluster state's deletion marks are gone; the cluster keeps what the moves wrote.
func (w *world) restartController() {
	GinkgoHelper()
	w.restarted = true
	w.sourcesBefore = w.steps().Moves()
	w.start()
	var marked []string
	for n := range w.cluster.Nodes() {
		if n.MarkedForDeletion() && (n.NodeClaim == nil || n.NodeClaim.DeletionTimestamp.IsZero()) {
			marked = append(marked, n.ProviderID())
		}
	}
	w.cluster.UnmarkForDeletion(marked...)
	w.logf("%s, %d moves in flight lost", restart, len(w.sourcesBefore))
}

// updatePDBs sets each PDB's status, as the PDB controller does: of the app's wanted pods, how many are bound,
// Ready and not leaving, and how many more may be disrupted.
func (w *world) updatePDBs() {
	GinkgoHelper()
	pods := w.pods()
	for _, a := range w.apps {
		if a.pdb == nil {
			continue
		}
		pdb := &policyv1.PodDisruptionBudget{}
		Expect(env.Client.Get(w.ctx, client.ObjectKeyFromObject(a.pdb), pdb)).To(Succeed())
		healthy := w.healthy(a, pods)
		desired := max(a.replicas-a.maxUnavailable, 0)
		pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, ExpectedPods: int32(a.replicas),
			CurrentHealthy: int32(healthy), DesiredHealthy: int32(desired), DisruptionsAllowed: int32(max(healthy-desired, 0))}
		Expect(env.Client.Status().Update(w.ctx, pdb)).To(Succeed())
	}
}

// healthy is how many of the app's pods are bound, Ready and not leaving.
func (w *world) healthy(a *app, pods []*corev1.Pod) int {
	return lo.CountBy(pods, func(p *corev1.Pod) bool {
		return p.Labels["app"] == a.name && p.Spec.NodeName != "" && p.DeletionTimestamp.IsZero() &&
			lo.SomeBy(p.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue })
	})
}

// unavailable is, for each app with a PDB, how many of its wanted pods aren't healthy.
func (w *world) unavailable() map[string]int {
	pods := w.pods()
	out := map[string]int{}
	for _, a := range w.apps {
		if a.pdb != nil {
			out[a.name] = a.replicas - w.healthy(a, pods)
		}
	}
	return out
}

// launch launches every NodeClaim not yet launched, as the cloud provider and the lifecycle controller do, failing
// about one in ten when the scenario says so (the NodeClaim is deleted, as after an insufficient capacity error), and
// initializes them.
func (w *world) launch() {
	GinkgoHelper()
	w.newNodeClaims = nil
	for _, nc := range w.nodeClaims() {
		if nc.Status.ProviderID != "" || !nc.DeletionTimestamp.IsZero() {
			continue
		}
		fail := func(why string) {
			w.logf("launch of %s fails: %s", nc.Name, why)
			ExpectDeleted(w.ctx, env.Client, nc)
			ExpectFinalizersRemoved(w.ctx, env.Client, nc)
			ExpectReconcileSucceeded(w.ctx, w.nodeClaimCtl, client.ObjectKeyFromObject(nc))
		}
		if w.sc.launchFailures && w.rng.Intn(10) == 0 {
			fail("insufficient capacity")
			continue
		}
		launched, node := ExpectNodeClaimDeployedAndStateUpdated(w.ctx, env.Client, w.cluster, cloudProvider, nc)
		if node == nil {
			fail("no offering")
			continue
		}
		w.seq[launched.Status.ProviderID] = w.next()
		ExpectMakeNodeClaimsInitialized(w.ctx, env.Client, env.Clock, launched)
		ExpectMakeNodesInitialized(w.ctx, env.Client, env.Clock, node)
		w.newNodeClaims = append(w.newNodeClaims, ExpectExists(w.ctx, env.Client, launched))
		w.initialized.Insert(launched.Name)
		w.logf("launched %s (%s, %s) in %s", launched.Name, launched.Labels[corev1.LabelInstanceTypeStable], launched.Labels[corev1.LabelTopologyZone], launched.Labels[v1.NodePoolLabelKey])
	}
}

// provision runs one provisioning pass, through the planner's executor.
func (w *world) provision() {
	GinkgoHelper()
	pending := lo.Filter(w.pods(), func(p *corev1.Pod, _ int) bool { return p.Spec.NodeName == "" && p.DeletionTimestamp.IsZero() })
	if len(pending) == 0 {
		return
	}
	w.prov.Trigger(pending[0].UID)
	if _, err := w.prov.Reconcile(w.ctx); err != nil {
		w.logf("provisioning failed: %s", err)
	}
}

// movesByNode are the moves in flight by their sources' node names.
func (w *world) movesByNode() map[string]*planner.Move {
	out := map[string]*planner.Move{}
	for _, m := range w.steps().Moves() {
		for _, c := range m.Sources() {
			out[c.Name()] = m
		}
	}
	return out
}

// reconcileMoves reconciles the steps of every move in flight twice, recording the moves that end.
func (w *world) reconcileMoves() {
	GinkgoHelper()
	before := w.steps().Moves()
	for range 2 {
		for _, m := range w.steps().Moves() {
			if _, err := w.steps().Reconcile(w.ctx, m); err != nil {
				w.logf("steps of %s: %s", m.String(), err)
			}
		}
	}
	after := sets.New(lo.Map(w.steps().Moves(), func(m *planner.Move, _ int) string { return m.ID.String() })...)
	w.gone = lo.Filter(before, func(m *planner.Move, _ int) bool { return !after.Has(m.ID.String()) })
	for _, m := range w.gone {
		w.logf("move %s ended", m.String())
	}
	// Drains that started: a source whose NodeClaim has the Drained condition, seen for the first time.
	w.drainsStarted = nil
	ncs := lo.KeyBy(w.nodeClaims(), func(nc *v1.NodeClaim) string { return nc.Name })
	for _, m := range lo.Uniq(append(before, w.steps().Moves()...)) {
		if w.drainSeen.Has(m.ID.String()) {
			continue
		}
		if lo.SomeBy(m.Sources(), func(c *planner.Candidate) bool {
			nc, ok := ncs[c.NodeClaim.Name]
			return ok && nc.StatusConditions().Get(v1.ConditionTypeDrained) != nil
		}) {
			w.drainSeen.Insert(m.ID.String())
			w.drainsStarted = append(w.drainsStarted, m)
		}
	}
}

// recordRemovals records the pods Karpenter removed since the last call: those leaving or gone that the test didn't
// remove, with the move whose source they were on (byNode, read before the steps ran).
func (w *world) recordRemovals(byNode map[string]*planner.Move) {
	GinkgoHelper()
	current := lo.KeyBy(w.pods(), func(p *corev1.Pod) string { return string(p.UID) })
	uids := lo.Keys(w.known)
	sort.Slice(uids, func(i, j int) bool { return w.seq[uids[i]] < w.seq[uids[j]] })
	for _, uid := range uids {
		p := w.known[uid]
		if w.harnessRemoved.Has(uid) || w.removalsRecorded.Has(uid) {
			continue
		}
		cur, ok := current[uid]
		if ok && cur.DeletionTimestamp.IsZero() {
			continue
		}
		if ok {
			p = cur
		}
		if p.Spec.NodeName == "" {
			continue
		}
		w.removalsRecorded.Insert(uid)
		r := removal{pod: p, node: p.Spec.NodeName, move: byNode[p.Spec.NodeName]}
		w.removals = append(w.removals, r)
		w.logf("pod %s removed from %s (move %v)", p.Name, p.Spec.NodeName, lo.TernaryF(r.move == nil, func() string { return "none" }, func() string { return r.move.String() }))
	}
}

// evict runs the eviction queue for about half the pods it holds.
func (w *world) evict() {
	GinkgoHelper()
	// Half the evictions wait for a later step, so drains span steps, as with slow pods.
	for _, p := range w.pods() {
		if w.queue.Has(p) && w.rng.Intn(2) == 0 {
			_, _ = w.queue.Reconcile(w.ctx, p)
		}
	}
}

// kubelet removes the pods that are leaving, and the ReplicaSets replace those the test didn't remove.
func (w *world) kubelet() {
	GinkgoHelper()
	for _, p := range w.pods() {
		if p.DeletionTimestamp.IsZero() {
			continue
		}
		ExpectDeleted(w.ctx, env.Client, p)
		if a := w.appOf(p); a != nil && !w.harnessRemoved.Has(string(p.UID)) {
			w.createPod(a)
		}
	}
}

// terminate removes each deleted NodeClaim, its instance and its Node, as the termination controller does once the
// node is drained; a pod left on the node goes with it, and its ReplicaSet creates another.
func (w *world) terminate() {
	GinkgoHelper()
	nodes := w.nodes()
	for _, nc := range w.nodeClaims() {
		if nc.DeletionTimestamp.IsZero() {
			continue
		}
		for _, n := range nodes {
			if n.Spec.ProviderID != nc.Status.ProviderID {
				continue
			}
			for _, p := range w.pods() {
				if p.Spec.NodeName == n.Name {
					w.harnessRemoved.Insert(string(p.UID))
					ExpectDeleted(w.ctx, env.Client, p)
					if a := w.appOf(p); a != nil {
						w.createPod(a)
					}
				}
			}
			ExpectDeleted(w.ctx, env.Client, n)
			ExpectFinalizersRemoved(w.ctx, env.Client, n)
		}
		_ = cloudProvider.Delete(w.ctx, nc)
		ExpectFinalizersRemoved(w.ctx, env.Client, nc)
		w.logf("terminated %s", nc.Name)
	}
}

// free is a node's allocatable cpu, in millicores, less what its pods that aren't leaving request.
func free(n *corev1.Node, pods []*corev1.Pod) int64 {
	used := lo.SumBy(lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return p.Spec.NodeName == n.Name && p.DeletionTimestamp.IsZero() }),
		func(p *corev1.Pod) int64 { return p.Spec.Containers[0].Resources.Requests.Cpu().MilliValue() })
	return n.Status.Allocatable.Cpu().MilliValue() - used
}

// bindLate binds, now and then, a pending pod to a node a move just closed, where it fits: kube-scheduler can bind to
// a node before it sees the taint.
func (w *world) bindLate() {
	GinkgoHelper()
	if len(w.started) == 0 || len(w.apps) == 0 || w.rng.Intn(2) != 0 {
		return
	}
	a := w.apps[w.rng.Intn(len(w.apps))]
	a.replicas++
	w.createPod(a)
	pods := w.pods()
	pending := lo.Filter(pods, func(p *corev1.Pod, _ int) bool { return p.Spec.NodeName == "" && p.DeletionTimestamp.IsZero() })
	m := w.started[w.rng.Intn(len(w.started))]
	nodes := w.nodesByName()
	for _, p := range pending {
		for _, c := range m.Sources() {
			n, ok := nodes[c.Name()]
			zone := p.Spec.NodeSelector[corev1.LabelTopologyZone]
			if ok && n.DeletionTimestamp.IsZero() && free(n, pods) >= p.Spec.Containers[0].Resources.Requests.Cpu().MilliValue() && (zone == "" || zone == n.Labels[corev1.LabelTopologyZone]) {
				ExpectManualBinding(w.ctx, env.Client, p, n)
				w.logf("pod %s bound late to %s, a source of %s", p.Name, n.Name, m.String())
				return
			}
		}
	}
}

// schedulable reports whether kube-scheduler would bind new pods to a node: it is initialized, Ready, not being deleted,
// and has no NoSchedule taint.
func schedulable(n *corev1.Node) bool {
	return n.DeletionTimestamp.IsZero() && n.Labels[v1.NodeInitializedLabelKey] == "true" &&
		lo.SomeBy(n.Status.Conditions, func(c corev1.NodeCondition) bool {
			return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
		}) &&
		!lo.SomeBy(n.Spec.Taints, func(t corev1.Taint) bool {
			return t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectNoExecute
		})
}

// schedule binds each pending pod to a random node it fits on, as kube-scheduler does, and marks every bound pod
// Running and Ready, as kubelet does.
func (w *world) schedule() {
	GinkgoHelper()
	pods := w.pods()
	nodes := lo.Filter(w.nodes(), func(n *corev1.Node, _ int) bool { return schedulable(n) })
	for _, p := range pods {
		if p.Spec.NodeName != "" || !p.DeletionTimestamp.IsZero() {
			continue
		}
		fits := lo.Filter(nodes, func(n *corev1.Node, _ int) bool {
			return free(n, pods) >= p.Spec.Containers[0].Resources.Requests.Cpu().MilliValue() &&
				(p.Spec.NodeSelector[corev1.LabelTopologyZone] == "" || p.Spec.NodeSelector[corev1.LabelTopologyZone] == n.Labels[corev1.LabelTopologyZone])
		})
		if len(fits) == 0 {
			continue
		}
		n := fits[w.rng.Intn(len(fits))]
		ExpectManualBinding(w.ctx, env.Client, p, n)
		p.Spec.NodeName = n.Name
	}
	for _, p := range w.pods() {
		if p.Spec.NodeName == "" || !p.DeletionTimestamp.IsZero() || p.Status.Phase == corev1.PodRunning {
			continue
		}
		p.Status.Phase = corev1.PodRunning
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}, {Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		if err := env.Client.Status().Update(w.ctx, p); err != nil && !errors.IsNotFound(err) && !errors.IsConflict(err) {
			Expect(err).ToNot(HaveOccurred())
		}
	}
}

// disrupting are, for each NodePool, the nodes its budgets count as disrupting for a reason other than Unhealthy:
// marked for deletion, being deleted, or not Ready (state/budgets.go).
func (w *world) disrupting() map[string]sets.Set[string] {
	out := map[string]sets.Set[string]{}
	for n := range w.cluster.Nodes() {
		if n.NodeClaim == nil || !n.Initialized() {
			continue
		}
		pool := n.Labels()[v1.NodePoolLabelKey]
		notReady := n.Node == nil || lo.NoneBy(n.Node.Status.Conditions, func(c corev1.NodeCondition) bool {
			return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
		})
		if n.MarkedForDeletion() || !n.NodeClaim.DeletionTimestamp.IsZero() || notReady {
			if out[pool] == nil {
				out[pool] = sets.New[string]()
			}
			out[pool].Insert(n.Name())
		}
	}
	return out
}

// snapshotTotals records, before a pass, each NodePool's total cost and each of its nodes' disruption cost, as the
// Balanced rule reads them (balanced.go, poolTotals).
func (w *world) snapshotTotals() {
	w.poolCostPre, w.disruptionPre = map[string]float64{}, map[string]map[string]float64{}
	for _, np := range w.pools {
		w.poolCostPre[np.Name] = clusterCost.GetNodepoolCost(ExpectExists(w.ctx, env.Client, np))
		w.disruptionPre[np.Name] = map[string]float64{}
	}
	for n := range w.cluster.Nodes() {
		if pool, ok := n.Labels()[v1.NodePoolLabelKey]; ok && w.disruptionPre[pool] != nil {
			w.disruptionPre[pool][n.Name()] = n.DisruptionCost()
		}
	}
}

// promiseCheck is a promise's check, run at each hook; it returns why the promise is broken, or nil.
type promiseCheck func(w *world, at hook) error

// runStep runs one step of the world, calling check at each hook.
func (w *world) runStep(check func(hook)) {
	GinkgoHelper()
	w.restarted, w.started, w.resumed, w.gone, w.removals, w.newlyDeleting, w.drainsStarted = false, nil, nil, nil, nil, nil, nil
	for range 1 + w.rng.Intn(2) {
		w.randomEvent()
	}
	w.sync()
	w.updatePDBs()

	w.disruptingPre = w.disrupting()
	w.snapshotTotals()
	if !w.cluster.Synced(w.ctx) {
		w.logf("cluster state not synced: %d NodeClaims, %d nodes in the API server", len(w.nodeClaims()), len(w.nodes()))
	}
	drainingPre := sets.New[string]()
	for n := range w.cluster.Nodes() {
		if planner.Draining(n) {
			drainingPre.Insert(n.Name())
		}
	}
	beforeIDs := sets.New(lo.Map(w.steps().Moves(), func(m *planner.Move, _ int) string { return m.ID.String() })...)
	if _, err := w.ctrl.Reconcile(w.ctx); err != nil {
		w.logf("pass failed: %s", err)
	}
	// A drain a restart interrupted resumes as a move of its own (resume.go); it is not a move that started.
	w.started, w.resumed = lo.FilterReject(w.steps().Moves(), func(m *planner.Move, _ int) bool {
		return !beforeIDs.Has(m.ID.String()) && !lo.EveryBy(m.Sources(), func(c *planner.Candidate) bool { return drainingPre.Has(c.Name()) })
	})
	w.resumed = lo.Filter(w.resumed, func(m *planner.Move, _ int) bool { return !beforeIDs.Has(m.ID.String()) })
	for _, m := range w.resumed {
		w.resumedIDs.Insert(m.ID.String())
		w.logf("resumed %s", m.String())
	}
	for _, m := range w.started {
		w.logf("started %s %s", m.Facts.Reason, m.String())
	}
	check(afterPass)
	w.bindLate()

	w.provision()
	w.launch()
	w.sync()
	check(afterLaunch)

	w.updatePDBs()
	w.unavailablePre = w.unavailable()
	byNode := w.movesByNode()
	before := lo.Filter(w.nodeClaims(), func(nc *v1.NodeClaim, _ int) bool { return nc.DeletionTimestamp.IsZero() })
	w.reconcileMoves()
	// The NodeClaims the steps deleted: being deleted now, or gone (one with no finalizer goes at once).
	after := lo.KeyBy(w.nodeClaims(), func(nc *v1.NodeClaim) string { return nc.Name })
	w.newlyDeleting = lo.Filter(before, func(nc *v1.NodeClaim, _ int) bool {
		now, ok := after[nc.Name]
		return !ok || !now.DeletionTimestamp.IsZero()
	})
	w.recordRemovals(byNode)
	check(afterSteps)

	w.evict()
	w.recordRemovals(byNode)
	w.kubelet()
	w.sync()
	check(afterEvictions)

	w.terminate()
	w.sync()
	w.schedule()
	w.sync()
	env.Clock.Step(time.Duration(5+w.rng.Intn(30)) * time.Second)
	check(endOfStep)
}

// promise is one promise of PROMISES.md, with its check.
type promise struct {
	id, title string
	check     promiseCheck
}

// promiseResult is what the worlds found about one promise: where its check first found it broken ("" if never), and
// how often a check met what the promise is about (world.saw), so a promise no world exercises shows.
type promiseResult struct {
	broken    string
	exercised int
}

// runPromises runs promiseCases worlds of promiseSteps steps each, and every promise's check at every hook of every
// step. A promise's check stops running once it has found the promise broken.
func runPromises(promises []promise) map[string]*promiseResult {
	GinkgoHelper()
	results := lo.SliceToMap(promises, func(p promise) (string, *promiseResult) { return p.id, &promiseResult{} })
	for i := range promiseCases {
		w := newWorld(promiseSeed+int64(i), defaultScenario())
		for w.step = 1; w.step <= promiseSteps; w.step++ {
			w.runStep(func(at hook) {
				for _, p := range promises {
					r := results[p.id]
					if r.broken != "" {
						continue
					}
					w.current = r
					if err := p.check(w, at); err != nil {
						r.broken = fmt.Sprintf("%s, %s\n%s", at, err, w)
					}
				}
				w.current = nil
			})
		}
		if os.Getenv("PROMISE_TRACE") != "" {
			fmt.Fprintln(os.Stderr, w.String())
		}
		ExpectCleanedUp(ctx, env.Client)
	}
	return results
}

// saw records that the check running met what its promise is about.
func (w *world) saw() {
	if w.current != nil {
		w.current.exercised++
	}
}
