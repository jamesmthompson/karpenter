//go:build test_performance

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

// Package perf_test measures the cost of one disruption pass and one provisioning batch on a cluster built with the
// test harness (envtest, fake cloud provider, state.Cluster, ExpectApplied). This file is shared, unchanged, between
// the upstream tree and the single-actor branch; version_test.go differs between them.
//
// Run one measurement per process, for example:
//
//	PERF_NODES=1000 PERF_OUT=/tmp/out.jsonl go test -tags test_performance -run XXX \
//	  -bench BenchmarkDisruptionPass -benchtime 1x ./pkg/controllers/disruption/perf/
//
// Optional: PERF_CPUPROFILE=<file> writes a CPU profile of the measured pass, PERF_BLOCK=1 records how long goroutines
// waited on locks during it. Calls per function are counted from a -cover build's -test.coverprofile, minus a run
// with PERF_SKIP_PASS=1, which builds the same cluster and skips the pass.
package perf_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	pprofile "github.com/google/pprof/profile"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	coreapis "sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/dynamicresources/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/controllers/node/health"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/controllers/state/informer"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/cost"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"
	"sigs.k8s.io/karpenter/pkg/state/prediction"
	"sigs.k8s.io/karpenter/pkg/state/virtualpods"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

// The cluster's shape, per node: 80% of nodes are busy (busyPods pods using 70% of the node), 15% are underutilized
// (underPods pods using 10%), 5% are empty. With PERF_INFLIGHT=1, 1% more are in-flight NodeClaims (launched, not
// initialized, no pods). The
// pending pods number 5% of the nodes, at least 5, each 5% of a node; for the provisioning batch, half of them are
// large instead (150% of a node), so the batch must launch new, larger nodes.
const (
	busyPods  = 10
	underPods = 2
)

// world is the cluster and the controllers' dependencies, built as pkg/controllers/disruption/suite_test.go builds
// them, except that the controllers read through the informer cache (as the operator does) rather than straight from
// the API server.
type world struct {
	ctx         context.Context
	informers   cache.Cache
	stateEvents atomic.Int64
	env         *test.Environment
	direct      client.Client // writes and reads straight to the API server; used for setup
	c           client.Client // reads from the informer cache, writes to the API server; used by the controllers
	cp          *fake.CloudProvider
	cluster     *state.Cluster
	clusterCost *cost.ClusterCost
	recorder    *test.EventRecorder
	prov        *provisioning.Provisioner
	queue       *disruption.Queue
	backoff     *nodepoolbackoff.State

	shape map[string]int
	// initialNodeClaims are the NodeClaims before the measurement.
	initialNodeClaims map[string]bool
	// requeueAfter is how long the version's controller asked to wait after its last pass (PERF_TIMELINE).
	requeueAfter time.Duration
}

// timeline is PERF_TIMELINE=<duration>: the disruption controller runs pass after pass, waiting what each pass
// returns (RequeueAfter, 10s when nothing was done), with the methods' real 15s delay. The fake clock follows the
// real clock, so the benchmark's clock (elapsed below) counts compute time as well as the waits.
//
// The harness records, on that clock, when it first sees each node marked for deletion (it looks every 10ms) and when
// it has removed it. Removal stands in for the termination controller: removeWorkers workers, each taking one marked
// node at a time, bind the node's pods again, first fit by requests onto the initialized nodes not marked, and delete
// its Node and NodeClaim. From the recorded times it counts, at every whole second, the nodes marked and the nodes
// gone, and the hourly price of each set, and reports those counts at each of PERF_TIMELINE_AT (20s,40s,60s,90s). So
// every count at T is taken at T, whatever the passes are doing, and the removal's speed doesn't limit the marks.
func timeline(enabled string) (time.Duration, []time.Duration, bool) {
	if enabled == "" {
		return 0, nil, false
	}
	var at []time.Duration
	for _, s := range strings.Split(lo.CoalesceOrEmpty(os.Getenv("PERF_TIMELINE_AT"), "20s,40s,60s,90s"), ",") {
		at = append(at, lo.Must(time.ParseDuration(s)))
	}
	return lo.Must(time.ParseDuration(enabled)), at, true
}

// removeWorkers is how many marked nodes the harness removes at once.
const removeWorkers = 16

// timelineNode is a node the timeline saw marked: its price, and when it was marked and when it was gone (-1 if not
// yet), on the benchmark's clock.
type timelineNode struct {
	price          float64
	marked, goneAt time.Duration
}

func (w *world) runTimeline(ctx context.Context, run func(context.Context) error, until time.Duration, at []time.Duration, st *stats) error {
	// A pass that never returns (waiting for something the harness doesn't do) ends the run a minute after its end.
	passCtx, cancel := context.WithTimeout(ctx, until+time.Minute)
	defer cancel()
	start := w.env.Clock.Now()
	elapsed := func() time.Duration { return w.env.Clock.Since(start) }
	done := make(chan struct{})
	var background sync.WaitGroup
	defer func() { close(done); background.Wait() }()
	// The fake clock follows the real clock.
	background.Go(func() {
		last := time.Now()
		for {
			select {
			case <-done:
				return
			case <-time.After(2 * time.Millisecond):
			}
			now := time.Now()
			w.env.Clock.Step(now.Sub(last))
			last = now
		}
	})
	var mu sync.Mutex
	seen := map[string]*timelineNode{}
	toRemove := make(chan *state.StateNode, 1<<16)
	// Look for newly marked nodes every 10ms and hand them to the removal workers.
	background.Go(func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(10 * time.Millisecond):
			}
			now := elapsed()
			for n := range w.cluster.Nodes() {
				if !n.MarkedForDeletion() || n.Node == nil {
					continue
				}
				mu.Lock()
				_, ok := seen[n.Node.Name]
				if !ok {
					l := n.Labels()
					price := w.cheapest([]string{l[corev1.LabelInstanceTypeStable]}, scheduling.NewLabelRequirements(map[string]string{
						v1.CapacityTypeLabelKey: l[v1.CapacityTypeLabelKey], corev1.LabelTopologyZone: l[corev1.LabelTopologyZone]}))
					seen[n.Node.Name] = &timelineNode{price: price, marked: now, goneAt: -1}
				}
				mu.Unlock()
				if !ok {
					toRemove <- n.DeepCopy()
				}
			}
		}
	})
	r := &rebinder{room: map[string]corev1.ResourceList{}}
	for range removeWorkers {
		background.Go(func() {
			for {
				select {
				case <-done:
					return
				case n := <-toRemove:
					w.removeNode(ctx, n, r)
					now := elapsed()
					mu.Lock()
					seen[n.Node.Name].goneAt = now
					mu.Unlock()
				}
			}
		})
	}
	passes := 0
	for elapsed() < until {
		w.requeueAfter = 0
		if err := run(passCtx); err != nil {
			return err
		}
		passes++
		for wait := w.env.Clock.Now().Add(w.requeueAfter); w.env.Clock.Now().Before(wait) && elapsed() < until; {
			time.Sleep(10 * time.Millisecond)
		}
	}
	// Let the last marks be seen.
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	nodes := lo.Map(lo.Values(seen), func(n *timelineNode, _ int) timelineNode { return *n })
	mu.Unlock()
	if len(nodes) > 0 {
		st.add("timeline/first-delete", lo.MinBy(nodes, func(a, b timelineNode) bool { return a.marked < b.marked }).marked)
	}
	// The counts at every whole second; the ones at PERF_TIMELINE_AT go in the result, the rest on stderr.
	var series []string
	for t := time.Second; t <= until; t += time.Second {
		marked, gone, savedMarked, savedGone := 0, 0, 0.0, 0.0
		for _, n := range nodes {
			if n.marked <= t {
				marked++
				savedMarked += n.price
			}
			if n.goneAt >= 0 && n.goneAt <= t {
				gone++
				savedGone += n.price
			}
		}
		series = append(series, fmt.Sprintf("%d:%d/%d", int(t/time.Second), marked, gone))
		if lo.Contains(at, t) {
			st.count(fmt.Sprintf("timeline/marked-at-%s", t), marked)
			st.count(fmt.Sprintf("timeline/gone-at-%s", t), gone)
			st.count(fmt.Sprintf("timeline/marked-saved-milli-at-%s", t), int(savedMarked*1000))
			st.count(fmt.Sprintf("timeline/saved-milli-at-%s", t), int(savedGone*1000))
		}
	}
	fmt.Fprintf(os.Stderr, "TIMELINE seconds:marked/gone %s\n", strings.Join(series, " "))
	st.count("timeline/passes", passes)
	created := lo.CountBy(lo.Keys(w.nodeClaimNames()), func(name string) bool { return !w.initialNodeClaims[name] })
	st.count("timeline/nodeclaims-created", created)
	return nil
}

// rebinder is the room the timeline's removal has left on each node it binds pods to: the node's Available when the
// rebinder first considers it, less the requests of the pods it has bound there since. Workers choose under its lock,
// so two removals running at once don't count the same room twice (cluster state sees a bound pod only later).
type rebinder struct {
	mu   sync.Mutex
	room map[string]corev1.ResourceList
}

// place chooses a node for each of the pods, first fit by requests over the initialized nodes not marked for
// deletion, sorted by name; "" for a pod that fits nowhere.
func (r *rebinder) place(w *world, from string, pods []corev1.Pod) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var targets []string
	for o := range w.cluster.Nodes() {
		if o.Node == nil || o.Node.Name == from || o.MarkedForDeletion() || !o.Initialized() {
			continue
		}
		targets = append(targets, o.Node.Name)
		if _, ok := r.room[o.Node.Name]; !ok {
			r.room[o.Node.Name] = o.Available()
		}
	}
	sort.Strings(targets)
	return lo.Map(pods, func(p corev1.Pod, _ int) string {
		req := p.Spec.Containers[0].Resources.Requests
		for _, t := range targets {
			room := r.room[t]
			if req.Cpu().Cmp(*room.Cpu()) <= 0 && req.Memory().Cmp(*room.Memory()) <= 0 {
				c, m := room[corev1.ResourceCPU], room[corev1.ResourceMemory]
				c.Sub(*req.Cpu())
				m.Sub(*req.Memory())
				room[corev1.ResourceCPU], room[corev1.ResourceMemory] = c, m
				return t
			}
		}
		return ""
	})
}

// removeNode binds the node's pods again where the rebinder places them, and deletes the node and its NodeClaim,
// finalizers and all.
func (w *world) removeNode(ctx context.Context, n *state.StateNode, r *rebinder) {
	pods := &corev1.PodList{}
	if w.direct.List(ctx, pods, client.MatchingFields{"spec.nodeName": n.Node.Name}) != nil {
		return
	}
	if len(pods.Items) > 0 {
		for i, target := range r.place(w, n.Node.Name, pods.Items) {
			p := &pods.Items[i]
			if target != "" {
				moved := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: p.Name + "-m", Namespace: p.Namespace, Labels: p.Labels,
					OwnerReferences: p.OwnerReferences}, Spec: *p.Spec.DeepCopy()}
				moved.Spec.NodeName = target
				if w.direct.Create(ctx, moved) == nil {
					moved.Status.Phase = corev1.PodRunning
					_ = w.direct.Status().Update(ctx, moved)
				}
			}
			_ = w.direct.Delete(ctx, p, client.GracePeriodSeconds(0))
		}
	}
	var objs []client.Object
	objs = append(objs, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: n.Node.Name}})
	if n.NodeClaim != nil {
		objs = append(objs, &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: n.NodeClaim.Name}})
	}
	for _, o := range objs {
		if w.direct.Get(ctx, client.ObjectKeyFromObject(o), o) != nil {
			continue
		}
		o.SetFinalizers(nil)
		_ = w.direct.Update(ctx, o)
		_ = client.IgnoreNotFound(w.direct.Delete(ctx, o, client.GracePeriodSeconds(0)))
	}
}

func newWorld(b *testing.B, nodes int, largePending bool) *world {
	RegisterFailHandler(func(message string, _ ...int) { panic(message) })
	log.SetLogger(logr.Discard())
	ctx := log.IntoContext(context.Background(), logr.Discard())
	ctx = options.ToContext(ctx, test.Options())

	env := test.NewEnvironment(test.WithCRDs(coreapis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	b.Cleanup(func() { _ = env.Stop() })
	// The controllers read from an informer cache with the operator's field indexes, as the operator's do, and write
	// straight to the API server. (test.WithFieldIndexers builds such a cache too, but its client waits for the cache
	// after every write, which would add to every write the pass makes, and it doesn't expose the informers.)
	informers := lo.Must(cache.New(env.Config, cache.Options{Scheme: scheme.Scheme}))
	for _, index := range []func(cache.Cache) error{test.NodeProviderIDFieldIndexer(ctx), test.NodeClaimProviderIDFieldIndexer(ctx),
		test.NodeClaimNodeClassRefFieldIndexer(ctx), test.NodePoolNodeClassRefFieldIndexer(ctx), test.VolumeAttachmentFieldIndexer(ctx),
		func(c cache.Cache) error {
			return c.IndexField(ctx, &corev1.Pod{}, "spec.nodeName", func(o client.Object) []string { return []string{o.(*corev1.Pod).Spec.NodeName} })
		}} {
		lo.Must0(index(informers))
	}
	cacheCtx, stopCache := context.WithCancel(ctx)
	b.Cleanup(stopCache)
	go func() { lo.Must0(informers.Start(cacheCtx)) }()
	if !informers.WaitForCacheSync(cacheCtx) {
		b.Fatal("cache failed to sync")
	}
	cached := lo.Must(client.New(env.Config, client.Options{Scheme: scheme.Scheme, Cache: &client.CacheOptions{Reader: informers}}))

	w := &world{ctx: ctx, env: env, direct: env.Client, c: cached, informers: informers, shape: map[string]int{}}
	w.cp = fake.NewCloudProvider()
	w.cp.Reset()
	w.cp.InstanceTypes = assortedInstanceTypes()
	w.clusterCost = cost.NewClusterCost(ctx, w.cp, cached)
	w.recorder = test.NewEventRecorder()
	matcher := lo.Must(health.NewRepairPolicyMatcher(
		options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: lo.ToPtr(true)}})), w.cp))
	w.cluster = state.NewCluster(env.Clock, cached, w.cp, state.WithRepairPolicyMatcher(matcher))
	nodeCtl := informer.NewNodeController(cached, w.cluster)
	nodeClaimCtl := informer.NewNodeClaimController(cached, w.cp, w.cluster, w.clusterCost)
	store := prediction.NewStore(cached)
	metaScheme := k8sruntime.NewScheme()
	lo.Must0(metav1.AddMetaToScheme(metaScheme))
	lo.Must0(store.RegisterTargetKinds(ctx, &informertest.FakeInformers{Scheme: metaScheme}, prediction.SupportedTargets.UnsortedList()...))
	w.prov = provisioning.NewProvisioner(cached, w.recorder, w.cp, w.cluster, env.Clock, deviceallocation.NewController(cached),
		virtualpods.NewVirtualPodCache(cached), store)
	w.backoff = nodepoolbackoff.NewState(env.Clock)
	w.queue = disruption.NewQueue(cached, w.recorder, w.cluster, env.Clock, w.prov, w.backoff,
		terminator.NewTerminator(env.Clock, cached, terminator.NewQueue(env.Clock, cached, w.recorder), w.recorder), w.cp)

	start := time.Now()
	w.build(nodes, largePending)
	// Inform cluster state, as ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated does, once the cache has every
	// object as written. (watchState below then replays every object through the state controllers again.)
	var nodeList corev1.NodeList
	var nodeClaimList v1.NodeClaimList
	lo.Must0(cached.List(ctx, &nodeClaimList))
	lo.Must0(cached.List(ctx, &nodeList))
	for i := range nodeClaimList.Items {
		ExpectReconcileSucceeded(ctx, nodeClaimCtl, client.ObjectKeyFromObject(&nodeClaimList.Items[i]))
	}
	for i := range nodeList.Items {
		ExpectReconcileSucceeded(ctx, nodeCtl, client.ObjectKeyFromObject(&nodeList.Items[i]))
	}
	ExpectSingletonReconciled(ctx, informer.NewPricingController(cached, w.cp, w.clusterCost))
	w.cluster.MarkUnconsolidated()
	if !w.cluster.Synced(ctx) {
		b.Fatal("cluster state is not synced")
	}
	w.warmInformers()
	// Keep cluster state current during the pass, as the operator's state controllers do: every node, NodeClaim, pod
	// and NodePool event the informers deliver is reconciled at once. The pass's own writes (taints, conditions, new
	// NodeClaims) come back this way and change cluster state while the pass runs.
	w.watchState(map[client.Object]reconcile.Reconciler{
		&corev1.Node{}:  nodeCtl,
		&v1.NodeClaim{}: nodeClaimCtl,
		&corev1.Pod{}:   informer.NewPodController(cached, w.cluster),
		&v1.NodePool{}:  informer.NewNodePoolController(cached, w.cp, w.cluster, w.clusterCost, w.backoff),
	})
	w.recorder.Reset()
	w.shape["setup-s"] = int(time.Since(start).Seconds())
	runtime.GC()
	time.Sleep(2 * time.Second)
	return w
}

// build writes the NodePools, nodes, NodeClaims and pods with ExpectApplied, in parallel, and waits until the cache
// holds every object as written.
func (w *world) build(n int, largePending bool) {
	ctx := w.ctx
	pools := []*v1.NodePool{w.nodePool("np-on-demand", v1.CapacityTypeOnDemand), w.nodePool("np-spot", v1.CapacityTypeSpot)}
	ExpectApplied(ctx, w.direct, pools[0], pools[1])
	var rss []*appsv1.ReplicaSet
	for i := 0; i < 20; i++ {
		rs := test.ReplicaSet(test.ReplicaSetOptions{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("app-%d", i), Namespace: "default"}})
		ExpectApplied(ctx, w.direct, rs)
		rss = append(rss, rs)
	}
	// With PERF_HARD=<k> (k from 1 to 5) there are no empty nodes, and the bound pods of some ReplicaSets carry
	// placement constraints, so that the scheduling simulations consolidation runs are expensive: ReplicaSets 0 to 2k-1
	// spread over zones (maxSkew 1, DoNotSchedule), 2k to 3k-1 have required anti-affinity to themselves by hostname,
	// 3k to 4k-1 required affinity by zone to app-19, which has pods in every zone. Pending pods carry none.
	hard := 0
	if v := os.Getenv("PERF_HARD"); v != "" {
		hard = lo.Clamp(lo.Must(strconv.Atoi(v)), 1, 5)
		w.shape["hard"] = hard
	}
	constrain := func(opts *test.PodOptions, r int, name string) {
		self := &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}}
		switch {
		case r < 2*hard:
			opts.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{MaxSkew: 1, TopologyKey: corev1.LabelTopologyZone,
				WhenUnsatisfiable: corev1.DoNotSchedule, LabelSelector: self}}
		case r < 3*hard:
			opts.PodAntiRequirements = []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname, LabelSelector: self}}
		case r < 4*hard:
			opts.PodRequirements = []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelTopologyZone,
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "app-19"}}}}
		}
	}
	podFor := func(i int, cpu, mem int64, nodeName string, pending bool) *corev1.Pod {
		rs := rss[i%len(rss)]
		opts := test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Labels: map[string]string{"app": rs.Name},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID,
					Controller: lo.ToPtr(true), BlockOwnerDeletion: lo.ToPtr(true)}}},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: *resource.NewMilliQuantity(cpu, resource.DecimalSI), corev1.ResourceMemory: *resource.NewQuantity(mem, resource.BinarySI)}},
			NodeName: nodeName,
		}
		if pending {
			return test.UnschedulablePod(opts)
		}
		constrain(&opts, i%len(rss), rs.Name)
		opts.Phase = corev1.PodRunning
		return test.Pod(opts)
	}

	var objs []client.Object
	var podObjs []client.Object
	// In-flight NodeClaims only with PERF_INFLIGHT=1: consolidation won't schedule pods against an uninitialized
	// NodeClaim, so with them no consolidation acts.
	inFlight := lo.Ternary(os.Getenv("PERF_INFLIGHT") == "1", max(1, n/100), 0)
	pending := max(5, n/20)
	for i := 0; i < n+inFlight; i++ {
		ct := lo.Ternary(i%2 == 0, v1.CapacityTypeOnDemand, v1.CapacityTypeSpot)
		pool := lo.Ternary(i%2 == 0, pools[0], pools[1])
		zone := fmt.Sprintf("test-zone-%d", i%3+1)
		it := lo.Must(lo.Find(w.cp.InstanceTypes, func(it *cloudprovider.InstanceType) bool {
			return it.Name == fmt.Sprintf("4-cpu-16-mem-amd64-linux-%s-%s", zone, ct)
		}))
		alloc := it.Allocatable()
		nc, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            pool.Name,
				corev1.LabelInstanceTypeStable: it.Name,
				v1.CapacityTypeLabelKey:        ct,
				corev1.LabelTopologyZone:       zone,
				corev1.LabelArchStable:         v1.ArchitectureAmd64,
				corev1.LabelOSStable:           string(corev1.Linux),
			}},
			Status: v1.NodeClaimStatus{Allocatable: alloc, Capacity: it.Capacity},
		})
		if i >= n {
			// In flight: launched, not registered or initialized, no node yet.
			nc.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
			objs = append(objs, nc)
			w.shape["in-flight"]++
			continue
		}
		if hard > 0 {
			// Hostname anti-affinity needs the label, which the kubelet sets on real nodes.
			node.Labels[corev1.LabelHostname] = node.Name
		}
		nc.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
		nc.StatusConditions().SetTrue(v1.ConditionTypeRegistered)
		nc.StatusConditions().SetTrue(v1.ConditionTypeInitialized)
		nc.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		objs = append(objs, nc, node)
		cpu, mem := alloc.Cpu().MilliValue(), alloc.Memory().Value()
		switch {
		// Of every 40 nodes, 2 are empty and 6 underutilized, split evenly between the two NodePools.
		// With PERF_NOEMPTY=1 there are no empty nodes (those 2 are underutilized too), so upstream's pass, which stops
		// at the first method that acts, reaches consolidation.
		case i%40 <= 1 && os.Getenv("PERF_NOEMPTY") != "1" && hard == 0:
			w.shape["empty"]++
		case i%40 <= 7:
			w.shape["underutilized"]++
			for j := 0; j < underPods; j++ {
				podObjs = append(podObjs, podFor(i+j, cpu/20, mem/20, node.Name, false))
			}
		default:
			w.shape["busy"]++
			for j := 0; j < busyPods; j++ {
				podObjs = append(podObjs, podFor(i+j, cpu*7/100, mem*7/100, node.Name, false))
			}
		}
		if i == 0 {
			w.shape["node-cpu-m"], w.shape["node-mem-mi"] = int(cpu), int(mem>>20)
		}
	}
	for i := 0; i < pending; i++ {
		frac := lo.Ternary(largePending && i%2 == 1, int64(150), int64(5))
		podObjs = append(podObjs, podFor(i, int64(w.shape["node-cpu-m"])*frac/100, int64(w.shape["node-mem-mi"])<<20*frac/100, "", true))
	}
	w.shape["nodes"], w.shape["pending-pods"] = n, pending
	w.shape["large-pending-pods"] = lo.Ternary(largePending, pending/2, 0)
	w.shape["bound-pods"] = len(podObjs) - pending
	w.shape["nodepools"] = len(pools)
	w.shape["instance-types"] = len(w.cp.InstanceTypes)

	applyAll(ctx, w.direct, objs)
	// The API server taints a new node not-ready; ExpectMakeNodesInitialized removes the ephemeral taints and marks it
	// ready and initialized, as the suites do after creating nodes. It replaces the node it is given with the updated
	// object, which waitForCache then waits for.
	parallel(len(objs), func(i int) {
		if node, ok := objs[i].(*corev1.Node); ok {
			ns := []*corev1.Node{node}
			ExpectMakeNodesInitialized(ctx, w.direct, w.env.Clock, ns...)
			objs[i] = ns[0]
		}
	})
	applyAll(ctx, w.direct, podObjs)
	waitForCache(ctx, w.c, append(append(objs, podObjs...), lo.Map(rss, func(r *appsv1.ReplicaSet, _ int) client.Object { return r })...))
}

// assortedInstanceTypes is fake.InstanceTypesAssorted (1,344 types), except that every type holds 110 pods, the
// kubelet's default, rather than the fake's 5.
func assortedInstanceTypes() []*cloudprovider.InstanceType {
	var out []*cloudprovider.InstanceType
	for _, cpu := range []int{1, 2, 4, 8, 16, 32, 64} {
		for _, mem := range []int{1, 2, 4, 8, 16, 32, 64, 128} {
			for _, zone := range []string{"test-zone-1", "test-zone-2", "test-zone-3"} {
				for _, ct := range []string{v1.CapacityTypeSpot, v1.CapacityTypeOnDemand} {
					for _, os := range []string{string(corev1.Linux), string(corev1.Windows)} {
						for _, arch := range []string{v1.ArchitectureAmd64, v1.ArchitectureArm64} {
							resources := corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", cpu)),
								corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", mem)),
								corev1.ResourcePods:   resource.MustParse("110"),
							}
							out = append(out, fake.NewInstanceType(fmt.Sprintf("%d-cpu-%d-mem-%s-%s-%s-%s", cpu, mem, arch, os, zone, ct),
								fake.WithArchitecture(arch), fake.WithOperatingSystems(os), fake.WithResources(resources),
								fake.WithOfferings(cloudprovider.Offering{Available: true, Compatible: true,
									Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: ct, corev1.LabelTopologyZone: zone}),
									Price:        fake.PriceFromResources(resources)})))
						}
					}
				}
			}
		}
	}
	return out
}

func (w *world) nodePool(name, ct string) *v1.NodePool {
	return test.NodePool(v1.NodePool{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.NodePoolSpec{
			Limits: v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1000000")}),
			Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{ct}},
				{Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.ArchitectureAmd64}},
				{Key: corev1.LabelOSStable, Operator: corev1.NodeSelectorOpIn, Values: []string{string(corev1.Linux)}},
			}}},
			Disruption: v1.Disruption{
				ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
				ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
				Budgets:             []v1.Budget{{Nodes: "10%"}},
			},
		},
	})
}

// applyAll runs ExpectApplied on every object, 32 at a time.
func applyAll(ctx context.Context, c client.Client, objs []client.Object) {
	parallel(len(objs), func(i int) { ExpectApplied(ctx, c, objs[i]) })
}

// parallel runs f(0..n-1), 32 at a time.
func parallel(n int, f func(int)) {
	work := make(chan int)
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				f(i)
			}
		}()
	}
	for i := 0; i < n; i++ {
		work <- i
	}
	close(work)
	wg.Wait()
}

// waitForCache waits until the cache holds every object at the resource version ExpectApplied left it at.
func waitForCache(ctx context.Context, c client.Client, objs []client.Object) {
	deadline := time.Now().Add(10 * time.Minute)
	for _, o := range objs {
		want := o.GetResourceVersion()
		cur := o.DeepCopyObject().(client.Object)
		for {
			if err := c.Get(ctx, client.ObjectKeyFromObject(o), cur); err == nil && cur.GetResourceVersion() == want {
				break
			}
			if time.Now().After(deadline) {
				panic(fmt.Sprintf("cache never caught up with %s", client.ObjectKeyFromObject(o)))
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// watchState reconciles every event of each kind with its state controller. It returns once the informers have
// replayed the existing objects and the handlers have been idle for two seconds.
func (w *world) watchState(controllers map[client.Object]reconcile.Reconciler) {
	var regs []toolscache.ResourceEventHandlerRegistration
	for obj, r := range controllers {
		handle := func(o any) {
			if d, ok := o.(toolscache.DeletedFinalStateUnknown); ok {
				o = d.Obj
			}
			co, ok := o.(client.Object)
			if !ok {
				return
			}
			w.stateEvents.Add(1)
			_, _ = r.Reconcile(w.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(co)})
		}
		inf := lo.Must(w.informers.GetInformer(w.ctx, obj))
		regs = append(regs, lo.Must(inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
			AddFunc: handle, UpdateFunc: func(_, o any) { handle(o) }, DeleteFunc: handle,
		})))
	}
	for _, reg := range regs {
		for !reg.HasSynced() {
			time.Sleep(10 * time.Millisecond)
		}
	}
	for last := int64(-1); last != w.stateEvents.Load(); {
		last = w.stateEvents.Load()
		time.Sleep(2 * time.Second)
	}
}

// warmInformers starts and syncs the informers for the kinds the controllers read, so the measured pass doesn't
// include starting them.
func (w *world) warmInformers() {
	lists := []client.ObjectList{&corev1.PodList{}, &corev1.NodeList{}, &v1.NodeClaimList{}, &v1.NodePoolList{},
		&policyv1.PodDisruptionBudgetList{}, &appsv1.DaemonSetList{}, &appsv1.ReplicaSetList{}, &corev1.PersistentVolumeClaimList{},
		&corev1.PersistentVolumeList{}, &storagev1.StorageClassList{}, &storagev1.CSINodeList{}, &storagev1.VolumeAttachmentList{},
		&corev1.NamespaceList{}}
	for _, l := range lists {
		_ = w.c.List(w.ctx, l)
	}
	for _, gvk := range []schema.GroupVersionKind{
		{Group: "resource.k8s.io", Version: "v1", Kind: "ResourceSliceList"},
		{Group: "resource.k8s.io", Version: "v1", Kind: "ResourceClaimList"},
		{Group: "resource.k8s.io", Version: "v1", Kind: "DeviceClassList"},
		{Group: "karpenter.sh", Version: "v1alpha1", Kind: "NodeOverlayList"},
		{Group: "autoscaling.x-k8s.io", Version: "v1beta1", Kind: "CapacityBufferList"},
	} {
		if obj, err := w.c.Scheme().New(gvk); err == nil {
			_ = w.c.List(w.ctx, obj.(client.ObjectList))
		}
	}
}

// outcome counts what a pass did: nodes it marked for deletion and NodeClaims it created or deleted.
func (w *world) outcome(before map[string]bool) string {
	var ncs v1.NodeClaimList
	lo.Must0(w.direct.List(w.ctx, &ncs))
	created := lo.CountBy(ncs.Items, func(nc v1.NodeClaim) bool { return !before[nc.Name] })
	now := lo.SliceToMap(ncs.Items, func(nc v1.NodeClaim) (string, bool) { return nc.Name, nc.DeletionTimestamp.IsZero() })
	deleted := lo.CountBy(lo.Keys(before), func(name string) bool { alive, ok := now[name]; return !ok || !alive })
	markedNodes := lo.Filter(w.cluster.ListNodes(), func(n *state.StateNode, _ int) bool { return n.MarkedForDeletion() })
	// Planned savings, priced the same way for both versions: the marked nodes' offerings, less each created
	// NodeClaim's cheapest compatible offering.
	removed := lo.SumBy(markedNodes, func(n *state.StateNode) float64 {
		l := n.Labels()
		return w.cheapest([]string{l[corev1.LabelInstanceTypeStable]}, scheduling.NewLabelRequirements(map[string]string{
			v1.CapacityTypeLabelKey: l[v1.CapacityTypeLabelKey], corev1.LabelTopologyZone: l[corev1.LabelTopologyZone]}))
	})
	added := lo.SumBy(lo.Filter(ncs.Items, func(nc v1.NodeClaim, _ int) bool { return !before[nc.Name] }), func(nc v1.NodeClaim) float64 {
		reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(nc.Spec.Requirements...)
		return w.cheapest(reqs.Get(corev1.LabelInstanceTypeStable).Values(),
			scheduling.NewRequirements(reqs.Get(v1.CapacityTypeLabelKey), reqs.Get(corev1.LabelTopologyZone)))
	})
	return fmt.Sprintf("marked-for-deletion=%d nodeclaims-created=%d nodeclaims-deleted=%d savings=%.3f", len(markedNodes), created, deleted, removed-added)
}

// cheapest is the price of the cheapest available offering, among the named instance types, compatible with offering
// requirements (capacity type and zone), or 0 if there is none.
func (w *world) cheapest(types []string, offering scheduling.Requirements) float64 {
	best := -1.0
	for _, it := range w.cp.InstanceTypes {
		if !lo.Contains(types, it.Name) {
			continue
		}
		for _, o := range it.Offerings.Available().Compatible(offering) {
			if best < 0 || o.Price < best {
				best = o.Price
			}
		}
	}
	return max(best, 0)
}

func (w *world) nodeClaimNames() map[string]bool {
	var ncs v1.NodeClaimList
	lo.Must0(w.direct.List(w.ctx, &ncs))
	return lo.SliceToMap(ncs.Items, func(nc v1.NodeClaim) (string, bool) { return nc.Name, true })
}

// stats collects named durations and counts from the version's instrumentation (method and check wrappers).
type stats struct {
	mu        sync.Mutex
	durations map[string]time.Duration
	counts    map[string]int
	seen      map[any]bool
}

func newStats() *stats {
	return &stats{durations: map[string]time.Duration{}, counts: map[string]int{}, seen: map[any]bool{}}
}

func (s *stats) add(name string, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.durations[name] += d
	s.counts[name]++
}

func (s *stats) count(name string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[name] += n
}

// distinct counts distinct values of key under name.
func (s *stats) distinct(name string, key any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.seen[key] {
		s.seen[key] = true
		s.counts[name]++
	}
}

func (s *stats) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.durations, s.counts, s.seen = map[string]time.Duration{}, map[string]int{}, map[any]bool{}
}

type result struct {
	Version  string             `json:"version"`
	Pass     string             `json:"pass"`
	Nodes    int                `json:"nodes"`
	Shape    map[string]int     `json:"shape"`
	WallMs   float64            `json:"wall_ms"`
	CPUMs    float64            `json:"cpu_ms"`
	Outcome  string             `json:"outcome"`
	Err      string             `json:"err,omitempty"`
	TimesMs  map[string]float64 `json:"times_ms"`
	Counts   map[string]int     `json:"counts"`
	WaitsMs  map[string]float64 `json:"lock_waits_ms,omitempty"`
	MaxProcs int                `json:"gomaxprocs"`
	// Mallocs and AllocMB are the heap objects and megabytes allocated during the pass (runtime.MemStats).
	Mallocs uint64  `json:"mallocs"`
	AllocMB float64 `json:"alloc_mb"`
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	lo.Must0(syscall.Getrusage(syscall.RUSAGE_SELF, &ru))
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func BenchmarkDisruptionPass(b *testing.B) { benchmark(b, "disruption", newDisruptionPass) }

func BenchmarkProvisioningBatch(b *testing.B) { benchmark(b, "provisioning", newProvisioningBatch) }

func benchmark(b *testing.B, pass string, build func(*world, *stats) func(context.Context) error) {
	if b.N != 1 {
		b.Fatal("run with -benchtime 1x: each measurement needs a fresh cluster")
	}
	nodes := lo.Must(strconv.Atoi(lo.CoalesceOrEmpty(os.Getenv("PERF_NODES"), "100")))
	b.StopTimer()
	// Provisioning gets pending pods that need new nodes. The disruption pass gets only small pending pods that fit on
	// existing nodes: a pending pod that needs a new node stops every consolidation (in both versions), and the pass
	// would then measure only failing searches.
	w := newWorld(b, nodes, pass == "provisioning")
	st := newStats()
	run := build(w, st)
	before := w.nodeClaimNames()
	st.reset()

	if os.Getenv("PERF_BLOCK") != "" {
		runtime.SetBlockProfileRate(1)
	}
	if f := os.Getenv("PERF_CPUPROFILE"); f != "" {
		lo.Must0(pprof.StartCPUProfile(lo.Must(os.Create(f))))
	}
	// With PERF_PROVISION=1 a provisioning batch for the pending pods runs PERF_PROVISION_DELAY (1s) into the pass,
	// in the same process, and again after it: provision-during-pass and provision-after-pass are their wall times,
	// provision-overlapped counts a batch that finished before the pass did.
	var provDone chan struct{}
	var provBatch func(context.Context) error
	if pass == "disruption" && os.Getenv("PERF_PROVISION") == "1" {
		provBatch = duringPass(w, st)
		provDone = make(chan struct{})
	}
	b.StartTimer()
	events0 := w.stateEvents.Load()
	var mem0, mem1 runtime.MemStats
	runtime.ReadMemStats(&mem0)
	cpu0, t0 := cpuTime(), time.Now()
	var passDone atomic.Bool
	if provBatch != nil {
		delay := lo.Must(time.ParseDuration(lo.CoalesceOrEmpty(os.Getenv("PERF_PROVISION_DELAY"), "1s")))
		go func() {
			defer close(provDone)
			time.Sleep(delay)
			start := time.Now()
			if err := provBatch(w.ctx); err != nil {
				fmt.Fprintf(os.Stderr, "provisioning during the pass: %v\n", err)
			}
			st.add("provision-during-pass", time.Since(start))
			if !passDone.Load() {
				st.count("provision-overlapped", 1)
			}
		}()
	}
	// With PERF_FIRST_DELETE=1, first-delete is the time from the pass's start to the first node marked for deletion,
	// polled every 10ms.
	if os.Getenv("PERF_FIRST_DELETE") == "1" {
		go func() {
			for !passDone.Load() {
				for n := range w.cluster.Nodes() {
					if n.MarkedForDeletion() {
						st.add("first-delete", time.Since(t0))
						return
					}
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
	}
	var err error
	w.initialNodeClaims = before
	if until, at, ok := timeline(os.Getenv("PERF_TIMELINE")); ok {
		err = w.runTimeline(w.ctx, run, until, at, st)
	} else if os.Getenv("PERF_SKIP_PASS") == "" {
		err = run(w.ctx)
	}
	passDone.Store(true)
	wall, cpu := time.Since(t0), cpuTime()-cpu0
	runtime.ReadMemStats(&mem1)
	st.count("state-events-during-pass", int(w.stateEvents.Load()-events0))
	b.StopTimer()
	if os.Getenv("PERF_CPUPROFILE") != "" {
		pprof.StopCPUProfile()
	}
	if provBatch != nil {
		<-provDone
		start := time.Now()
		if err := provBatch(w.ctx); err != nil {
			fmt.Fprintf(os.Stderr, "provisioning after the pass: %v\n", err)
		}
		st.add("provision-after-pass", time.Since(start))
	}
	var waits map[string]float64
	if os.Getenv("PERF_BLOCK") != "" {
		runtime.SetBlockProfileRate(0)
		waits = lockWaits()
	}

	r := result{Version: versionName, Pass: pass, Nodes: nodes, Shape: w.shape, WallMs: ms(wall), CPUMs: ms(cpu),
		Outcome: w.outcome(before), TimesMs: map[string]float64{}, Counts: st.counts, WaitsMs: waits, MaxProcs: runtime.GOMAXPROCS(0),
		Mallocs: mem1.Mallocs - mem0.Mallocs, AllocMB: float64(mem1.TotalAlloc-mem0.TotalAlloc) / (1 << 20)}
	if err != nil {
		r.Err = err.Error()
	}
	for k, d := range st.durations {
		r.TimesMs[k] = ms(d)
	}
	b.ReportMetric(r.WallMs, "wall-ms")
	b.ReportMetric(r.CPUMs, "cpu-ms")
	if out := os.Getenv("PERF_OUT"); out != "" {
		f := lo.Must(os.OpenFile(out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644))
		defer f.Close()
		lo.Must0(json.NewEncoder(f).Encode(r))
	}
	if os.Getenv("PERF_DEBUG") != "" {
		for _, sn := range w.cluster.ListNodes()[:3] {
			fmt.Fprintf(os.Stderr, "NODE %s init=%v taints=%v alloc=%v req=%v\n", sn.Name(), sn.Initialized(), sn.Taints(), sn.Allocatable(), sn.PodRequests())
		}
		reasons := map[string]int{}
		for _, e := range w.recorder.Events() {
			reasons[e.Reason+": "+e.Message]++
		}
		for k, n := range reasons {
			fmt.Fprintf(os.Stderr, "EVENT x%d %s\n", n, k)
		}
	}
	fmt.Fprintf(os.Stderr, "RESULT %s %s nodes=%d wall=%.0fms cpu=%.0fms %s err=%v mallocs=%d alloc=%.0fMB\n", versionName, pass, nodes, r.WallMs, r.CPUMs, r.Outcome, err, r.Mallocs, r.AllocMB)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// lockWaits sums the block profile's delays by the lock or condition a disruption-package frame waited on. Each
// sample is attributed to the innermost karpenter frame that called into the sync package.
func lockWaits() map[string]float64 {
	var buf bytes.Buffer
	lo.Must0(pprof.Lookup("block").WriteTo(&buf, 0))
	p := lo.Must(pprofile.Parse(&buf))
	out := map[string]float64{}
	for _, s := range p.Sample {
		var frames []string
		for _, loc := range s.Location {
			for _, line := range loc.Line {
				frames = append(frames, line.Function.Name)
			}
		}
		// frames[0] is the innermost.
		var prim, caller string
		for _, f := range frames {
			if prim == "" && (strings.HasPrefix(f, "sync.") || strings.HasPrefix(f, "runtime.chan") || strings.HasPrefix(f, "runtime.select")) {
				prim = f
				continue
			}
			if strings.HasPrefix(f, "sigs.k8s.io/karpenter/") {
				caller = strings.TrimPrefix(f, "sigs.k8s.io/karpenter/pkg/controllers/")
				break
			}
		}
		if caller == "" || prim == "" {
			continue
		}
		key := caller + " -> " + prim
		out[key] += float64(s.Value[1]) / 1e6
	}
	// Keep the 25 largest.
	keys := lo.Keys(out)
	sort.Slice(keys, func(i, j int) bool { return out[keys[i]] > out[keys[j]] })
	if len(keys) > 25 {
		for _, k := range keys[25:] {
			delete(out, k)
		}
	}
	return out
}
