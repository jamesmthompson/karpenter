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

package state

import (
	"fmt"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/types"
)

// KeyKind is the kind of thing a Key names.
type KeyKind uint8

const (
	// KindNode is a StateNode: its Node and NodeClaim, taints, labels, conditions, mark for deletion, nomination,
	// buffer-pod count, and the set and requests of the pods bound to it. Named by provider ID.
	KindNode KeyKind = iota
	// KindPool is a NodePool's member nodes and their usage, disrupting and initialized counts, and its NodePoolState
	// counts. Named by NodePool name.
	KindPool
	// KindPendingPod is one pod that is or was unbound. Named by namespace/name.
	KindPendingPod
	// KindPending is the set of pending pods as a whole. It has one key.
	KindPending
	// KindNamespace stands for topology: any pod change in the namespace. Named by namespace.
	KindNamespace
	// KindNodePoolSpec is a NodePool object. Named by NodePool name.
	KindNodePoolSpec
	// KindPDB is one PodDisruptionBudget, named namespace/name. PDBInNamespace(ns) changes when a PDB in ns is created,
	// deleted or changes its spec, which can change which pods it selects.
	KindPDB
	// KindQueue is a node's membership in the disruption queue (named by provider ID), or a NodeClaim's being launched
	// by a move in the queue (named nodeclaim/<name>).
	KindQueue
	// KindInstanceTypes is the instance types and their offerings. It has one key.
	KindInstanceTypes
	// KindPricing is the offerings' prices. It has one key.
	KindPricing
	// KindDaemonSets is the DaemonSets. It has one key.
	KindDaemonSets
	// KindDRA is ResourceSlices and ResourceClaims. It has one key.
	KindDRA
	// KindNodeSet is which nodes cluster state has and the NodePool each belongs to. It has one key.
	KindNodeSet
	numKinds
)

var kindNames = [numKinds]string{"node", "pool", "pending-pod", "pending", "namespace", "nodepool-spec", "pdb", "queue",
	"instance-types", "pricing", "daemonsets", "dra", "node-set"}

func (k KeyKind) String() string {
	if k < numKinds {
		return kindNames[k]
	}
	return fmt.Sprintf("kind-%d", k)
}

// Key names one thing whose changes cluster state records (Cluster.LastChanged). A result computed from cluster state
// can list the keys it read and is still valid while none of them has changed.
type Key struct {
	Kind KeyKind
	Name string
}

func (k Key) String() string { return k.Kind.String() + "/" + k.Name }

func NodeKey(providerID string) Key   { return Key{Kind: KindNode, Name: providerID} }
func PoolKey(nodePool string) Key     { return Key{Kind: KindPool, Name: nodePool} }
func NamespaceKey(ns string) Key      { return Key{Kind: KindNamespace, Name: ns} }
func NodePoolSpecKey(name string) Key { return Key{Kind: KindNodePoolSpec, Name: name} }
func PendingPodKey(pod types.NamespacedName) Key {
	return Key{Kind: KindPendingPod, Name: pod.String()}
}
func PDBKey(pdb types.NamespacedName) Key { return Key{Kind: KindPDB, Name: pdb.String()} }

// PDBInNamespaceKey changes whenever a PDB in ns is created or deleted or its spec changes.
func PDBInNamespaceKey(ns string) Key { return Key{Kind: KindPDB, Name: ns + "/*"} }

// QueueKey is a node's membership in the disruption queue.
func QueueKey(providerID string) Key { return Key{Kind: KindQueue, Name: providerID} }

// LaunchingKey is a NodeClaim's being launched by a move in the disruption queue.
func LaunchingKey(nodeClaimName string) Key {
	return Key{Kind: KindQueue, Name: "nodeclaim/" + nodeClaimName}
}

var (
	PendingKey       = Key{Kind: KindPending}
	InstanceTypesKey = Key{Kind: KindInstanceTypes}
	PricingKey       = Key{Kind: KindPricing}
	DaemonSetsKey    = Key{Kind: KindDaemonSets}
	DRAKey           = Key{Kind: KindDRA}
	NodeSetKey       = Key{Kind: KindNodeSet}
)

// maxKeys bounds the change log. When it holds more keys, the older half is forgotten and treated as changed at the
// newest forgotten version (floor), which can only make a result look stale, never valid.
const maxKeys = 1 << 20

// PendingChange is a recorded change to a pod that is or was pending.
type PendingChange struct {
	Version uint64
	Pod     types.NamespacedName
}

// pendingLogSize bounds the log of pending-pod changes. A reader that falls further behind is told the log is
// incomplete.
const pendingLogSize = 1 << 14

// changeLog records, for every key, the version at which it last changed. version is the global sequence (Cluster's
// Version); epoch changes when everything is stale at once (Reset).
type changeLog struct {
	version atomic.Uint64
	epoch   atomic.Uint64

	mu    sync.RWMutex
	last  map[Key]uint64
	kinds [numKinds]uint64
	floor uint64

	pending      []PendingChange
	pendingStart int // index of the oldest entry once the ring is full

	// tracked are the kinds whose informers are running, so their changes are recorded as they happen.
	tracked [numKinds]atomic.Bool
}

func newChangeLog() *changeLog { return &changeLog{last: map[Key]uint64{}} }

// record increments the version and records it as the last change of every key.
func (l *changeLog) record(keys ...Key) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	v := l.version.Add(1)
	for _, k := range keys {
		l.last[k] = v
		l.kinds[k.Kind] = v
		if k.Kind == KindPendingPod {
			l.appendPending(v, k.Name)
		}
	}
	if len(l.last) > maxKeys {
		l.prune(v)
	}
	return v
}

func (l *changeLog) appendPending(v uint64, name string) {
	ns, n := splitNamespacedName(name)
	c := PendingChange{Version: v, Pod: types.NamespacedName{Namespace: ns, Name: n}}
	if len(l.pending) < pendingLogSize {
		l.pending = append(l.pending, c)
		return
	}
	l.pending[l.pendingStart] = c
	l.pendingStart = (l.pendingStart + 1) % pendingLogSize
}

func splitNamespacedName(s string) (string, string) {
	for i := 0; i < len(s); i++ {
		if s[i] == '/' {
			return s[:i], s[i+1:]
		}
	}
	return "", s
}

// prune forgets the keys that changed in the older half of the versions since the floor.
func (l *changeLog) prune(v uint64) {
	cut := l.floor + (v-l.floor)/2
	for k, kv := range l.last {
		if kv <= cut {
			delete(l.last, k)
		}
	}
	l.floor = cut
}

func (l *changeLog) lastChanged(k Key) uint64 {
	if v, ok := l.last[k]; ok {
		return v
	}
	return l.floor
}

// LastChanged is the version at which k last changed, or 0 if it never did.
func (c *Cluster) LastChanged(k Key) uint64 {
	c.changes.mu.RLock()
	defer c.changes.mu.RUnlock()
	return c.changes.lastChanged(k)
}

// KindLastChanged is the version at which any key of kind last changed.
func (c *Cluster) KindLastChanged(kind KeyKind) uint64 {
	c.changes.mu.RLock()
	defer c.changes.mu.RUnlock()
	return c.changes.kinds[kind]
}

// Epoch changes when every result computed from cluster state becomes stale at once (Reset).
func (c *Cluster) Epoch() uint64 { return c.changes.epoch.Load() }

// ChangedSince returns the first of keys that changed after version at, if any. A result computed from cluster state
// that read the version before its first read, and only the things keys name, is still valid when none has.
func (c *Cluster) ChangedSince(at uint64, keys ...Key) (Key, bool) {
	c.changes.mu.RLock()
	defer c.changes.mu.RUnlock()
	for _, k := range keys {
		if c.changes.lastChanged(k) > at {
			return k, true
		}
	}
	return Key{}, false
}

// Changed records a change to things that are not cluster state but that results computed from it read: NodePool
// objects, PDBs, the disruption queue, instance types and prices, DaemonSets, DRA objects. Their informers and owners
// call it.
func (c *Cluster) Changed(keys ...Key) { c.changes.record(keys...) }

// PendingChangesSince returns the pods that are or were pending and changed after version at, oldest first. complete
// is false if the log no longer reaches back to at, and some changes are missing.
func (c *Cluster) PendingChangesSince(at uint64) (changes []PendingChange, complete bool) {
	c.changes.mu.RLock()
	defer c.changes.mu.RUnlock()
	n := len(c.changes.pending)
	for i := 0; i < n; i++ {
		if e := c.changes.pending[(c.changes.pendingStart+i)%n]; e.Version > at {
			changes = append(changes, e)
		}
	}
	// A full ring has dropped older entries: it is complete only if its oldest entry is not newer than at.
	complete = n < pendingLogSize || c.changes.pending[c.changes.pendingStart].Version <= at
	return changes, complete
}

// Track records that changes to kind are recorded as they happen: its informer is running. Results that read things of
// an untracked kind must find their changes some other way.
func (c *Cluster) Track(kind KeyKind) { c.changes.tracked[kind].Store(true) }

// Tracks reports whether changes to kind are recorded as they happen (Track).
func (c *Cluster) Tracks(kind KeyKind) bool { return c.changes.tracked[kind].Load() }
