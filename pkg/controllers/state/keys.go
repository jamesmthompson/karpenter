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
	"sync"
	"sync/atomic"
)

// The change log records, for each key, the version of cluster state at which it last changed. Its one reader is
// multi-node consolidation, which skips a search whose candidates (each node with its pods, its queue membership and
// its NodePool) haven't changed since the search last found nothing (MultiNodeConsolidation.unchanged): a generation
// shortcut, which can only miss a move until the next search, never change what a check decides.

// KeyKind is the kind of thing a Key names.
type KeyKind uint8

const (
	// KindNode is a state node: its Node and NodeClaim objects, its mark for deletion, its nomination, and the pods
	// bound to it.
	KindNode KeyKind = iota
	// KindNodePoolSpec is a NodePool object, recorded by the NodePool informer.
	KindNodePoolSpec
	// KindQueue is a node's membership in the disruption queue, recorded by the queue.
	KindQueue
)

// Key names one thing a change touched.
type Key struct {
	Kind KeyKind
	Name string
}

func NodeKey(providerID string) Key   { return Key{Kind: KindNode, Name: providerID} }
func NodePoolSpecKey(name string) Key { return Key{Kind: KindNodePoolSpec, Name: name} }
func QueueKey(providerID string) Key  { return Key{Kind: KindQueue, Name: providerID} }

// maxKeys bounds the change log. When it holds more keys, the older half is forgotten and treated as changed at the
// newest forgotten version (floor), which can only make a search look changed, never unchanged.
const maxKeys = 1 << 20

// changeLog records, for every key, the version at which it last changed. version is the global sequence (Cluster's
// Version); epoch changes when everything is stale at once (Reset).
type changeLog struct {
	version atomic.Uint64
	epoch   atomic.Uint64

	mu    sync.RWMutex
	last  map[Key]uint64
	floor uint64
}

func newChangeLog() *changeLog { return &changeLog{last: map[Key]uint64{}} }

// record increments the version and records it as the last change of every key.
func (l *changeLog) record(keys ...Key) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	v := l.version.Add(1)
	for _, k := range keys {
		l.last[k] = v
	}
	if len(l.last) > maxKeys {
		l.prune(v)
	}
	return v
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

// Epoch changes when every result computed from cluster state becomes stale at once (Reset).
func (c *Cluster) Epoch() uint64 { return c.changes.epoch.Load() }

// ChangedSince returns the first of keys that changed after version at, if any.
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

// Changed records a change to something that is not cluster state but that the change log names: a NodePool object
// (its informer) or queue membership (the disruption queue).
func (c *Cluster) Changed(keys ...Key) { c.changes.record(keys...) }
