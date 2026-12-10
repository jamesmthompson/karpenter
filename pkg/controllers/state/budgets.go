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
	"github.com/awslabs/operatorpkg/status"

	"fmt"
	"iter"
	"maps"
	"sync"

	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
)

// BudgetFacts are what a node contributes to its NodePool's disruption budgets.
type BudgetFacts struct {
	// Counts is whether the node counts towards the NodePool's size, which budgets given as a percentage use.
	Counts bool
	// Disrupting is whether a disruption of the node is in flight: it is marked for deletion, rebooting or
	// re-initializing after a reboot. It counts against every reason's budget.
	Disrupting bool
	// NotReady is whether the node is not ready. It counts against every reason's budget but Unhealthy's.
	NotReady bool
}

// DisruptingFor reports whether the node is subtracted from the allowed disruptions for reason.
func (f BudgetFacts) DisruptingFor(reason v1.DisruptionReason) bool {
	return f.Counts && (f.Disrupting || (f.NotReady && reason != v1.DisruptionReasonUnhealthy))
}

// BudgetFacts returns what the node contributes to its NodePool's disruption budgets.
func (in *StateNode) BudgetFacts() BudgetFacts {
	// We only consider nodes that we own and are initialized towards the total.
	// If a node is launched/registered, but not initialized, pods aren't scheduled
	// to the node, and these are treated as unhealthy until they're cleaned up.
	// This prevents odd roundup cases with percentages where replacement nodes that
	// aren't initialized could be counted towards the total, resulting in more disruptions
	// to active nodes than desired, where Karpenter should wait for these nodes to be
	// healthy before continuing. Reboot resets Initialized at issuance, but the node
	// still counts against the budget until it re-initializes after the reboot
	// succeeds, so a stuck re-initialization keeps holding the budget.
	rebootDisrupting := in.RebootInProgress() || in.RebootReinitializing()
	if !in.Managed() || (!in.Initialized() && !rebootDisrupting) {
		return BudgetFacts{}
	}

	// Additionally, don't consider nodeclaims that have the terminating condition. A nodeclaim should have
	// the Terminating condition only when the node is drained and cloudprovider.Delete() was successful
	// on the underlying cloud provider machine.
	if in.NodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeInstanceTerminating).IsTrue() {
		return BudgetFacts{}
	}

	// A node is subtracted from the allowed disruptions when it is:
	//   1. Marked for deletion (a disruption is already in flight),
	//   2. Rebooting or re-initializing after a reboot (an in-place disruption is still in flight), for every reason, or
	//   3. NotReady — EXCEPT for the Unhealthy (repair) budget.
	// Repair must not count merely-unhealthy nodes: NotReady is precisely repair's trigger, so counting those
	// nodes against the repair budget would let a wave of unhealthy nodes starve the very budget that repairs them
	// (a node.health cohort could zero the budget and freeze repair). An in-flight repair still counts once its
	// candidate is MarkedForDeletion. Other reasons keep the reason-agnostic "unhealthy nodes consume budget"
	// semantics introduced for consolidation/drift (kubernetes-sigs/karpenter#981).
	// Count reboots against every disruption budget until the node re-initializes, otherwise
	// other methods could disrupt concurrently and exceed the NodePool budget.
	// A rebooting NodeClaim can count while it has no Node object (deleted, or not registered again yet); it is not
	// ready.
	return BudgetFacts{
		Counts:     true,
		Disrupting: in.MarkedForDeletion() || rebootDisrupting,
		NotReady:   in.Node == nil || nodeutils.GetCondition(in.Node, corev1.NodeReady).Status != corev1.ConditionTrue,
	}
}

// BudgetCount is a NodePool's nodes as its disruption budgets count them: the sums of its nodes' BudgetFacts.
type BudgetCount struct {
	// Nodes is how many of its nodes count towards its size.
	Nodes int
	// Disrupting is how many of those are disrupting.
	Disrupting int
	// DisruptingOrNotReady is how many of those are disrupting or not ready.
	DisruptingOrNotReady int
}

// DisruptingFor is how many of the NodePool's nodes are subtracted from its allowed disruptions for reason.
func (b BudgetCount) DisruptingFor(reason v1.DisruptionReason) int {
	if reason == v1.DisruptionReasonUnhealthy {
		return b.Disrupting
	}
	return b.DisruptingOrNotReady
}

func (b *BudgetCount) add(f BudgetFacts, sign int) {
	if !f.Counts {
		return
	}
	b.Nodes += sign
	if f.Disrupting {
		b.Disrupting += sign
	}
	if f.Disrupting || f.NotReady {
		b.DisruptingOrNotReady += sign
	}
}

// budgetCounts keeps each NodePool's BudgetCount current: every change that can alter a node's BudgetFacts recounts
// that node (Cluster.recount). Writers hold the cluster's lock and mu; readers take only mu, so reading a NodePool's count waits
// for no other reader of cluster state and copies nothing.
type budgetCounts struct {
	mu     sync.Mutex
	byPool map[string]BudgetCount
	// byNode is what each node last contributed, and to which NodePool.
	byNode map[string]nodeBudget
}

type nodeBudget struct {
	pool  string
	facts BudgetFacts
}

func newBudgetCounts() *budgetCounts {
	return &budgetCounts{byPool: map[string]BudgetCount{}, byNode: map[string]nodeBudget{}}
}

func (b *budgetCounts) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.byPool, b.byNode = map[string]BudgetCount{}, map[string]nodeBudget{}
}

// recount recounts the budget counts of the nodes with providerIDs ("" names none), after a change that can alter
// their BudgetFacts. c.mu must be held for writing.
func (c *Cluster) recount(providerIDs ...string) {
	var b *budgetCounts
	for _, id := range providerIDs {
		if id == "" {
			continue
		}
		if b == nil {
			b = c.budgets
			b.mu.Lock()
			defer b.mu.Unlock()
		}
		var now nodeBudget
		if n, ok := c.nodes[id]; ok {
			now = nodeBudget{pool: n.Labels()[v1.NodePoolLabelKey], facts: n.BudgetFacts()}
		}
		then := b.byNode[id]
		if now == then {
			continue
		}
		b.move(then, -1)
		b.move(now, 1)
		if now.facts.Counts {
			b.byNode[id] = now
		} else {
			delete(b.byNode, id)
		}
	}
}

func (b *budgetCounts) move(nb nodeBudget, sign int) {
	if !nb.facts.Counts {
		return
	}
	count := b.byPool[nb.pool]
	count.add(nb.facts, sign)
	if count == (BudgetCount{}) {
		delete(b.byPool, nb.pool)
	} else {
		b.byPool[nb.pool] = count
	}
}

// BudgetCount returns a NodePool's nodes as its disruption budgets count them, as cluster state is now.
func (c *Cluster) BudgetCount(nodePool string) BudgetCount {
	c.budgets.mu.Lock()
	defer c.budgets.mu.Unlock()
	return c.budgets.byPool[nodePool]
}

// CountBudgets counts nodes into their NodePools' BudgetCounts from scratch. It is the one recount: VerifyBudgetCounts
// compares the kept counts with it, and pod deletion cost ranking counts with it.
func CountBudgets(nodes iter.Seq[*StateNode]) map[string]BudgetCount {
	out := map[string]BudgetCount{}
	for n := range nodes {
		pool := n.Labels()[v1.NodePoolLabelKey]
		count := out[pool]
		count.add(n.BudgetFacts(), 1)
		if count != (BudgetCount{}) {
			out[pool] = count
		}
	}
	return out
}

// VerifyBudgetCounts recounts every NodePool's BudgetCount from the state nodes and returns an error if a kept count
// differs. Shadow mode and the specs call it.
func (c *Cluster) VerifyBudgetCounts() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	fresh := CountBudgets(maps.Values(c.nodes))
	c.budgets.mu.Lock()
	defer c.budgets.mu.Unlock()
	for pool := range fresh {
		if fresh[pool] != c.budgets.byPool[pool] {
			return fmt.Errorf("NodePool %q: kept budget count %+v, recounted %+v", pool, c.budgets.byPool[pool], fresh[pool])
		}
	}
	for pool := range c.budgets.byPool {
		if _, ok := fresh[pool]; !ok {
			return fmt.Errorf("NodePool %q: kept budget count %+v, recounted none", pool, c.budgets.byPool[pool])
		}
	}
	return nil
}
