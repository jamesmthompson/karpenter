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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/controllers/planner"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
)

func source(providerID string) *planner.Candidate {
	n := state.NewNode()
	n.Node = &corev1.Node{Spec: corev1.NodeSpec{ProviderID: providerID}}
	return &planner.Candidate{StateNode: n}
}

func pod(uid string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)}}
}

func launch(pool string) *planner.Launch {
	return &planner.Launch{NodeClaim: &pscheduling.NodeClaim{NodeClaimTemplate: pscheduling.NodeClaimTemplate{NodePoolName: pool}}}
}

// TestFootprintFromActions: a move's footprint is derived from its actions alone. A move with sources holds the
// limits of the NodePools it launches in (its limits check rechecks them); a move with no sources (provisioning)
// holds none.
func TestFootprintFromActions(t *testing.T) {
	a := source("a")
	replace := &planner.Move{Actions: []planner.Action{
		{Kind: planner.CloseNode, Source: a},
		{Kind: planner.AddNode, Launch: launch("pool")},
		{Kind: planner.UnbindPod, Pod: pod("p"), Node: a.Key()},
		{Kind: planner.BindPod, Pod: pod("p"), Node: planner.NewNodeName(0)},
		{Kind: planner.BindPod, Pod: pod("q"), Node: "b"},
		{Kind: planner.RemoveNode, Source: a},
	}}
	f := replace.Footprint()
	if !f.Sources.Has("a") || f.Sources.Len() != 1 || !f.Destinations.Has("b") || f.Destinations.Len() != 1 ||
		!f.Pods.Has("p") || !f.Pods.Has("q") || !f.Limits.Has("pool") {
		t.Errorf("footprint = %+v", f)
	}
	if got := len(replace.Sources()); got != 1 {
		t.Errorf("Sources() has %d entries, want 1", got)
	}

	provision := &planner.Move{Actions: []planner.Action{
		{Kind: planner.AddNode, Launch: launch("pool")},
		{Kind: planner.BindPod, Pod: pod("r"), Node: planner.NewNodeName(0), Pending: true},
	}}
	if f := provision.Footprint(); f.Limits.Len() != 0 {
		t.Errorf("a provisioning move holds limits %v", f.Limits)
	}
	if !provision.Footprint().Overlaps(provision.Footprint()) {
		t.Error("a move's footprint doesn't overlap itself")
	}
	if replace.Footprint().Overlaps(provision.Footprint()) {
		t.Error("moves with disjoint nodes and pods overlap")
	}
	replace.Claim(sets.New("c"))
	if !replace.Footprint().Destinations.Has("c") {
		t.Error("a claimed node is not in the footprint")
	}
}
