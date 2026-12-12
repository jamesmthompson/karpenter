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

package scheduling

import "github.com/samber/lo"

// placementRules are the rules of where a pod may be placed, in the order they run: every rule of every placement,
// in provisioning, in every planning simulation, in the destinations check before each step and in its replay of a
// recorded placement. A rule checks a pod on an existing node (existing), on a planned NodeClaim (nodeClaim), or both;
// nil means it doesn't apply to that kind. replay says how a replay re-evaluates it (dependencies.go). A new placement
// constraint is one entry here, with its checks in a file of its own; TestPlacementSteps lists the rules and says what
// else adding one takes. Preferences.CouldLand is a looser prefilter that a replay narrows with: it may let through
// what a rule refuses, so a rule needn't appear there.
//
// A check is given what the rules before it found (fit) and returns it, narrowed or not. On a NodeClaim, a rule after
// "requirements" may narrow fit.requirements (that step's own copy); a single-valued requirement on a label key that
// isn't well known or restricted (pkg/apis/v1/labels.go) becomes a label of the NodeClaim created
// (resolveCustomLabelsFromRequirements). A static NodeClaim
// (IsStaticNodeClaim) launches from its NodePool's template alone, so a rule refuses it rather than narrow it.
var placementRules = []placementRule{
	{name: "consolidate-after", existing: (*ExistingNode).checkConsolidateAfter, replay: replayed},
	{name: "taints", existing: (*ExistingNode).checkTaints, nodeClaim: (*NodeClaim).checkTaints, replay: replayed},
	{name: "volume-limits", existing: (*ExistingNode).checkVolumeLimits, nodeClaim: (*NodeClaim).checkVolumeLimits, replay: replayed},
	{name: "host-ports", existing: (*ExistingNode).checkHostPorts, replay: replayed},
	{name: "resources", existing: (*ExistingNode).checkResources, replay: replayed},
	{name: "requirements", existing: (*ExistingNode).checkRequirements, nodeClaim: (*NodeClaim).checkRequirements, replay: replayed},
	{name: "volume-topology-and-topology", existing: (*ExistingNode).checkAlternatives, replay: replayAlternatives},
	{name: "volume-topology-topology-and-instance-types", nodeClaim: (*NodeClaim).checkAlternatives, replay: replayAlternatives},
}

// placementRule is one rule of placementRules.
type placementRule struct {
	name      string
	existing  func(*ExistingNode, existingNodeInput, existingNodeFit) (existingNodeFit, error)
	nodeClaim func(*NodeClaim, nodeClaimInput, nodeClaimFit) (nodeClaimFit, error)
	replay    func(placed) Replay
}

// existingNodeSteps are the steps of ExistingNode.CanAdd, in order: the placement rules that apply to existing nodes.
var existingNodeSteps = lo.FilterMap(placementRules, func(r placementRule, _ int) (existingNodeStep, bool) {
	return existingNodeStep{name: r.name, check: r.existing, replay: r.replay}, r.existing != nil
})

// nodeClaimSteps are the steps of NodeClaim.CanAdd, in order: the placement rules that apply to planned NodeClaims.
var nodeClaimSteps = lo.FilterMap(placementRules, func(r placementRule, _ int) (nodeClaimStep, bool) {
	return nodeClaimStep{name: r.name, check: r.nodeClaim, replay: r.replay}, r.nodeClaim != nil
})
