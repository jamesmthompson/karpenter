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

import "github.com/samber/lo"

// DeepCopyNodes copies every state node. Cluster state replaces its records and never edits them, so readers don't
// need copies; only upstream's disruption path, which may write into what it reads, uses this. It goes when the last
// disruption method runs in the planner.
func (c *Cluster) DeepCopyNodes() StateNodes {
	return lo.Map(c.ListNodes(), func(n *StateNode, _ int) *StateNode { return n.DeepCopy() })
}
