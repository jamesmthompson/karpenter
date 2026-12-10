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

package provisioning

import (
	"fmt"
	"math"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// This file is the NodePool limits rule for launching, the one place it is written. Provisioner.Create, static
// provisioning, the disruption limits check and the static disruption generators call it.

// NodeLimit is a NodePool's node limit, or no limit.
func NodeLimit(np *v1.NodePool) int64 {
	limit, ok := np.Spec.Limits[resources.Node]
	return lo.Ternary(ok, limit.Value(), int64(math.MaxInt64))
}

// StaticRoom is how many more static NodeClaims np has room for under its node limit, given the nodes counting against
// it (NodePoolState.UsedNodeCount): the batched form of LimitsAllow's node-limit part.
func StaticRoom(np *v1.NodePool, used int64) int64 {
	return max(NodeLimit(np)-used, 0)
}

// LimitsAllow is the NodePool limits rule for launching in np: its usage does not already exceed its limits, and it
// has room under its node limit (StaticRoom) for static more static NodeClaims.
func LimitsAllow(np *v1.NodePool, usage corev1.ResourceList, used int64, static int64) error {
	if err := np.Spec.Limits.ExceededBy(usage); err != nil {
		return err
	}
	if static == 0 {
		return nil
	}
	if room := StaticRoom(np, used); room < static {
		return fmt.Errorf("static NodePool %s has room for %d more nodes, the move launches %d", np.Name, room, static)
	}
	return nil
}
