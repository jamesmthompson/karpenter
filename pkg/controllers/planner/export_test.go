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

package planner

import (
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
)

// LaunchOnlyMove is a checked provisioning move that deletes nothing and launches one NodeClaim in pool. Its predicate
// is the limits check.
func LaunchOnlyMove(p *Planner, pool string) *disruption.Move {
	checks := disruption.NewChecks(p.clock, p.cluster, p.kubeClient, p.provisioner, p.cloudProvider, p.recorder, p.queue, p.clusterCost)
	return disruption.NewProvisioningMove(p.provisioning, []disruption.Check{checks.Limits()},
		[]*disruption.Replacement{{NodeClaim: &pscheduling.NodeClaim{NodeClaimTemplate: pscheduling.NodeClaimTemplate{NodePoolName: pool}}}}, pscheduling.Results{})
}
