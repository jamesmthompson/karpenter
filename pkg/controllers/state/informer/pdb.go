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

package informer

import (
	"context"
	"sync"

	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
)

// PDBController records changes to PodDisruptionBudgets in cluster state's change log, so results computed from them
// (the disruption checks' candidates and destinations) read them again. Every change records the PDB's key. A change
// that can change which pods it selects (it is created or deleted, or its spec changes) also records its namespace's
// PDB key, which results depend on for every namespace whose pods they read.
type PDBController struct {
	kubeClient client.Client
	cluster    *state.Cluster

	mu          sync.Mutex
	generations map[types.NamespacedName]int64
}

func NewPDBController(kubeClient client.Client, cluster *state.Cluster) *PDBController {
	return &PDBController{kubeClient: kubeClient, cluster: cluster, generations: map[types.NamespacedName]int64{}}
}

func (c *PDBController) Name() string {
	return "state.pdb"
}

func (c *PDBController) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())

	pdb := &policyv1.PodDisruptionBudget{}
	if err := c.kubeClient.Get(ctx, req.NamespacedName, pdb); err != nil {
		if !errors.IsNotFound(err) {
			return reconcile.Result{}, err
		}
		c.mu.Lock()
		delete(c.generations, req.NamespacedName)
		c.mu.Unlock()
		c.cluster.Changed(state.PDBKey(req.NamespacedName), state.PDBInNamespaceKey(req.Namespace))
		return reconcile.Result{}, nil
	}
	c.mu.Lock()
	gen, known := c.generations[req.NamespacedName]
	c.generations[req.NamespacedName] = pdb.Generation
	c.mu.Unlock()
	if !known || gen != pdb.Generation {
		c.cluster.Changed(state.PDBKey(req.NamespacedName), state.PDBInNamespaceKey(req.Namespace))
	} else {
		c.cluster.Changed(state.PDBKey(req.NamespacedName))
	}
	return reconcile.Result{}, nil
}

func (c *PDBController) Register(ctx context.Context, m manager.Manager) error {
	c.cluster.Track(state.KindPDB)
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		For(&policyv1.PodDisruptionBudget{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), minReconciles, maxReconciles)}).
		Complete(c)
}
