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

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"

	"github.com/samber/lo"
)

// The placement rules. Adding one means adding it to placementRules (placement.go), with its check on an existing node
// and on a planned NodeClaim (nil where it doesn't apply) and a replay function that says how a replay re-evaluates it
// (dependencies.go), adding its name here, and adding a case that changes what the rule reads to the randomized replay
// spec (pkg/controllers/disruption/replay_test.go).
var wantPlacementRules = []string{"consolidate-after", "taints", "volume-limits", "host-ports", "resources", "requirements",
	"volume-topology-and-topology", "volume-topology-topology-and-instance-types"}

// The steps each kind of destination runs, in order, which placementRules make.
var (
	wantExistingNodeSteps = []string{"consolidate-after", "taints", "volume-limits", "host-ports", "resources", "requirements", "volume-topology-and-topology"}
	wantNodeClaimSteps    = []string{"taints", "volume-limits", "requirements", "volume-topology-topology-and-instance-types"}
)

// TestPlacementSteps checks, structurally, that a placement check is only its steps, so that every check it makes
// says how a replay re-evaluates it: each CanAdd is a single loop over its steps, every step has a check and a replay
// function, and the steps are the ones listed above.
func TestPlacementSteps(t *testing.T) {
	if got := lo.Map(placementRules, func(r placementRule, _ int) string { return r.name }); !equal(got, wantPlacementRules) {
		t.Errorf("placementRules are %v, the test lists %v", got, wantPlacementRules)
	}
	for _, r := range placementRules {
		if (r.existing == nil && r.nodeClaim == nil) || r.replay == nil {
			t.Errorf("placement rule %q needs a check and a replay function", r.name)
		}
	}
	if got := lo.Map(existingNodeSteps, func(s existingNodeStep, _ int) string { return s.name }); !equal(got, wantExistingNodeSteps) {
		t.Errorf("existingNodeSteps are %v, the test lists %v", got, wantExistingNodeSteps)
	}
	if got := lo.Map(nodeClaimSteps, func(s nodeClaimStep, _ int) string { return s.name }); !equal(got, wantNodeClaimSteps) {
		t.Errorf("nodeClaimSteps are %v, the test lists %v", got, wantNodeClaimSteps)
	}
	for _, s := range existingNodeSteps {
		if s.check == nil || s.replay == nil {
			t.Errorf("existing node step %q needs both a check and a replay function", s.name)
		}
	}
	for _, s := range nodeClaimSteps {
		if s.check == nil || s.replay == nil {
			t.Errorf("NodeClaim step %q needs both a check and a replay function", s.name)
		}
	}
	for file, steps := range map[string]string{"existingnode.go": "existingNodeSteps", "nodeclaim.go": "nodeClaimSteps"} {
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		canAdd, ok := lo.Find(f.Decls, func(d ast.Decl) bool {
			fn, ok := d.(*ast.FuncDecl)
			return ok && fn.Name.Name == "CanAdd"
		})
		if !ok {
			t.Fatalf("%s has no CanAdd", file)
		}
		checkOnlySteps(t, file, canAdd.(*ast.FuncDecl), steps)
	}
}

// checkOnlySteps fails unless fn's body is: assignments that build its input and its first fit, one range loop over
// steps whose body only calls step.check and returns on its error, and a return.
func checkOnlySteps(t *testing.T, file string, fn *ast.FuncDecl, steps string) {
	t.Helper()
	body := fn.Body.List
	if len(body) < 2 {
		t.Fatalf("%s: CanAdd is too short to be a loop over %s", file, steps)
	}
	loops := 0
	for i, stmt := range body {
		switch s := stmt.(type) {
		case *ast.AssignStmt, *ast.DeclStmt:
			// Building the input and the first fit: no calls but composite literals.
			ast.Inspect(stmt, func(n ast.Node) bool {
				if _, ok := n.(*ast.CallExpr); ok {
					t.Errorf("%s: CanAdd calls something outside the loop over %s, at statement %d", file, steps, i)
				}
				return true
			})
		case *ast.RangeStmt:
			loops++
			if id, ok := s.X.(*ast.Ident); !ok || id.Name != steps {
				t.Errorf("%s: CanAdd's loop isn't over %s", file, steps)
			}
			calls := 0
			ast.Inspect(s.Body, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok || sel.Sel.Name != "check" {
						t.Errorf("%s: CanAdd's loop calls something other than step.check", file)
					}
					calls++
				}
				return true
			})
			if calls != 1 {
				t.Errorf("%s: CanAdd's loop makes %d calls, want only step.check", file, calls)
			}
		case *ast.ReturnStmt:
			if i != len(body)-1 {
				t.Errorf("%s: CanAdd returns before its last statement", file)
			}
		default:
			t.Errorf("%s: CanAdd has a %T outside the loop over %s", file, stmt, steps)
		}
	}
	if loops != 1 {
		t.Errorf("%s: CanAdd has %d loops over its steps, want 1", file, loops)
	}
}

func equal(a, b []string) bool {
	return len(a) == len(b) && lo.EveryBy(lo.Range(len(a)), func(i int) bool { return a[i] == b[i] })
}

// TestUnsaidReplay checks that a step's replay that says nothing counts as not replayed.
func TestUnsaidReplay(t *testing.T) {
	if why := (Replay{}).unreplayable("new-step"); why == "" {
		t.Error("a zero Replay must make the placement unreplayable")
	}
	if why := Replayed().unreplayable("new-step"); why != "" {
		t.Errorf("Replayed() is unreplayable: %s", why)
	}
}
