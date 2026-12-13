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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/sets"
)

var (
	promiseLine = regexp.MustCompile(`^\*\*(F\d+)\*\* `)
	backquoted  = regexp.MustCompile("`([^`]+)`")
	promiseTest = regexp.MustCompile(`\{id: "(F\d+)"`)
)

// TestEveryRuleHasAPromise fails if an entry of the framework's rule lists (moveRules, countedRules, ruleStates,
// placementRules), or an exported check of this package or of the disruption methods, is named by no promise's
// "Rules:" line in PROMISES.md, or if a promise has no property test in promises_test.go, or the other way round. A
// new rule can't be added without saying what it promises.
func TestEveryRuleHasAPromise(t *testing.T) {
	promises, named := readPromises(t, "PROMISES.md")

	want := map[string]string{}
	for _, r := range moveRules {
		want[r.name] = "moveRules"
	}
	for _, r := range countedRules {
		want[r.name()] = "countedRules"
	}
	for _, state := range ruleStates {
		name := runtime.FuncForPC(reflect.ValueOf(state).Pointer()).Name()
		want[name[strings.LastIndex(name, ".")+1:]] = "ruleStates"
	}
	for _, name := range placementRuleNames(t, filepath.Join("..", "provisioning", "scheduling", "placement.go")) {
		want[name] = "placementRules"
	}
	for _, dir := range []string{".", filepath.Join("..", "disruption")} {
		for _, name := range exportedChecks(t, dir) {
			want[name] = "an exported check in " + dir
		}
	}
	if len(want) < 20 {
		t.Fatalf("found only %d rules and checks, the test reads the lists wrong: %v", len(want), want)
	}
	for name, from := range want {
		if !named.Has(name) {
			t.Errorf("%q (%s) is named by no promise in PROMISES.md: add it to the Rules line of the promise it keeps, or write that promise", name, from)
		}
	}

	src, err := os.ReadFile("promises_test.go")
	if err != nil {
		t.Fatal(err)
	}
	tested := sets.New[string]()
	for _, m := range promiseTest.FindAllStringSubmatch(string(src), -1) {
		tested.Insert(m[1])
	}
	for _, id := range promises {
		if !tested.Has(id) {
			t.Errorf("promise %s has no property test in promises_test.go", id)
		}
	}
	for _, id := range sets.List(tested) {
		if !slices.Contains(promises, id) {
			t.Errorf("promises_test.go tests %s, which PROMISES.md doesn't have", id)
		}
	}
}

// readPromises returns the IDs of PROMISES.md's promises, in order, and every name in backquotes on their Rules lines.
func readPromises(t *testing.T, path string) ([]string, sets.Set[string]) {
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	named := sets.New[string]()
	// A Rules line may wrap onto indented lines.
	inRules := false
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if m := promiseLine.FindStringSubmatch(line); m != nil {
			if slices.Contains(ids, m[1]) {
				t.Errorf("PROMISES.md has %s twice", m[1])
			}
			ids = append(ids, m[1])
		}
		switch {
		case len(ids) > 0 && strings.HasPrefix(trimmed, "- Rules:"):
			inRules = true
		case strings.HasPrefix(trimmed, "- ") || !strings.HasPrefix(line, " "):
			inRules = false
		}
		if inRules {
			for _, m := range backquoted.FindAllStringSubmatch(line, -1) {
				named.Insert(m[1])
			}
		}
	}
	if len(ids) == 0 {
		t.Fatalf("%s has no promises", path)
	}
	return ids, named
}

// placementRuleNames are the names of the entries of placementRules, read from the source: the list is unexported in
// another package.
func placementRuleNames(t *testing.T, path string) []string {
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	ast.Inspect(f, func(n ast.Node) bool {
		spec, ok := n.(*ast.ValueSpec)
		if !ok || len(spec.Names) != 1 || spec.Names[0].Name != "placementRules" || len(spec.Values) != 1 {
			return true
		}
		list, ok := spec.Values[0].(*ast.CompositeLit)
		if !ok {
			return false
		}
		for _, elt := range list.Elts {
			entry, ok := elt.(*ast.CompositeLit)
			if !ok {
				continue
			}
			for _, field := range entry.Elts {
				kv, ok := field.(*ast.KeyValueExpr)
				if !ok || kv.Key.(*ast.Ident).Name != "name" {
					continue
				}
				if lit, ok := kv.Value.(*ast.BasicLit); ok {
					name, _ := strconv.Unquote(lit.Value)
					names = append(names, name)
				}
			}
		}
		return false
	})
	if len(names) == 0 {
		t.Fatalf("found no placementRules in %s", path)
	}
	return names
}

// exportedChecks are the exported constants named Check... in the non-test Go files of dir: the names of checks.
func exportedChecks(t *testing.T, dir string) []string {
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				for _, name := range spec.(*ast.ValueSpec).Names {
					if strings.HasPrefix(name.Name, "Check") && name.IsExported() {
						names = append(names, name.Name)
					}
				}
			}
		}
	}
	return names
}
