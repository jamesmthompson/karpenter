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

// Package properties_test checks that every property of the behavioral specification has a test. A spec names the
// properties it checks with Ginkgo labels, Label("P2.1"); a plain Go test or benchmark names them in a comment line
// "// Properties: P2.1 P2.2" right above its func.
package properties_test

import (
	"bufio"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

var (
	idPattern      = regexp.MustCompile(`\bP\d+\.\d+\b`)
	labelPattern   = regexp.MustCompile(`Label\(([^)]*)\)`)
	commentPattern = regexp.MustCompile(`^\s*// Properties:(.*)$`)
)

// TestEveryPropertyHasASpec fails on any property in testdata/properties.txt that no test under pkg/ or test/ names. Specs
// waiting to be ported live under testdata/pending (not compiled); a property named only there is reported, and
// counts as covered.
func TestEveryPropertyHasASpec(t *testing.T) {
	ids, exempt := readProperties(t, "testdata/properties.txt")
	root := filepath.Join("..", "..", "..")
	active := map[string][]string{}
	for _, dir := range []string{"pkg", "test"} {
		for id, files := range scan(t, filepath.Join(root, dir), func(path string) bool { return !strings.Contains(path, "testdata") }) {
			active[id] = append(active[id], files...)
		}
	}
	pending := scan(t, "testdata/pending", func(string) bool { return true })

	var missing, waiting []string
	for _, id := range ids {
		switch {
		case len(active[id]) > 0:
		case len(pending[id]) > 0:
			waiting = append(waiting, id)
		default:
			missing = append(missing, id)
		}
	}
	for id := range active {
		if !slices.Contains(ids, id) && !exempt[id] && !strings.HasPrefix(id, "P7.") {
			t.Errorf("%s is named by %v but is not in testdata/properties.txt", id, active[id])
		}
	}
	if len(waiting) > 0 {
		t.Logf("%d properties are named only by specs waiting to be ported: %s", len(waiting), strings.Join(waiting, " "))
	}
	if len(missing) > 0 {
		t.Errorf("%d properties have no spec: %s", len(missing), strings.Join(missing, " "))
	}
}

// readProperties reads one property ID per line; "P6.5 exempt: why" marks a property that states no behavior.
func readProperties(t *testing.T, path string) ([]string, map[string]bool) {
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var ids []string
	exempt := map[string]bool{}
	s := bufio.NewScanner(f)
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		id := strings.Fields(line)[0]
		if strings.Contains(line, "exempt:") {
			exempt[id] = true
			continue
		}
		ids = append(ids, id)
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return ids, exempt
}

// scan returns, for each property ID named in a test file under dir, the files that name it.
func scan(t *testing.T, dir string, keep func(string) bool) map[string][]string {
	out := map[string][]string{}
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return out
	}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, "_test.go") || !keep(path) {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var named []string
		for line := range strings.SplitSeq(string(data), "\n") {
			if m := commentPattern.FindStringSubmatch(line); m != nil {
				named = append(named, idPattern.FindAllString(m[1], -1)...)
			}
			for _, m := range labelPattern.FindAllStringSubmatch(line, -1) {
				named = append(named, idPattern.FindAllString(m[1], -1)...)
			}
		}
		for _, id := range named {
			if !slices.Contains(out[id], path) {
				out[id] = append(out[id], path)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for id := range out {
		sort.Strings(out[id])
	}
	return out
}
