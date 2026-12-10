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

package state_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// A node's record (StateNode) shares its Node and NodeClaim objects with every reader and with the informer cache they
// came from, so nothing may write into them. Disruption candidates' pods, and the pods the moves' checks read, are the
// informer cache's too (StateNode.SharedPods), and they reach the scheduler. Ways of writing into an object that this
// test catches:
//   - StatusConditions() without WithObservedOnly() sets every missing root and dependent condition to Unknown;
//   - a client Create, Update or Patch writes the server's answer into the object it is given (a Node, a NodeClaim or
//     a pod);
//   - an assignment to a pod's Spec, Status or metadata.
//
// TestSharedObjectsReadOnly fails on any of these in the code that reads records or shared pods: cluster state,
// disruption, provisioning (with the scheduler), the planner, the deletion-cost ranking, and the disruption, node and
// pod helpers. A write into an object the code owns (one it just read from the API server, built or copied) may say so
// with a "// owned" comment on its line.
func TestSharedObjectsReadOnly(t *testing.T) {
	writes := []*regexp.Regexp{
		regexp.MustCompile(`StatusConditions\(\)`),
		regexp.MustCompile(`\.(Create|Update|Patch)\(ctx, [^,)]*\.(Node|NodeClaim)[,)]`),
		regexp.MustCompile(`[cC]lient(\(\))?\.(Status\(\)\.)?(Create|Update|Patch)\(ctx, (p|po|pod)[,)]`),
		regexp.MustCompile(`\b(p|po|pod)\.(Spec|Status|ObjectMeta|Labels|Annotations)[][A-Za-z0-9_."]*\s*(=|\+=)[^=]`),
	}
	// Upstream's disruption path reads copies (DeepCopyNodes) and isn't checked; disruption and the planner join the
	// list as the rewrite brings them in.
	for _, dir := range []string{".", "../provisioning", "../pod/deletioncost", "../../utils/disruption",
		"../../utils/node", "../../utils/pod"} {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for i, line := range strings.Split(string(src), "\n") {
				if strings.Contains(line, "// owned") || strings.HasPrefix(strings.TrimSpace(line), "//") {
					continue
				}
				for _, w := range writes {
					if w.MatchString(line) {
						t.Errorf("%s:%d may write into a shared object (%s): %s", path, i+1, w, strings.TrimSpace(line))
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}
