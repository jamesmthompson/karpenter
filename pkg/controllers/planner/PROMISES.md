# What the planner framework promises

These are the guarantees the framework in this package makes for every move, whichever method made it. Each is one
sentence a reader can check against the code, with:

- Rules: the entries of the framework's rule lists, and the exported checks, that keep the promise. The lists are
  `moveRules` (`checks.go`), `countedRules` (`counts.go`), `ruleStates` (`executor.go`) and `placementRules`
  (`provisioning/scheduling/placement.go`); the checks are the `Check...` names in this package and in
  `pkg/controllers/disruption`. `TestEveryRuleHasAPromise` (`promises_internal_test.go`) fails if an entry of a list,
  or an exported check, is named by no promise, so a new rule comes with what it promises.
- Code: where the rule is written.
- Test: the property test that tries to break it (`promises_test.go`), and how.
- Kind: guarantee (the code always enforces it) or best-effort, as in the behavioral specification.
- Upstream: the property of `~/sim/planner-analysis/behavior_spec_upstream.md` (upstream at c0f4cd0b) it corresponds
  to, where there is one, so the two can be compared item by item.

The property tests share one set of random worlds (`promises_world_test.go`): envtest with the real disruption
controller and its methods, the planner's executor and steps, and the provisioner, while the test plays
kube-scheduler (now and then binding a pod to a node a move just closed, before it would see the taint), kubelet, the
ReplicaSet and PDB controllers, the cloud provider's launches (one in ten fails), evictions (about half wait for a
later step) and the termination controller. Each world has one or two NodePools (one may be Balanced), with budgets and cpu limits, a few
nodes of four sizes in two zones, and apps with PDBs, do-not-disrupt pods and zone selectors. Every step makes one or
two random changes (pods added or removed, PDB, budget and price changes, nodes drifting or becoming unhealthy,
do-not-disrupt on a node, a controller restart), then runs a disruption pass, provisioning, the launches, the steps of
every move in flight, the evictions and the scheduler. Each promise's check runs at every point of every step. Every
method also carries two checks of its own that fail one time in ten (promise F18). The worlds are seeded:
`PROMISE_SEED` (default 1) is the first seed, `PROMISE_CASES` the number of worlds (default 5), `PROMISE_STEPS` the
steps in each (default 14); the default run takes about 40 seconds. A failure prints the world's seed and what
happened in it. A promise no world exercised is reported as skipped, with how many worlds ran. A seed makes the same cluster and the same changes, but
Karpenter's own random choices (drift back-off windows, move IDs, methods generating at once) can shift when a move
starts by a step, so a rerun may drift from the printed trace after a while.

```
go test ./pkg/controllers/planner/ -run TestPlanner -args -ginkgo.label-filter=F3      # one promise
PROMISE_CASES=200 go test ./pkg/controllers/planner/ -run TestPlanner -args -ginkgo.focus='F[0-9]+:'
```

## Removing nodes

**F1** A move deletes a source's NodeClaim only when nothing the drain waits for is left on the node (DaemonSet pods,
terminal pods and pods already leaving aside), or when the node is not Ready and its instance is gone.
- Rules: `empty` (`CheckEmpty`)
- Code: `checks.go` `emptyRule`, `emptyCheck`; `steps.go` `drainSource`, `removeSource`
- Test: F1. Each NodeClaim the steps delete is looked at the moment the steps return: no other pod may be on its node.
- Kind: guarantee
- Upstream: none. Upstream deletes the NodeClaim first and the termination controller drains it afterwards (P5.5,
  P3.20).

**F2** A move that launches evicts no pod and deletes no source before every NodeClaim it launched is initialized.
- Rules: none of the lists; it is the order of the steps
- Code: `steps.go` `waitOrDrain`
- Test: F2. Every move that evicted, started draining or deleted a source in a step has each launch initialized.
- Kind: guarantee
- Upstream: P3.11

**F20** A move that drains a source labels its node `node.kubernetes.io/exclude-from-external-load-balancers` when
the drain starts, before it evicts any pod from it.
- Rules: none of the lists; it is the order of the steps
- Code: `steps.go` `startDrain`, `excludeFromLoadBalancers`
- Test: F20. Every pod a move removed from a node, looked at after the steps and after the evictions: the node has
  the label.
- Kind: guarantee
- Upstream: P0.6 (the termination controller adds it when it taints a deleted node, before any eviction)

## Budgets and limits

**F3** When a move starts, the nodes of its NodePool being disrupted, its own initialized sources included, are no
more than the NodePool's budget for the move's budget reason allows, counting moves that execute together and moves
ranked ahead of it.
- Rules: `budget` (`CheckBudget`), the counted rule `budget`, `newCountedAdmission`
- Code: `budgets.go` `budgetRule`, `PoolBudgets`; `counts.go` `countedMoveRule`, `countedAdmission`
- Test: F3. After each pass, for each NodePool and budget reason of the moves that started, the nodes disrupting
  before the pass that still are (marked, deleting or not Ready, not Ready left out for Unhealthy) plus the moves'
  initialized sources are within the budget.
- Kind: guarantee
- Upstream: P3.1, P3.2, P3.5

**F4** Karpenter does not create a NodeClaim, for provisioning or for a move, in a NodePool whose usage already
exceeds its limits. Every NodeClaim is refused when it is created if the usage cluster state counts, where a node counts
until it is deleted, is over a limit. A move that launches as it removes sources is also refused, at planning and
before step 1, if that usage plus the NodeClaims that moves executing and provisioning created and that haven't launched
is over a limit. Two such moves in one NodePool run step 1 one at a time. Nothing bounds how far the new NodeClaims can
take a NodePool over its limits.
- Rules: `limits` (`CheckLimits`), `newLaunchedClaims`
- Code: `limits.go` `limitsRule`, `launchesWithinLimits`, `launchedClaims`, `Executor.Usage`, `limitsHeld`;
  `provisioning/limits.go` `LimitsAllow`; `provisioning/provisioner.go` `Create`
- Not promised: that a NodePool stays within its limits. The checks ask only whether the usage is already over a limit,
  not whether the new NodeClaims fit as well, and a move's planning leaves its sources out of their NodePool's usage
  while they still count. So a move with two or more launches in a NodePool near its limit creates all of them, and
  can take the NodePool over its limit by more than its largest new NodeClaim. The check when a NodeClaim is created
  reads cluster state only, so provisioning doesn't count a move's NodeClaims that haven't launched, and can launch
  over the limit beside them. The overshoot is the same as upstream's.
- Test: F4. After each round of launches, every NodePool's NodeClaims except the largest new one fit in its cpu limit,
  whatever order the new ones were created in. That is more than F4 promises: the code doesn't enforce it (see "Not
  promised"); the worlds haven't broken it so far, and switching off one of the places the limits are applied doesn't
  make it fail.
- Kind: guarantee for the refusal of a NodePool already over its limits; best-effort for the limits themselves, as
  upstream
- Upstream: P3.7, P1.12, G8. Upstream is best-effort for dynamic NodePools in more ways: a source stops counting once it
  is marked, and moves launching at once don't count each other (divergences T11, F4, F7).

## Pods that must not be disrupted

**F5** A move whose drain has no deadline removes pods only by eviction, so it never takes a PodDisruptionBudget past
what it allows, and moves under one PDB drain together only as far as it allows.
- Rules: `newPDBDrains`
- Code: `steps.go` `unbind` (the terminator's drain, through the eviction API); `blocked.go` `pdbDrains`, `evictable`
- Test: F5. The test keeps every PDB's status as the PDB controller does. After the evictions of a step, an app whose
  pods only moves without a deadline removed has no more pods unavailable than its PDB allows, or than it had before.
- Kind: guarantee
- Upstream: P3.8

**F6** A graceful move never starts on a node with do-not-disrupt on it or on one of its pods, and never evicts such a
pod; an eventual move does so only when its drain has a deadline, and only repair ignores do-not-disrupt on the node.
- Rules: none of the lists; candidacy and the drain
- Code: `blocked.go` `nodeBlocks`, `podsOf`, `neverEmpties`, `evictable`; `candidates.go` `candidate`
- Test: F6. At each move's start its sources are looked at, and each pod a move removes, with the move's drain bound.
- Kind: guarantee
- Upstream: P2.1, P2.2, P3.19

## Stopping, restarting

**F7** A move that stops or fails before removing a source leaves it as it found it: no disrupted taint, no
load-balancer exclusion label unless the node had it before the move, no DisruptionReason, no drain record (the Drained condition and the termination-timestamp annotation), no deletion mark
and no queued eviction, unless another controller is deleting its NodeClaim; its launches and the pods it evicted stay.
- Rules: none of the lists; the steps' undo
- Code: `steps.go` `reopen`, `unclose`, `finishStop`, `complete`, `clearDrain`, `includeInLoadBalancers`
- Test: F7. Each move that ends in a step has its sources looked at.
- Kind: guarantee
- Upstream: P3.11, P5.4 (upstream leaves the taint until the next pass)

**F8** Except between a restart and the next pass, a node has the disrupted taint, a DisruptionReason, a deletion
mark or the load-balancer exclusion label a move added only while a move in flight has it as a source, or while its NodeClaim is being deleted.
- Rules: none of the lists; step 1 and the pass's cleanup
- Code: `steps.go` `Start`, `close`; `executor.go` `result` (a move a check stopped wrote nothing);
  `disruption/controller.go` `Reconcile` with `Steps.StartPass` and `Steps.IncludeInLoadBalancers` (`resume.go`)
- Test: F8. Every node is looked at after each pass, after the moves' steps, after the evictions and at the end of
  each step.
- Kind: guarantee
- Upstream: P3.22, P6.7

**F9** After a restart, the first pass resumes, as a move of its own, each drain whose node is still closed, and gives
back (as in F7) every other node a lost move had.
- Rules: none of the lists
- Code: `resume.go` `draining`, `resume`, `resumedFacts`, `ClearDrainRecords`; `steps.go` `StartPass`
- Test: F9. After the pass that follows a restart, each node a lost move had is a source of a move in flight, being
  deleted, or given back.
- Kind: guarantee
- Upstream: P5.8. Upstream gives every node back and resumes nothing. A resumed drain has its method's reason, class
  and budget reason but not the method's own checks, so a check of a method's that runs before step 2 doesn't run
  for it; no method has one today.

**F21** A graceful move that evicts starts its drain within the wait for its launches (10 minutes to an hour from its
creation, growing with the moves in flight), or it stops and gives its sources back (F7); the wait for admission to
step 2 counts. An eventual or repair move waits for admission for as long as the drains it waits on.
- Rules: `CheckAdmission` (the name its stop is reported under)
- Code: `steps.go` `waitOrDrain`, `admissionTimedOut`; `blocked.go` `pdbDrains`
- Test: F21. After the moves' steps, no graceful move that evicts and hasn't started its drain is older than the wait
  for its launches. The worlds' steps add up to less than 10 minutes, so the bound itself is tried by the spec in
  `disruption/pdbdrain_test.go` ("stops a graceful move that waits ...").
- Kind: guarantee
- Upstream: P5.3 (a command that hasn't deleted its candidates by the retry duration fails and is rolled back);
  upstream has no wait for admission (U-G11).

## Moves together

**F10** A node is the source of at most one move in flight, and while it is, no method sees it as a candidate.
- Rules: none of the lists; the steps' record of moves in flight, and the executor's footprints
- Code: `steps.go` `byKey`, `HasAny`; `candidates.go` `Busy`; `executor.go` `overlapsInflight`; `move.go` `Footprint`
- Test: F10. After each pass and after the moves' steps, the sources of the moves in flight are disjoint, and no
  class's candidate listing has one of them.
- Kind: guarantee
- Upstream: P4.2 ("nodes already in a command are not candidates again")

**F11** A move a plan takes passes its checks before step 1 if nothing changed in between, because planning and the
checks call the same function for each rule.
- Rules: every entry of `moveRules`; each is named by its own promise
- Code: `checks.go` `moveRules`, `Move.Checks`, `RunChecks`; `plan.go` `Allows`, `Add`; the README's "One function per
  rule" table
- Test: F11. At the end of each step every method generates on its own, and each move it plans runs its checks
  before step 1 at once.
- Kind: guarantee
- Upstream: none. Upstream's validation simulates again with other code (P5.1).

**F12** Ranking is a total order on moves: the same moves are ranked the same way whatever order they come in.
- Rules: none of the lists
- Code: `order.go` `Rank`
- Test: F12. The moves every method plans at the end of a step are ranked, then ranked again shuffled three times.
- Kind: guarantee
- Upstream: none; divergence H2 (ties break by score, disruption cost, then ID)

## What a move launches, and where pods go

**F13** A consolidation move launches only what, at the most it could cost, costs less than its sources at the prices
it was planned at (with `Facts.RecheckPrices`, also at the prices before step 1).
- Rules: `launch-price` (`CheckLaunchPrice`)
- Code: `launchprice.go` `priceRule.narrow`, `cheaperLaunch`, `launchPriceRule`, `launchesWithinNow`
- Test: F13. Prices change often in these worlds. At each consolidation move's start, the dearest offering its
  launches' requirements allow is compared with its sources' offerings, at the prices then. The worlds have on-demand
  offerings only, so the spot rules are not tried here (`pricerules_test.go` has them).
- Kind: guarantee
- Upstream: P4.4, P4.5

**F14** A move that unbinds pods under the Underutilized budget starts in a Balanced NodePool only if its share of the
NodePool's cost saved, over its share of the NodePool's disruption cost, is at least 1/k.
- Rules: `balanced` (`CheckBalanced`)
- Code: `balanced.go` `balancedVerdict`, `poolTotals`, `balancedRule`
- Test: F14. For each such move in one Balanced NodePool, the score is computed from the NodePool's cost and its
  nodes' disruption costs read before the pass.
- Kind: guarantee
- Upstream: P4.6

**F15** A graceful move's drain has no deadline (it gives up after `--disruption-drain-timeout` instead), and an
eventual move's drain is bounded by its source's terminationGracePeriod, stamped when the drain starts and no later.
Only a graceful move gives up its drain: an eventual or repair drain without a bound waits as long as it takes.
- Rules: none of the lists
- Code: `move.go` `DrainBound`; `steps.go` `stampDeadlines`, `drainAndRemove`
- Test: F15. When a move's drain starts, its sources' termination-timestamp annotations are compared with the move's
  class and the NodeClaims' terminationGracePeriod. The worlds' drains don't last 15 minutes, so who gives up is tried
  by specs in `disruption/drainfirst_test.go`, `repair_test.go` and `comparison_test.go` instead.
- Kind: guarantee
- Upstream: P3.18, P3.19. Upstream bounds every deletion by deletion plus the terminationGracePeriod (divergence T12),
  and never gives up a drain.

**F16** A move starts draining only when its sources' pods fit on initialized nodes or on its launches, or, as
mainline, when they would but for pods that aren't the move's taking room on the nodes its launches became, and then
provisioning launches for its pods left over.
- Rules: `destinations` (`CheckDestinations`)
- Code: `destinations.go` `destinationsRule`, `destinationsCheck`, `launchesTaken`; `steps.go` `drainAndRemove` (the
  checks before step 2)
- Test: F16. When a move's drain starts and no other pod is on its launches' nodes, it checks what must hold if the
  pods fit: each pod fits on some schedulable node no move has as a source, and so do their total cpu and the cpu of
  those that select a zone, in that zone. The exception is not checked further.
- Kind: guarantee, with the exception
- Upstream: P3.10 (upstream decides at planning only; best-effort afterwards)

**F17** Every existing node a move plans a pod onto is open, not being deleted, matches the pod's requirements and has
room for it alongside what other moves starting with it plan there, and every launch it plans a pod onto can be in
the pod's zone.
- Rules: the placement rules `consolidate-after`, `taints`, `volume-limits`, `host-ports`, `resources`,
  `requirements`, `volume-topology-and-topology`, `volume-topology-topology-and-instance-types`, and
  `newDestinationClaims`
- Code: `provisioning/scheduling/placement.go` `placementRules`; `destinations.go` `destinationClaims`
- Test: F17. At the end of each pass, every bind-pod action of the moves that started is compared with its
  destination, and the cpu planned onto each node with its free cpu. The worlds exercise taints, resources and zone
  requirements; the other placement rules are tried by `TestPlacementSteps` and the randomized replay spec
  (`disruption/replay_test.go`).
- Kind: guarantee
- Upstream: P1.7, P1.11, P4.9

## Methods

**F18** A method's own checks run at planning and before the steps they list, and a move whose check fails doesn't
take that step.
- Rules: `CheckBackoff`, `CheckBreaker`, `CheckRebootable`, `CheckStatic` (the methods' own checks in
  `pkg/controllers/disruption`)
- Code: `checks.go` `Move.Checks`, `RunChecks`, `ownChecksPass`; `plan.go` `Allows`, `Add`
- Test: F18. Every method carries a check before step 1 and one before step 2 that fail one time in ten; no move
  starts, or starts draining, unless the last run of the check before that step passed. A drain resumed after a
  restart is left out (F9).
- Kind: guarantee
- Upstream: none in general; drift back-off is P5.6

**F19** A move starts only on nodes that are still candidates of its class and that its method still accepts, judged
when it starts.
- Rules: `sources` (`CheckSources`)
- Code: `checks.go` `sourcesRule`; `candidates.go` `candidate`; each method's `ShouldDisrupt`
- Test: F19. At each move's start, by its reason: an emptiness source has no pod, a consolidation source is
  Consolidatable, a drift source Drifted, a repair source unhealthy; and a source is initialized unless the move is
  repair.
- Kind: guarantee
- Upstream: P2.1, P2.4, P2.5, P2.7, P5.1 (upstream checks again only for emptiness and consolidation; divergence B4)
