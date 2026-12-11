# Planner

This package implements "Simple Abstractions for Provisioning and Consolidation" in Karpenter. It is the framework
the disruption methods are written against; nothing in it names a method. The methods live in
`pkg/controllers/disruption`, one file each.

## The model

- **Candidate** (`reader.go`): a node a method may disrupt, with its NodePool, price, disruption cost, the pods that
  would move, and its class: graceful, eventual or repair.
- **Action** (`move.go`): add-node, close-node, unbind-pod, bind-pod, remove-node, reboot-node.
- **Move** (`move.go`): an ordered list of actions, with the facts of the method that made it (`Facts`, `method.go`).
  Its sources are the nodes it closes; its launches the NodeClaims it adds. Savings, footprint, checks and undo all
  come from its actions.
- **Check** (`checks.go`): a named condition evaluated again before the steps it lists. A move's checks are the ones
  its actions require (`requiredChecks`) plus its method's own (`Facts.Checks`); a method never builds a check list.
- **Steps** (`steps.go`): step 1 closes the sources, creates the launches, marks the sources deleting and nominates
  destinations; step 2 waits for the launches and drains each source; step 3 removes each source once empty. A stop
  reopens every source not yet removed. `resume.go` picks up drains a restart interrupted.
- **Plan and pass** (`plan.go`, `pass.go`): a pass is one run of the disruption controller. Methods generate in two
  rounds (`Rounds`, listed in `disruption/methods.go`). In the first round (repair or legacy repair, static drift,
  drift, emptiness) the methods that aren't Search methods generate each on its own, so where two of their moves
  share a node ranking decides, not the order they generate in; the Search methods (emptiness) generate after them,
  against the budget and nodes their moves take. The first round's moves start executing at once; the second round
  (multi-node, single-node and pair consolidation) generates meanwhile, against what the first leaves. Its methods
  plan independently, so two can make the identical move (`Move.SameAs`); the pass keeps it once, from the method
  listed first, and only then publishes and counts what planning found (events, Balanced scores). Search methods
  share the pass's time budget, resume where they stopped, skip while nothing changed since they found nothing, and
  don't generate when no NodePool has budget left for them.
- **Executor** (`executor.go`, `order.go`): ranks moves (priority bits, then pending pods, savings, score, disruption
  cost, ID), runs moves together only if their footprints don't overlap, counts budgets rather than holding them, and
  defers a move that shares a node or pod with one that started earlier in the pass. Moves that evict pods under
  one PodDisruptionBudget drain at the same time only while their pods under it are no more than it allows; the rest
  wait before step 2 (`admitDrain`).
- **Provisioning as a move** (`provisioning.go`): each provisioner batch is a move of add-node and bind-pod actions
  with no sources, so no checks and nothing to undo; the executor starts it at once. Provisioning and disruption
  share one executor.

## Writing a method

A method implements `Method` (`method.go`): `Facts` (its reason, budget reason, class, priority bits, delay, whether it
is a Search method, its metric label and its own checks), `ShouldDisrupt` (whether a node is its candidate, and if not
why; planning publishes why, the sources check calls it again and publishes nothing) and `Generate`, which adds moves
to the plan. In `Generate` it calls only the plan: `Allows` (the budget left covers the sources and the checks that
read only sources pass on deleting them), `Covered`, `Simulate`, `Add` (which runs the budget, limits, Balanced and the
method's checks, publishes the planning events and charges the budget), `Blocked`, `Each`/`AtMost` for a search over
a list, and `Resume`/`StopAt` for one that isn't. It builds moves with `Simulation.Move`, `Delete`, `Reboot` or
`ReplaceFromTemplate`. A method that records outcomes (drift's back-off) implements `Finisher`; one that reports more
as a source is disrupted (repair's per-condition metric) implements `Reporter`; one whose moves reboot implements
`Rebooter`. `disruption/drift.go` is the shortest complete example.

## One function per rule

A rule that planning applies early, to save a simulation or a doomed move, and that a check applies again before a
step, is one function that both call. Planning may read its inputs once per plan for speed (the budgets once per
pass and reason, the Balanced totals once per plan); the per-step check reads them afresh. There is never a second
formula.

| Rule | The one function | Called by |
|---|---|---|
| Budgets | `Budgets.covers` / `coversIn` (`budgets.go`) | `Plan.Allows`, `Plan.Covered`, `Plan.Add`, the budget check, the executor's admission |
| Balanced | `balancedVerdict` (`balanced.go`) | `Plan.Allows` (the delete bound), `Plan.Add` (the score), the balanced check (through `balancedNow`) |
| NodePool limits | `launchesWithinLimits` (`checks.go`), on `provisioning.LimitsAllow` | `Plan.Add`, the limits check; provisioning's `Create` calls `LimitsAllow` |
| Drains under a PodDisruptionBudget up to what it allows | `Executor.admitDrain` (`executor.go`) | step 2 (`drainAndRemove`), before its checks |
| A method's own rule | its `Check.Run` | `Plan.Allows` and `Plan.Add` at planning, and before the steps the check lists |
| consolidateAfter, the consolidation candidate rule | `underutilized` (`disruption/consolidation.go`) | `ShouldDisrupt` of single-node, multi-node and pair consolidation, so the sources check too |
| Cheaper replacement, spot-to-spot, pinning to spot | `consolidate` / `cheaperReplacement` (`disruption/consolidation.go`), `CapLaunchPrice` | the three consolidation methods |
| Drift back-off | `DriftBackoff.Check` and `Record` (`disruption/backoff.go`) | drift and static drift, at planning and before step 1; their `Finished` |
| Static replacement rule | `staticPool.decide` and `staticCheck` (`disruption/static.go`) | static drift and repair |
| Unhealthy cutoff | `breakerCheck` / `unhealthyPools` (`disruption/repair.go`) | repair and legacy repair, at planning and before step 1 |
| Budget left for pod deletion cost | `BudgetsLeft` / `poolBudget` (`budgets.go`) | the planner's budget reads, and `pod/deletioncost` |

## Stored values

A stored value may only save work, never change an answer: the placement record (replayed by the destinations
check; a simulation runs if the replay doesn't hold), the budget counts in cluster state (shadow mode recounts
them), the generation-time score (it only breaks ranking ties), and each method's resume point and "found nothing"
state (they only skip generation).
