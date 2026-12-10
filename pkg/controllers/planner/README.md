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
  rounds (`Rounds`); the first round's moves start executing at once, the second generates against what the first
  leaves. Search methods share the pass's time budget, resume where they stopped and skip while nothing changed.
- **Executor** (`executor.go`, `order.go`): ranks moves (priority bits, then pending pods, savings, score, disruption
  cost, ID), runs moves together only if their footprints don't overlap, counts budgets rather than holding them, and
  defers a move that shares a node or pod with one that started earlier in the pass.
- **Provisioning as a move** (`provisioning.go`): each provisioner batch is a move of add-node and bind-pod actions
  with no sources, so no checks and nothing to undo; the executor starts it at once. Provisioning and disruption
  share one executor.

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
| A method's own rule | its `Check.Run` | `Plan.Allows` and `Plan.Add` at planning, and before the steps the check lists |

## Stored values

A stored value may only save work, never change an answer: the placement record (replayed by the destinations
check; a simulation runs if the replay doesn't hold), the budget counts in cluster state (shadow mode recounts
them), the generation-time score (it only breaks ranking ties), and each method's resume point and "found nothing"
state (they only skip generation).
