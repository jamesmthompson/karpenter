# Planner

This package implements "Simple Abstractions for Provisioning and Consolidation" in Karpenter. It is the framework
the disruption methods are written against; nothing in it names a method. The methods live in
`pkg/controllers/disruption`, one file each.

## The model

- **Candidate** (`candidates.go`): a node a method may disrupt, with its NodePool, price, disruption cost, the pods that
  would move, and its class: graceful, eventual or repair.
- **Action** (`move.go`): add-node, close-node, unbind-pod, bind-pod, remove-node, reboot-node.
- **Move** (`move.go`): an ordered list of actions, with the facts of the method that made it (`Facts`, `method.go`).
  Its sources are the nodes it closes; its launches the NodeClaims it adds. Savings, footprint, checks and undo all
  come from its actions.
- **Check** (`checks.go`): a named condition evaluated again before the steps it lists. A move's checks are those of
  the rules its actions hold it to (`moveRules`) plus its method's own (`Facts.Checks`); a method never builds a check
  list.
- **Steps** (`steps.go`): step 1 closes the sources, creates the launches, marks the sources deleting and nominates
  destinations; step 2 waits for the launches and drains each source; step 3 removes each source once empty. A stop
  reopens every source not yet removed. `resume.go` picks up drains a restart interrupted. The checks before step 2
  stop a move whose pods have nowhere to go, with one exception, as mainline: if only pods that aren't the move's
  took room on the nodes its launches became, it drains, and provisioning launches for its pods left over
  (`launchesTaken`, `destinations.go`).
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
- **Executor** (`executor.go`, ranking in `order.go`): ranks moves (priority bits, then pending pods, savings, score, disruption
  cost, ID), runs moves together only if their footprints don't overlap, counts budgets rather than holding them, and
  defers a move that shares a node or pod with one that started earlier in the pass. Moves that evict pods under
  one PodDisruptionBudget drain at the same time only while the pods they still have to evict under it are no more than
  it allows; the rest wait before step 2 (`pdbDrains`, `blocked.go`), but never on a PDB that can't allow the eviction before the
  drain's deadline deletes the pod.
- **Provisioning as a move** (`provisioning.go`): each provisioner batch is a move of add-node and bind-pod actions
  with no sources, so no checks and nothing to undo; the executor starts it at once. Provisioning and disruption
  share one executor. Provisioning's simulation counts the pods of deleting nodes through the planner
  (`DeletingPods`): with the pods that can be evicted now, as upstream, the blocked pods a move in flight planned room
  for on its sources (`deletingPods`, `blocked.go`). So other pending pods aren't counted onto the room a move's
  launches hold for them.

## Writing a method

A method is a type in `pkg/controllers/disruption` with the three functions of `Method` (`method.go`). It decides
which nodes are its candidates and which moves to propose; the framework applies every rule that holds for all
moves. A method writes none of them: not budgets, PDBs, do-not-disrupt, NodePool limits, Balanced, the checks before
each step, ranking, running moves together, undo, resuming after a restart, events or metrics.

1. `Facts()` says what all its moves share:
   - `Reason`: the reason on its events, metrics and the NodeClaims' DisruptionReason condition. Any value will do; a
     new reason needs no change elsewhere.
   - `BudgetReason`: the NodePool budget its moves count against, if not `Reason` (a reason of its own budgeted as
     `Drifted`, say).
   - `Class`: how its candidates' pods may block it and how its drain is bounded. `Graceful`: no pod may block
     (do-not-disrupt, a PDB allowing 0), no drain deadline (emptiness, consolidation). `Eventual`: blocked pods are
     allowed if the NodeClaim has a terminationGracePeriod, which bounds the drain, and the simulation plans room for
     blocked pods a controller recreates (drift). `Repair`: every pod, with the repair policy's drain bound.
   - `Priority`: its bit in the ranking. Moves compare by their bits; a method that ranks between two existing ones
     needs a new bit in `order.go`'s list (a `1 << iota` list, least significant first; nothing stores the values).
   - `Checks`: its own rules, if any (a `Check`: `Run` returns nil, a `Fail(...)`, or an error reading the cluster).
     Each runs before the steps it lists (`Steps`; nil means before step 1), and one that runs before step 1 also runs
     when the plan judges a move (`Simulate` and `Allows` on deleting the sources, `Add` on the move).
   - `RecheckPrices`: judge each move's price rule (below) again before step 1 at the prices then, the sources' and
     the launches' offerings read afresh. The launches keep only what is still within the rule, and the move doesn't
     start if nothing is. Without it a cap is checked again on the launches as planned, and a cheaper launch isn't
     judged again.
   - `Delay`, `Search`, `Metric` are for emptiness and consolidation: a wait from generation to the first check, a
     search that shares the pass's time budget (below), and the `consolidation_type` metric label. Leave them unset
     otherwise.
2. `ShouldDisrupt(ctx, c)` says whether node `c` is its candidate, and if not, why (or "" to say nothing). Planning
   publishes the why; the sources check calls it again before the steps. It sees only nodes the framework already
   let through: not deleting, not do-not-disrupt, of a known NodePool, not taken by another move, and with no pod
   that blocks the method's class. `c.Labels()` are the node's labels (its NodeClaim's until it registers); `c.Price`
   is 0 when the price isn't known.
3. `Generate(ctx, p, candidates)` proposes moves for its candidates, in the order it chooses. Drift's loop, less its
   ordering and terminate-first option:

   ```go
   for _, c := range candidates {
       sim, err := p.Simulate(ctx, []*planner.Candidate{c}) // where c's pods go, and what must launch for them
       if err != nil {
           return err // ends the pass's round; p.Errored(ctx, err, msg) logs it and goes on instead
       }
       if !sim.AllPlaced() { // or the budget or a check refuses removing c; Simulate published why
           continue
       }
       if p.Add(ctx, sim.Move()) { // judges the move by every rule, and takes it if they all pass
           return nil // drift proposes one move a pass; a method may add as many as the budget allows
       }
   }
   return nil
   ```

   `Simulate` first asks `Allows` (the budget left covers the sources, and the method's checks and the Balanced
   bound pass on deleting them) and simulates nothing if not. When one source's pods can't all be placed it publishes
   why. `Add` is the call that matters for correctness: it charges the budget and runs the limits, Balanced and the
   method's checks, so a move it takes is one the framework may execute. Call `Allows` yourself only to skip other
   work for sources that can't go.

   A move comes from `sim.Move()`: remove the sources, launch what the simulation needs, move their pods. What its
   launches may cost against the nodes they replace is one price rule, given as an option (`launchprice.go`):
   - `CapLaunches(max)`: together they cost at most `max` per hour, at the most they can cost (`MaxLaunchPrice`: any
     launchable offering they allow, of any capacity type);
   - `CapLaunchesPercent(110)`: the same, with `max` 110% of what the sources cost (exactly 10% more is within it);
   - `LaunchCheaper()`: one launch that costs less than its sources, by consolidation's rules: spot to spot only with
     the SpotToSpotConsolidation gate and at least 15 cheaper types for one spot node (launching the 15 cheapest), a
     launch that may be spot or on-demand pinned to spot, never a source's own type for what that source costs.

   The framework narrows the launches to the instance types and capacity types the rule allows (a capped launch that
   allows spot and on-demand, where only spot fits, launches spot), and `Add` and the check before step 1 judge the
   same rule, so a move launches only what its rule was judged on. Prices are compared in whole millionths of a dollar
   (`Price`), never as floats, so a boundary is exact. Write no price check and pin nothing; if nothing fits, `Add`
   refuses the move and publishes why (`Move.PriceRefusal` says why before `Add`). With `Facts.RecheckPrices` the check
   before step 1 applies the same rule at the prices then. `RemoveFirst(reason)` removes the sources before
   provisioning replaces them (such a move can't be held to a price). `Delete(c...)` removes nodes whose pods have somewhere to go already, `Reboot(c)` reboots one,
   `ReplaceFromTemplate` replaces a node of a static NodePool. Set `Move.DrainWithin` to bound a drain.
   `TerminateFirstIf(gate)` lets `Simulate` plan a node that holds a full capacity reservation to go before its
   replacement.
4. Register the method in `disruption/methods.go` (`NewRounds`). The first round (repair, drift, emptiness) executes
   while the second (consolidation) generates against what the first leaves.

Three optional interfaces: `Finisher` (told what became of each move: drift's back-off), `Reporter` (told as each
source is disrupted: repair's per-condition metric), `Rebooter` (carries out its reboot moves).

**Search methods** (`Facts.Search`: emptiness and the consolidations) share a time budget per pass and resume where it
stopped them; the framework records the stop and keeps where to resume. A loop over a list uses
`Each(p, items)` (items with a `Key()`, such as candidates; optionally `AtMost(n)`), which stops at the time budget and
starts the next pass where it stopped. A search that isn't a loop keeps its progress in `planner.Resume(p, items,
start)` (the state the last pass stopped at, if it searched the same items, or start) and returns when
`p.OutOfTime()` reports true; the state it holds then is where the next pass resumes. `Covered` returns the candidates the budget covers together, and `Takes` asks whether
`Add` would take a move without adding it (multi-node consolidation compares moves before it adds one);
`PublishRejected` publishes the Balanced scores of the last move `Takes` rejected, for a search that chose none. A Search
method that searched every candidate, wasn't stopped, was never refused for budget and added nothing skips
generating until the cluster changes.

Everything else the package exports is for the disruption controller and provisioning (`Executor`, `Steps`, `Pass`,
`Memory`, `Rounds`, `Options`, `Clients`, `Install`) or for tests that inspect moves and steps.

## Adding a rule for every move

A rule that holds for every move goes in the framework, never in a method. There are three kinds:

- **Where a pod may go** (taints, requirements, a pod that needs a node with some label): a placement rule, one
  entry in `placementRules` (`provisioning/scheduling/placement.go`) with its check on an existing node and on a
  planned NodeClaim. Provisioning, every planning simulation, the destinations check before each step and its replay
  all place pods through those rules, so nothing in this package or in a method changes. `placement.go` says how a
  check narrows a NodeClaim (and why not a static one); `TestPlacementSteps` lists the rules' names, and wants a case
  in the randomized replay spec (`disruption/replay_test.go`) that changes what the rule reads.
- **How many of something the moves in flight take together**: a counted rule (below).
- **Anything else about a move** (NodePool limits, Balanced, a price rule on what a move launches): a move rule (below).

Every rule a move is held to is a `moveRule` in a file of its own, listed in `moveRules` (`checks.go`), and the
framework calls it through the same hooks, leaving out those a rule doesn't set:

- `applies(m)`: whether a move is held to it, from its actions and facts;
- `check` and `steps`: its check before each step listed (nil: step 1); `late` runs it after the method's own checks,
  for a check that costs a simulation or a read of every node;
- at planning: `read` (once in the pass for each budget reason, before the first round executes), `start` (as a plan
  starts, against the moves before it; false keeps the method from generating), `allows` (on deleting sources, in
  `Plan.Allows`), `judge` (on a move, in `Plan.Add` and `Takes`) and `took` (on a move `Add` took).

A rule that moves executing together could break also keeps a state in the executor: a constructor listed in
`ruleStates` (`executor.go`). The state may admit a move to a step (`admit`, which reads outside the executor's lock and
returns the decision it makes under the lock), be told when a move is done with a step (`ended`), and be told the
NodeClaims a move created (`created`). The counted rules' admission to step 1 (`counts.go`), the NodeClaims moves
launched (`limits.go`), the destinations checks' claims (`destinations.go`) and the PDB drains before step 2
(`blocked.go`) are such states. Each rule's file says what it keeps and why; `limits.go`, `balanced.go`,
`launchprice.go`, `destinations.go` and `blocked.go` are examples.

A rule that caps how many of something the
moves in flight take together (the disruption budget; a limit per zone, say) is a counted rule (`counts.go`): write a
`countedRule` in a file of its own and list it in `countedRules`. It has four parts:

- `name`: its check's name;
- `need(f, sources)`: what a move removing sources takes from each key (a NodePool, a zone);
- `read(ctx, r, f)`: what each key has left now, as a `tally` (left by key, and `rest` for a key not listed). It
  returns a function: what may call the API server is done before it, and the function, which only counts, runs
  under the executor's lock, where the executing moves are counted;
- `refusal`: why a key can't take a need, in words.

A rule configured by an operator option reads it in `read` (`options.FromContext(ctx)`); a disabled rule returns a
tally with `rest: math.MaxInt`. `read`'s counting function runs under the executor's lock at every admission, so a
rule that would count every node there keeps its counts in cluster state, as the budget does (`state/budgets.go`).
A node counts in cluster state from step 1, which marks a move's sources before the executor releases the move.

The framework makes each counted rule a move rule (`countedMoveRule`) and applies it the same way everywhere: at
planning (`Plan.Allows`, `Covered`, `Takes`, `Add`, and `Simulate` through `Allows`) against counts read once per pass
and budget reason before the first round executes and charged with each move planned; in its own check before step 1,
reading afresh; and at the executor's admission (`countedAdmission`), which charges what the executing moves and
those ranked ahead need. `budgetRule` (`budgets.go`) is the example.

## One function per rule

A rule that planning applies early, to save a simulation or a doomed move, and that a check applies again before a
step, is one function that both call. Planning may read its inputs once per plan for speed (the budgets once per
pass and reason, the Balanced totals once per plan); the per-step check reads them afresh. There is never a second
formula.

| Rule | The one function | Called by |
|---|---|---|
| Budgets, and every counted rule | `budgetRule` (`budgets.go`), applied by `countedMoveRule` / `tally.covers` (`counts.go`) | `Plan.Allows`, `Plan.Covered`, `Plan.Add`, the rule's check, the executor's admission (`countedAdmission`) |
| Balanced | `balancedVerdict` (`balanced.go`) | `balancedRule`: `Plan.Allows` (the delete bound), `Plan.Add` (the score), the balanced check (through `balancedNow`) |
| NodePool limits | `launchesWithinLimits` (`limits.go`), on `provisioning.LimitsAllow` | `limitsRule`: `Plan.Add`, the limits check; provisioning's `Create` calls `LimitsAllow` |
| Drains under a PodDisruptionBudget up to what it allows | `pdbDrains.admit` (`blocked.go`) | step 2 (`drainAndRemove`, through `Executor.admitted`), before its checks |
| What a pod that blocks eviction (do-not-disrupt, a PDB allowing none) does to each class | `nodeBlocks`, `podsOf`, `blockedRoom` (`blocked.go`) | candidacy, every simulation, the empty check (`evictable`) and the drain (`neverEmpties`) |
| Which pods of deleting nodes a simulation finds room for | `deletingPods` (`blocked.go`), with the rooms of the moves in flight (`roomsInFlight`) | every planner simulation (`Reader.simulate`) and provisioning's (`Provisioner.Simulate`, through `DeletingPods`) |
| A method's own rule | its `Check.Run` | `Plan.Allows` and `Plan.Add` at planning, and before the steps the check lists |
| consolidateAfter, the consolidation candidate rule | `underutilized` (`disruption/consolidation.go`) | `ShouldDisrupt` of single-node, multi-node and pair consolidation, so the sources check too |
| What a move's launches may cost: a cap, cheaper than the sources, the spot rules (spot to spot, pinning to spot) | `priceRule.narrow` (`capLaunches`, `cheaperLaunch`) and `typeFits`, in `Price`s (`launchprice.go`) | `Simulation.Move` narrows; `Plan.Add` and the launch-price check before step 1 judge (with `RecheckPrices`, `launchesWithinNow` narrows again at the prices then); pair consolidation's estimate (`CheaperOptions`, `CheaperPrice`, `CheaperBound`) |
| Drift back-off | `DriftBackoff.Check` and `Record` (`disruption/backoff.go`) | drift and static drift, at planning and before step 1; their `Finished` |
| Static replacement rule | `staticPool.decide` and `staticCheck` (`disruption/static.go`) | static drift and repair |
| Unhealthy cutoff | `breakerCheck` / `unhealthyPools` (`disruption/repair.go`) | repair and legacy repair, at planning and before step 1 |
| Budget left for pod deletion cost | `BudgetsLeft` / `poolBudget` (`budgets.go`) | the planner's budget reads, and `pod/deletioncost` |

## Stored values

A stored value may only save work, never change an answer: the placement record (replayed by the destinations
check; a simulation runs if the replay doesn't hold), the budget counts in cluster state (shadow mode recounts
them), the generation-time score (it only breaks ranking ties), and each method's resume point and "found nothing"
state (they only skip generation).

## What the framework promises

`PROMISES.md` lists what the framework guarantees for every move, one sentence each, with the rule that keeps it, the
upstream property it corresponds to, and the property test that tries to break it (`promises_test.go`, random worlds
in `promises_world_test.go`). `TestEveryRuleHasAPromise` fails if a rule list entry or an exported check is named by
no promise: a new rule comes with a line there.
