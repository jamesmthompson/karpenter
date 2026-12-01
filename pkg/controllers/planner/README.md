# Single-actor planner

This package implements "Simple Abstractions for Provisioning and Consolidation" in Karpenter. It is the only path:
the provisioner acts on its simulations through the planner, and the disruption controller runs every method's moves
through it. "Today" below means upstream Karpenter, which this replaces.

This is a teaching implementation. Where clarity and the eventual goal (parallel planners, correct moves, never worse
than today) conflicted with performance, it chose clarity and correctness. Every method reads one snapshot of the
cluster, taken as the pass starts. A predicate's checks read a shared view of the cluster whose values are recomputed only when
what they read changed, and a check's pass is reused at a later step while what it read is unchanged ("Scoped
invalidation").

## From the paper to the code

| Paper | Code |
|---|---|
| action: add-node, remove-node, bind-pod, unbind-pod | `disruption.Action`, `disruption.ActionKind`, plus `RebootNode`, which repair uses to reboot a node in place |
| move: an ordered list of actions, with its expected change in cost and disruption | `disruption.Move` (move.go), built with `NewMove(generator, checks, ...)`. The move keeps a reference to its `Generator` and asks it for its reason, class, labels, priority and delay. Its savings come from its actions (`Savings()`, sources' price minus new nodes' price, computed once). `Kind()` is derived from its actions and its priority's cost bit. The queue executes it from its actions alone (`Move.Results` turns the add-node and bind-pod actions into what the provisioner records) |
| moves sharing "no node, pod or budget" | `disruption.Footprint` (`Sources`, `Destinations`, `Pods`, `Limits`), from `Move.Footprint`, which reads the move's actions. Budgets are counted rather than held (see "Which moves run") |
| predicate, evaluated before each step | `Move.Predicate`, a list of named checks (`disruption.Check`, checks.go), each run before the steps it lists (`StepTaint`, `StepLaunch`, `StepDelete`), reading the shared view through a `disruption.Snapshot` (view.go) |
| stage 1, candidate identification | `disruption.Snapshot` (`Candidates`, `InFlight`, `Totals`); the disruption controller's `GetCandidates` per method |
| stage 2, move generation (black-box generators) | every `disruption.Method`'s `Generate`, the joint generator (`disruption.Joint`) among them; `ProvisioningCopy.Move`, which wraps the provisioner's simulation |
| stage 3, move optimization | the Balanced check in each generator and predicate; `Executor.Execute` scores the moves against the round's snapshot and puts them in `disruption.ExecutionOrder` (order.go) |
| stage 4, execution; parallel when footprints are disjoint | `disruption.Executor.Execute` |
| the three steps of a move (taint; create + mark deleting; delete) | `disruption.Queue.Start` and `waitOrTerminate`, which read the move's actions and check its predicate before steps 2 and 3 |
| cleanup when a move stops partway | the queue's existing rollback, plus the new rollback when the predicate fails before step 2 |
| two copies of the planner with different priorities | `ProvisioningCopy` (in `Provisioner.Reconcile`), and the disruption controller's pass |
| plans from several copies merged at stage 4 | one `Executor` shared by both copies; a move waits for executing moves it can't run alongside |

## Where the code is

- `pkg/controllers/disruption`: the move, its actions and the `Generator` interface (move.go), the named checks
  (checks.go), the view they read (view.go), their stored passes (results.go), the priority bits and ordering
  (order.go), the executor, the queue, the controller,
  and every disruption method, the joint generator (joint.go) included. Each method file declares its moves' facts
  (`Reason`, `Class`, `ConsolidationType`, `Priority`, `Delay`) and builds its moves with their checks.
- `pkg/controllers/planner`: the planner's options, and the provisioning copy, which is also the provisioning moves'
  generator (copies.go). It imports `disruption`; nothing in `disruption` imports it.

Adding a disruption reason is one file that implements `disruption.Method`: its five facts, `ShouldDisrupt`, and
`Generate`, which builds moves with `NewMove(m, checks, ...)`. Plus one line in `disruption.NewMethods`, whose order
only decides which moves start before later methods generate. If its moves need a priority no existing bit gives, add
a bit in order.go. A new budget reason also needs the API's `DisruptionReason` value.

## A pass of each copy

**Provisioning copy.** It runs in the provisioner's batch loop. For each batch it executes the provisioning move at
once (`ProvisioningCopy.PlanProvisioning`): it records the batch's decisions and creates its NodeClaims, exactly as
today, with no search before the launch. The provisioning move is not rechecked, so the executor runs it without
waiting for any other move.

**Consolidation copy.** It is the disruption controller's pass. Each pass runs every method, where today each pass
stops at the first method that acts.

1. Every method generates its moves against the cluster as the pass starts: repair, static drift, drift, emptiness,
   joint, multi-node and single-node consolidation, in `NewMethods` order. The order decides nothing about which move
   wins; it decides which method generates first, which matters for skipped generation (see "Which moves run") and
   for the generation budget. Emptiness, joint, multi-node and single-node consolidation share one time budget per
   pass (`ConsolidationTimeBudget`, 30s, on the real clock; provisioning is not under it). Emptiness, the cheapest,
   goes first. Each method checks the budget between units of work (a single-node candidate, a step of the multi-node
   binary search, a joint source set), and on the real clock a simulation in progress stops at the deadline too. A
   method the budget stops keeps the moves it found and resumes where it stopped in the next pass: single-node at the
   candidate it would have evaluated next, multi-node within the bounds of its binary search if its candidates are
   the same (falling back to the largest prefix it had found), joint at the in-flight NodeClaim it was trying. A
   method the budget stopped, or ran out before, generates right after emptiness in the next pass, so later methods
   aren't skipped forever. Each pass records whether the budget ran out, which methods it stopped in and which it
   didn't reach (`Controller.LastGeneration`, the pass's log line, and the counters below).
2. All the moves form one plan, which the executor ranks by `disruption.ExecutionOrder` (see "Which moves run") and
   walks in that order. Each move carries its generator's delay: 15s for emptiness and consolidation (today's
   validation delay), none for repair, static drift, drift and joint moves. A move with no delay runs at once. A
   move with a delay waits once, for the plan's longest delay, before its first check. A higher-ranked move that is
   still waiting holds back every lower-ranked move it conflicts with until its outcome is known.
3. The joint generator (`disruption.Joint`) runs after provisioning has acted. Its sources are an in-flight NodeClaim
   (`Snapshot.InFlight`: launched by a provisioning move, not initialized, no reschedulable pod bound to it, not the
   replacement of a move in the queue, created no more than `JointReadyAllowance` ago: see ready-no-later) together
   with underutilized nodes that consolidation accepts. For each in-flight NodeClaim it tries the nodes one at a time and then the first 2, 4, 8, ..., up to `MaxJointSources`
   sources in all, within `JointTimeBudget`. It keeps a move only if every new node takes some of the deleted nodes'
   pods and the new nodes take at least one pending pod; otherwise it is plain consolidation or plain provisioning.
   Its savings are the same formula as consolidation's: the sources' price minus the new nodes' price. The in-flight
   NodeClaim's price is what its provisioning move spent (its instance's price, or before launch the cheapest
   offering its requirements allow), and cancelling it recovers that. The new nodes' instance types are capped so
   that whatever launches still saves money. It must pass the Balanced check in every NodePool it deletes from,
   whatever the NodePool's consolidation policy. An in-flight NodeClaim runs nothing, so it adds no disruption cost to
   the move, and the NodePool totals leave it out (it adds neither cost nor disruption cost to the pool as it runs
   now); its price counts only in the move's savings.
4. Emptiness makes one move per empty node. A node that changed during the wait fails its own move's predicate and
   drops out alone, as today's emptiness validator drops it.
5. The executor scores the moves with the cost bit against the round's snapshot, puts them in
   `disruption.ExecutionOrder` (see "Which moves run") and runs them, checking each move's predicate before each of
   its steps. A consolidation or joint move its predicate stops before step 3 is counted in `FailedValidationsTotal`
   and emits ConsolidationRejected events naming the failing check.

Because the wait is now in the pass, `EvaluationDurationSeconds`, which times a method's `Generate`, no longer
includes the 15s validation wait.

**Why the joint search runs in the consolidation pass.** It could also run right after each batch in the provisioning
copy. It runs in the consolidation pass because:

- the provisioner's loop then does exactly what it does today, so neither this batch's pods nor the next batch's wait
  for a search;
- a joint move is then a consolidation move whose sources include an in-flight NodeClaim: it uses the controller's
  candidates, budgets, snapshot, ordering, delay and reporting, and its savings are consolidation's formula, so it is
  one method file and one line in `NewMethods`;
- an in-flight NodeClaim is visible to cluster state only once it has launched, which the consolidation pass sees
  anyway.

The cost: the joint move comes up to one disruption pass later (10s between passes, plus a pass's 15s wait if one is
running). If N initializes and pods bind to it first, the joint move's sources check stops it and the case becomes
ordinary consolidation. A joint move doesn't wait the 15s before its first check, because N's pods bind as soon as N
is ready.

## Which moves run

`disruption.ExecutionOrder` ranks a plan's moves:

1. By priority vector (`disruption.Priority`, order.go), higher first. The bits, from most to least significant, are
   repair, static drift, drift, and cost. Emptiness, multi-node and single-node consolidation, joint and provisioning
   moves share the cost bit. Each generator declares the bits its moves set (`Generator.Priority`). A move that does
   two things, such as a drift replacement that is also cheaper, may set two bits and then beats a move with only one
   of them; no generator does that yet. The bit values in order.go are the whole policy, so changing it is changing
   data: giving two bits the same value merges them and lets savings decide between their moves, and the type could
   later become a weight.
2. Within an equal vector, moves that place pending pods come first, as the paper's stage 4 says.
3. Then by savings, whichever generator made the move. The Balanced threshold, checked by each move's balanced
   check, decides whether a move is acceptable at all; among acceptable moves, the one that saves more goes first.
   This keeps a small move with a high ratio from blocking a much larger one it conflicts with: in the benchmark, a
   single-node delete ranked by ratio deferred a 101-node merge. The provisioning move saves nothing, so it comes last.
4. Ties break by score (the Balanced score, `ScorePools`, the lowest across the NodePools a move deletes from,
   computed for every move with the cost bit that deletes something, also in NodePools without the Balanced policy),
   then lower disruption cost, then ID.

Today the method's position (emptiness, then multi-node, then single-node) decides which consolidation runs; here the
acceptable move that saves the most wins, whichever method made it.

Both copies use one rule, in `Executor.Execute`. The executor walks a plan's moves in `disruption.ExecutionOrder`
order. A move that shares a node or pod with a move that started earlier in the pass is deferred to the next pass,
which plans against the cluster that move leaves behind. A move that shares a node or pod only with moves their
predicates stopped is still tried, so a stopped move's next-best alternative runs in its place (a stopped 2-node merge
doesn't hold back the single-node delete that overlaps it). A move that failed with another error may have written
something, so it defers conflicting moves as a started move does. Since a pass is one plan, a drift move and an
emptiness move on the same node are always decided by their bits, whatever order their methods generate in.

Moves run in parallel unless they share a node or pod, both recheck the same NodePool's limits, or a NodePool's
disruption budget is used up (`Executor.admit`). A NodePool's budget is a count, not a lock: the executor admits as
many moves that remove nodes from a NodePool as the budget left in the round's snapshot allows, after the shares of
the moves executing now. So every empty node's move runs at once, as upstream's single emptiness command did. A move
that finds the budget used up waits only while an executing move holds some of it, since that move may roll back;
otherwise it runs, and its budget check stops it. Budget goes in rank order: a move also leaves room for the
higher-ranked moves of the plan that haven't been admitted yet, so a lower-ranked move never takes budget a
higher-ranked one needs. Moves of every reason count against a NodePool's budget, as upstream counts every node
marked for deletion. Two moves that add nodes in the same NodePool and recheck its limits still run one
after the other. A move that is not rechecked (a provisioning move) waits for nothing.

**Generation that can't be admitted is skipped** (`skipGeneration`, controller.go). Before emptiness, multi-node or
single-node consolidation generates, the controller checks whether the moves already in the pass's plan that rank
above every move it could make need all the budget left for its reason in each NodePool of its candidates. If they do,
it doesn't generate. A plan move ranks above all of them when its priority vector is higher, or the vector is the same
and it places pending pods (these methods' moves place none), or the vector is the same and it saves more than any of
their moves could: the sum of the highest candidate prices, one for emptiness and single-node, up to 100 for
multi-node. Equal savings don't count, since score breaks that tie only once the round scores the plan. A candidate
that is not initialized needs no budget, so a method with one always generates. When budgets don't bind, nothing
changes. When they do, the skipped method's moves would each have waited for those higher-ranked moves and then been
stopped by their budget check or deferred; they would have run only if a higher-ranked move gave its share back (its
predicate stopped it, it was deferred or failed) or the budget grew during the wait. Those fallbacks now wait for the
next pass.

## What a predicate checks

A move's actions say what it depends on: the nodes it removes or reboots (with their candidates), the NodeClaims it
adds, the pods it unbinds, and where it binds pods, pending or not. The queue executes the add-node, remove-node and
reboot-node actions. The move's footprint and its checks both read the actions, so an action added to a move is
executed, checked and kept apart from other moves.

Today's validation re-simulates scheduling for the whole cluster and throws a command away if the result differs at
all. A predicate rechecks only what its move depends on. Each generator builds its move's predicate from these named
checks (checks.go). Every check reads the cluster through a `disruption.Snapshot`, which reads one view shared by every
check (view.go): the nodes, each node's candidate for a class, budgets, NodePool totals, in-flight NodeClaims, pending
pods, PDBs, each node's pods, NodePools and NodeClaims. Each value is kept with the keys it read and recomputed only when
one of them changed ("Scoped invalidation"). Every check of an execution round reads with the clock fixed at the
round's start, and the plan's wait starts the round again, so waiting moves are first checked against the cluster, and
the clock, as they are after the wait. Step 3 runs outside any round and reads the view with the clock as it is.
Snapshots for checks publish no events, and the methods give their checks a filter that publishes none either. The
destinations check simulates against the view's nodes, pending pods and PDBs; the scheduler it builds still reads its
NodePools, instance types, daemonsets and topology itself, as every simulation does.

- **sources** (before steps 1 and 2): each source is still a candidate in the snapshot (`Snapshot.Source`). An
  existing node is still a candidate of the move's class (`NewCandidate`: do-not-disrupt, PDBs, nomination, not
  already being disrupted) and the method's filter still accepts it. An in-flight NodeClaim is still in flight with no
  reschedulable pod bound to it.
- **budget** (1, 2): the disruption budgets for the move's reason still cover its sources in each NodePool
  (`Snapshot.Budgets`, the same count as `BuildDisruptionBudgetMapping`). Only initialized sources count, so an
  in-flight NodeClaim needs none; for repair's Unhealthy reason, NotReady nodes don't consume the budget either.
- **limits** (1, 2): the NodePools the move launches in are not over their limits, the check `Provisioner.Create`
  makes before it creates each NodeClaim; and a static NodePool has room under its node limit for the move's static
  NodeClaims (`RemainingNodeCount`). The queue reserves that room just before it creates them.
- **pending** (1, 2): the pending pods the move binds are still pending.
- **destinations** (1, 2): `SimulateScheduling`, the simulation every method plans with, run for the move's current
  sources. DRA, PDBs and pending pods are handled there, in one place. But only the move's own pods are judged. They
  must all be placed, on initialized nodes or on no more new nodes than the move launches. New nodes that hold only
  other pods are ignored, so an unrelated pending pod that needs its own node no longer throws the move away. As today,
  it fails if the pods now fit with no new node, and a single replacement's instance types must still fit. Its pass
  depends only on what its result for the move's pods depends on (see "Scoped invalidation"), so whether the pods now
  fit with no new node is re-judged only when the simulation runs again.
- **pods** (3): before step 3 the sources are tainted and marked deleting, so only pods that don't tolerate the
  disruption taint (they bound before the taint landed) need a destination: one the move planned, or one a
  destinations check found. Pods that tolerate the taint are evicted, as today.
- **balanced** (1, 2): the move's savings, with its sources' current disruption cost (a source that lost pods
  disrupts less), still pass the Balanced check against the view's NodePool totals: in
  Balanced NodePools for consolidation moves, in every NodePool for joint moves. The totals leave out in-flight
  NodeClaims.
- **backoff** (1, 2): the move's NodePool is not in drift back-off.
- **rebootable** (1): a reboot move's NodeClaim is not already rebooting or deleting.
- **ready-no-later** (1, 2): a joint move's new node would be ready no later than the in-flight NodeClaim it cancels,
  within `JointReadyAllowance` (5s). The NodeClaim's readiness is estimated as its creation time plus an expected
  launch time, the new node's as now plus the same figure, so in effect a NodeClaim created more than the allowance
  ago is not cancelled: the pending pods waiting on it would otherwise wait out its launch and then the whole new one.
  The joint generator doesn't search such NodeClaims either. It reads the clock, so its pass is never stored.
- **not-rechecked** (`NotRechecked(why)`): runs before no step. A move must have at least one check, and `NewMove`
  panics without one, so a move that is deliberately not rechecked says so and why.

| Generator | Checks |
|---|---|
| emptiness (one move per empty node) | sources, budget |
| single-node and multi-node consolidation | sources, budget, limits, destinations, pods, balanced |
| joint | sources (the in-flight NodeClaim too), budget, limits, pending, ready-no-later, destinations, pods, balanced (every NodePool) |
| drift | sources, budget, backoff |
| static drift | sources, budget, limits, backoff |
| repair | sources, budget; limits too when it launches a static replacement; rebootable for a reboot |
| provisioning | not-rechecked, as today |

Before step 1, the existing nodes the **destinations** check placed the move's pods on are added to the move's
footprint (`Move.Claim`) by an optimistic claim (`Executor.claim`). Destinations checks run in parallel; only the claim
is serialized, under the executor's lock. It refuses nodes another executing move uses, which stops the move, and
nodes another move claimed since the check's simulation began, which runs the check again once (twice refused stops
the move). So two moves can't count the same free capacity on a node neither footprint listed; later moves that need
the claimed nodes are held back. A reboot move's **rebootable**
check (before step 1) rereads the NodeClaim from the API server, because cluster state can lag; the queue's write then
uses an optimistic lock.

## Scoped invalidation

The design is `scoped_invalidation_design.md` in the planner analysis notes. In short:

- **Keyed changes.** Cluster state records, for every change, the keys it touched and the version at which each last
  changed (`state.Cluster.LastChanged`, `ChangedSince`; keys.go). `Node(providerID)` is a state node with its pods
  (pods are folded into their node's key), `Pool(name)` a NodePool's members and counts, `PendingPod(ns/name)` and
  `Pending` the pending pods, `Namespace(ns)` stands for topology (any pod change in the namespace), `NodeSet` which
  nodes exist. Inputs that are not cluster state record keys through `Cluster.Changed`: the NodePool informer
  (`NodePoolSpec`), a PDB informer (`PDB(ns/name)`, and `PDB(ns/*)` when a PDB's spec or existence changes), the
  disruption queue (`Queue`), pricing refreshes and node overlays (`InstanceTypes`, `Pricing`), DaemonSets. `Reset`
  changes an epoch that makes everything stale. Where the NodePool or PDB informer doesn't run (tests, the benchmark),
  the view lists them without copies at each check and records their changes itself.
- **Pull.** A stored value or pass keeps the version read before its first read and its keys. It is valid while the
  epoch is the same and no key changed after that version: a check on reuse, O(keys), with no index to maintain.
- **The view** (view.go). One per cluster, shared by every check. A node copy per `Node` key (checks no longer copy
  every node), a candidate per node and class, an in-flight candidate per node, each node's pods, PDBs, NodePools,
  pending pods. Budgets are not stored: cluster state keeps each NodePool's budget count (its nodes that count towards
  its size, and those disrupting or not ready, `state.Cluster.BudgetCount`), recounting a node whenever a change records
  its key, under its own small lock. So reading a NodePool's budget costs O(1) and waits for no reader of cluster
  state; shadow mode recounts every node and compares. Planning's `BuildDisruptionBudgetMapping` reads the same counts
  instead of copying every node. Values that depend on the clock are valid only at the instant they were computed:
  every check of an execution round reads at the round's start. The NodePools with their instance types, and the
  pending pods (which include capacity buffers' virtual pods and depend on volumes, which record no keys), are read
  again in every round.
- **Stored passes** (results.go). `Check.Keys` says what a passing check read. Sources, destinations, budget and
  balanced store their passes on the move; `Move.Check` reuses one at a later step while it is valid. Limits and
  pending are cheap and always run; backoff and rebootable have no keys. When a key changed, a fingerprint of the
  fields the check read decides: nodes and pending pods have one, and a move's own sources leave out the disruption
  taint and condition its step 1 adds, so its own write doesn't make step 2 run its checks again. After a step's
  checks pass, the keys each read are re-validated against the version read when the step began; a check whose keys
  changed runs once more, and if they change again the step goes ahead.
- **Destinations.** The whole-cluster simulation runs when it must, and its pass depends only on its result for the
  move's pods: the existing nodes it placed them on, the sources, the pods' PDBs, the namespaces of pods with topology
  spread or pod (anti-)affinity, the pending pods it binds, the launches' NodePools, instance types and prices. Passes
  for pods with ResourceClaims are never reused: ResourceSlices record no keys. **Push** only for pending-pod
  competition: the view indexes stored destinations passes by the nodes they placed pods on (the footprints'
  Destinations), and a pending pod that appears or changes and could be placed on one of them (its taints, tolerations,
  node selector and required node affinity, never capacity) invalidates those moves' passes. Competition between moves
  stays the footprint rule.
- **One-direction inequalities** (monotone.go). When a stored pass's keys changed and the fingerprints differ, the
  check's inequality decides before anything runs again: the pass recorded the quantities it relied on, and a change
  that can only keep them true keeps it. Each check's entry in `monotone` says which direction it tolerates and what
  falls back:

  | Check | Kept when | Falls back to the full check |
  |---|---|---|
  | sources | pods only leave a source (its pods now are a subset of those it had, each unchanged; the node otherwise unchanged) | any other change to a source; a consolidation source left with no reschedulable pod; queue, NodePool, PDB, instance-type changes |
  | destinations | pods leave a source or a destination, or a destination's allocatable grows: each destination's free allocatable (every resource, pods included) still covers what the move planned to place there. Less than that invalidates the pass, and the simulation runs again | label, taint, condition, mark or nomination changes on a destination; a new pod there with topology spread, pod (anti-)affinity, host ports or volumes; any pod change in a namespace of the move's pods with topology spread or pod (anti-)affinity; DRA (never stored); NodePool, instance-type, price, PDB, pending-pod changes |
  | budget | the NodePools' remaining allowed disruptions still cover the move | NodePool changes |
  | balanced | the score, re-scored from the move's savings, its sources' current disruption cost and the current totals, is still at or above the threshold | NodePool, instance-type and price changes |
  | pods, limits, pending, backoff, rebootable | never kept by an inequality: pods runs once, the others are cheap or always read afresh | |

  The cheap comparison decides first (free resources against what the move needs, the budget left against what it
  needs, the score against the threshold); only a change it can't judge runs the full check or simulation. In shadow
  mode every pass an inequality keeps is also checked in full, and any disagreement fails the test.
- Planning reuses nothing across passes. Within a pass every method reads one private snapshot, taken as the pass
  starts (the controller's pass snapshot): candidates, multi-node and single-node consolidation's NodePool totals, and
  the joint generator's in-flight NodeClaims. Each node's candidate for a class is computed once per pass, and its
  Blocked and Unconsolidatable events are published once per pass, not once per method.

**Shadow mode** (test only, `disruption.EnableShadowMode`). Every value the view reuses and every pass a move reuses is
also recomputed fresh, and a mismatch is recorded (`disruption.ShadowMismatches`). A destinations rerun that fails only
because the pods now fit with no new node is not a mismatch. The disruption and planner suites run with it on and fail
a spec that recorded one.

**Counters** (`disruption.Counters`, for the benchmark and tests): `check-runs/<check>`, `check-reused/<check>`,
`view-recomputes/<kind>`, `invalidations/<key kind>`, `fingerprint-matches/<kind>`, `step-reruns/<check>`,
`claim-reruns`, `multinode-skipped-unchanged`, `generation-skipped/<consolidation type>`, `generation-budget-hit`,
`generation-stopped-in/<consolidation type>`, `generation-not-reached/<consolidation type>`, and for the inequalities
`inequality-comparisons/<check>` (passes an inequality judged), `inequality-cheap-comparisons/<check>`,
`kept-by-inequality/<check>`, `broken-by-inequality/<check>` and `fallbacks-to-full/<check>`.

## Planning writes nothing

Generating a move reads the cluster and writes nothing that another move or controller reads. The writes happen when
the move executes:

- **Static node count.** Static drift and repair read the NodePool's remaining node count
  (`NodePoolState.RemainingNodeCount`) to choose between replacing first and terminating first, and the **limits**
  check rereads it before steps 1 and 2. The queue reserves the count in step 2, just before it creates the
  replacement, and `CreateNodeClaims` releases it, as for the static provisioning controller. A move that is deferred
  or stopped holds no reservation. If another controller takes the room between the check and the reservation, the
  move fails at step 2 and its taints are removed.
- **Reboot handoff.** Repair plans a reboot as a move with a reboot-node action. The queue hands the node to the reboot
  controller when it executes the move.
- **Drift back-off.** The queue records drift outcomes (`Fail`, `Reset`) when moves finish or fail to launch, as
  before. Planning only reads the back-off state, and the **backoff** check reads it fresh before steps 1 and 2: the
  back-off state isn't cluster state, so the view doesn't hold it.

The `Invalidation` spec in `repros_test.go` shows the difference. A pod for an unrelated NodePool arrives during the
wait. Validation throws away the correct delete; the predicate keeps it.

## The three reproductions

`repros_test.go` runs the paper's scenarios against the planner. `pkg/controllers/disruption/*_repro_test.go` run
the churn and missed-plans scenarios with provisioning done outside the planner (`ExpectProvisioned`), as upstream's
separate provisioning loop does, so they still show today's outcome; the invalidation repro there now shows the delete
running.

| Scenario | Today | Planner |
|---|---|---|
| Churn: P pending, A underutilized | provisioning launches N; consolidation replaces A and N with C; 2 launches, 3 evictions | provisioning launches N at once, as today; while N is in flight, a joint move cancels N, deletes A and launches C for P and A's pods; one node runs in the end, 2 evictions. If P binds to N first, it is today's case |
| Missed plans: P pending, large E empty | P binds to E; consolidation replaces E and evicts P | the same as today: provisioning acts first and nominates E for P |
| Invalidation: unrelated pod pending during the wait | the delete is thrown away | the delete runs |

## Tests

The disruption and provisioning suites run through the planner, as the operator does (`newController` in
`pkg/controllers/disruption/validation_test.go`). The disruption and planner suites run in shadow mode. A spec that
changes the cluster behind a reconcile (binds a pod during the wait) tells cluster state about it, as the operator's
informers do (`ExpectPodsStateUpdated`): the checks see a change only once cluster state records it. Specs that asserted today's behavior where the planner differs (every
method per pass, predicates instead of validation, joint moves, executor ordering and deferral, emptiness dropping
changed nodes) assert the planner's behavior instead. The one pre-existing failure, a DRA spec in disruption, also
fails on upstream main.

## Behavior changes from today

- **Every method in one plan.** Each pass runs every method and executes all their moves as one plan, where today
  each pass stops at the first method that acts. Every method plans against the cluster as the pass starts, so a
  consolidation method may plan a move on a node a drift move then takes; that move is deferred.
- **Priority is a bit vector.** Repair, static drift and drift each have a bit; emptiness, consolidation, joint and
  provisioning moves share the cost bit. Emptiness no longer beats drift, as it does today: a drift move defers an
  emptiness move on the same node.
- **Provisioning first, joint moves after.** Each batch's provisioning move runs at once. A joint move cancels an
  in-flight NodeClaim the provisioning move launched, together with underutilized nodes, in the consolidation pass.
  The missed-plans case is therefore as today.
- **Drift, static drift and repair are rechecked.** Their moves are checked before each step for their sources and
  budget, where today they are not rechecked. Repair's budget check keeps its rule (uninitialized and NotReady nodes
  don't count against the Unhealthy budget).
- **The back-off check.** Drift and static drift moves stop if their NodePool entered drift back-off after they were
  planned, for example because an earlier static drift move in the same pool failed to launch.
- **Static room is a check.** Static drift moves, and repair moves that launch a static replacement, stop before step
  1 if the static NodePool has no room under its node limit.
- **One move per empty node, run together.** Emptiness used to delete all of a pass's empty nodes in one command. Now
  each node is its own move, so the decision metrics (`DecisionsPerformedTotal`, `NodepoolDecisionsPerformed`) count
  one decision per node. The moves run in parallel as far as the budget allows. A node that changed during the wait
  drops out alone, as before.
- **Emptiness emits ConsolidationRejected.** A stopped emptiness move now emits ConsolidationRejected events naming
  the failing check, as single-node and multi-node consolidation moves do. Joint moves are counted and reported the
  same way.
- **Checks publish nothing.** Rechecking a move publishes no Blocked or Unconsolidatable events and sets no budget
  metrics; planning still does.
- **Multi-node candidate events.** Multi-node consolidation narrows a replacement that repeats a source's instance
  type before it builds the move, so it emits ConsolidationCandidate events only for moves it keeps, with their
  narrowed savings.
- **Static reservations at execution.** The node count is reserved in step 2, not while planning.
- **Reboots at execution.** The reboot is handed off when the move executes, not while repair plans it.
- **One snapshot per pass.** Today each method lists its candidates when it runs, and each listing publishes its own
  Blocked and Unconsolidatable events. Here every method of a pass reads one snapshot taken as the pass starts, so a
  change that lands while an earlier method generates is seen in the next pass, and each node's events are published
  once per pass and class.
- **Skipped generation.** A cost method whose every move would need budget that higher-ranked moves of the pass already
  need doesn't generate (see "Which moves run"). Today a later method still runs when an earlier one's command fails
  validation in the same pass; here, when the higher-ranked moves need the whole budget, that fallback comes one
  pass later, and the skipped method's moves emit no ConsolidationRejected events for the budget.
- **Consolidation generation is bounded.** Emptiness, joint, multi-node and single-node consolidation share a time
  budget per pass (`ConsolidationTimeBudget`, 30s), where today multi-node has a minute and single-node three minutes
  each, and a method the budget stops resumes there in the next pass (see "A pass of each copy"). Multi-node
  consolidation also skips the search when its candidates (each node with its pods, its queue membership and its
  NodePool) haven't changed since it last found nothing, for up to 5 minutes, as `ConsolidationState` forces a search
  at least that often. A search the budget stopped doesn't count as finding nothing.
- **EvaluationDurationSeconds** times a method's `Generate`, which no longer includes the 15s validation wait.
- **Nominations come from the move's actions.** A disruption move nominates only the existing nodes its own pods are
  bound to, not every node its simulation placed pending pods on, and emits no scheduling-failure events for the
  simulation's other pods. When some of a move's sources fail to be tainted, the move also stops nominating the
  destinations of those sources' pods.
- **One price formula.** A move's savings are its sources' price minus `LaunchCost` of its launches: each new node at
  its cheapest launchable, compatible offering across all its instance types. Today's savings priced only the first
  instance type option.

## Decisions to revisit

- **The joint move's window.** A joint move must be checked before the in-flight NodeClaim's pods bind. In the
  consolidation pass it comes up to one pass (and a running pass's 15s wait) after the launch. If that proves too
  late, the same generator could run right after each batch, at the cost of delaying the next batch or running the
  search alongside it.
- **A joint move delays its pending pods.** They wait for the joint move's new node instead of the in-flight
  NodeClaim, which launched earlier.
- **A joint move is one queue move.** Its new nodes must all initialize before its existing sources are deleted. If
  one fails to launch, the whole command rolls back. Its in-flight NodeClaim was already deleted at step 2, so its
  pending pods then wait for the next provisioning batch, as they would after any failed launch.
- **The savings cap narrows launch flexibility.** Every new node in a joint move drops instance types that could
  launch above their share of the savings. That keeps the move cheaper than its sources, whatever launches, at some
  cost in flexibility.
- **The checks' view is not a snapshot.** Each value in it is as current as its keys say, read at slightly different
  times; a step's checks are re-validated together once. Generators still read live cluster state, as today's
  simulation does, and the scheduling simulation reads its own. Parallel planners will need every stage to read one
  consistent view, and capacity reservations on destination nodes (so two moves can share one).
- **Inputs without change signals.** Offerings' availability and instance types change in the cloud provider without
  notice between pricing refreshes, so values that read them are read again in every round, and a destinations pass
  between steps 1 and 2 doesn't see an offering that became unavailable; the launch then fails and the move rolls back,
  as today when that happens after step 2. ResourceSlices have no informer, so DRA moves' destinations passes are never
  reused.
- **Gangs** need a transaction (launch all N or delete the ones that launched). Nothing here handles them.

## Options

`planner.Options` configures the planner; `DefaultOptions()` gives the defaults below. The operator reads the
environment variables once at startup (`planner.OptionsFromEnv`), logs the options it ends up with, and fails to start
if a value doesn't parse. Unset or empty variables keep the default.

| Option | Default | Environment variable | What it does |
|---|---|---|---|
| `JointTimeBudget` | `2s` | `PLANNER_JOINT_TIME_BUDGET` | How long the joint generator searches in each consolidation pass (a Go duration, e.g. `500ms`). |
| `MaxJointSources` | `8` | `PLANNER_MAX_JOINT_SOURCES` | The most nodes a joint move deletes, its in-flight NodeClaim included (at least 2). |
| `JointReadyAllowance` | `5s` | `PLANNER_JOINT_READY_ALLOWANCE` | How much later than an in-flight NodeClaim a joint move's new node may be ready (a Go duration). Both are estimated with the same expected launch time, so this is in effect how old an in-flight NodeClaim a joint move may cancel: older ones are left to launch, and their pending pods don't wait for a second launch. |
| `ConsolidationTimeBudget` | `30s` | `PLANNER_CONSOLIDATION_TIME_BUDGET` | How long emptiness, joint, multi-node and single-node consolidation may generate in each consolidation pass, together, on the real clock (a Go duration; `0` means no bound). A method the budget stops keeps what it found and resumes where it stopped in the next pass. |

The rest is fixed: provisioning always acts first, the consolidation copy always plans every method's moves together,
joint moves included, and checks predicates instead of validating, and consolidation moves wait 15s before first
being checked.

## Running the tests

```
go test ./pkg/controllers/planner/...
go test ./pkg/controllers/disruption/ ./pkg/controllers/provisioning/...
```
