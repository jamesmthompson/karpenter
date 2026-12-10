# Single-actor planner

This package implements "Simple Abstractions for Provisioning and Consolidation" in Karpenter. It is the only path:
the provisioner acts on its simulations through the planner, and the disruption controller runs every method's moves
through it. "Today" below means upstream Karpenter, which this replaces.

This is a teaching implementation. Where clarity and the eventual goal (parallel planners, correct moves, never worse
than today) conflicted with performance, it chose clarity and correctness. Every method plans from the cluster as it is when
it starts generating. A predicate's checks are evaluated before each step against the cluster as it is
then, in full, keeping nothing from earlier runs ("How a predicate is evaluated again").

## From the paper to the code

| Paper | Code |
|---|---|
| action: add-node, remove-node, bind-pod, unbind-pod | `disruption.Action`, `disruption.ActionKind`, plus `CloseNode` (the disruption taint) and `RebootNode`, which repair uses to reboot a node in place. remove-node deletes an empty node's NodeClaim; unbind-pod is an eviction Karpenter carries out itself, through the termination controller's drain, before the remove-node action |
| move: an ordered list of actions, with its expected change in cost and disruption | `disruption.Move` (move.go), built with `Checks.NewMove(generator, filter, own checks, ...)`, `Checks.NewRebootMove` or `NewProvisioningMove`, which add the checks its actions require. The move keeps a reference to its `Generator` and asks it for its reason, budget reason, class, labels, priority and delay. Its savings come from its actions (`Savings()`, sources' price minus new nodes' price, computed once). `Kind()` is derived from its actions and its priority's cost bit. The queue executes it from its actions alone (`Move.Results` turns the add-node and bind-pod actions into what the provisioner records) |
| moves sharing "no node, pod or budget" | `disruption.Footprint` (`Sources`, `Destinations`, `Pods`, `Limits`), from `Move.Footprint`, which reads the move's actions. Budgets are counted rather than held (see "Which moves run") |
| predicate, evaluated before each step | `Move.Predicate`, a list of named checks (`disruption.Check`, checks.go), each run before the steps it lists (`StepLaunch`, `StepUnbind`, `StepRemove`), reading the cluster through a `disruption.Reader` (reader.go) |
| stage 1, candidate identification | `disruption.Reader` (`Candidates`, `Totals`, `Budgets`), read by each method as it starts generating (`Controller.generateFrom`) |
| stage 2, move generation (black-box generators) | every `disruption.Method`'s `Generate`; `ProvisioningCopy.Move`, which wraps the provisioner's simulation |
| stage 3, move optimization | the Balanced check in each generator and predicate; `Executor.Execute` puts the moves in `disruption.ExecutionOrder` (order.go), with the scores their generators computed |
| stage 4, execution; parallel when footprints are disjoint | `disruption.Executor.Execute` |
| the three steps of a move (close, create and mark deleting; unbind; remove) | `disruption.Queue.Start` (step 1), and `waitOrTerminate` and `drainAndRemove` (drain.go), which read the move's actions and check its predicate before steps 2 and 3 |
| cleanup when a move stops partway | `Queue.reopen` (drain.go): the queued evictions, the drain's record, the taint and DisruptionReason come off every source the move hasn't deleted |
| two copies of the planner with different priorities | `ProvisioningCopy` (in `Provisioner.Reconcile`), and the disruption controller's pass |
| plans from several copies merged at stage 4 | one `Executor` shared by both copies; a move waits for executing moves it can't run alongside |

## Where the code is

- `pkg/controllers/disruption`: the move, its actions and the `Generator` interface (move.go), the named checks
  (checks.go; the destinations check and its conditions in destinations.go), what they read the cluster through (reader.go), how a
  predicate runs (results.go), the test-only counters and shadow mode (instrument.go), the priority bits and ordering
  (order.go), the executor, the queue, the controller,
  and every disruption method. Each method file declares its moves' facts
  (`Reason`, `BudgetReason`, `Class`, `ConsolidationType`, `Priority`, `Delay`) and builds its moves with the checks
  of its reason; the constructor adds the checks the moves' actions require.
- `pkg/controllers/planner`: the planner's options, and the provisioning copy, which is also the provisioning moves'
  generator (copies.go). It imports `disruption`; nothing in `disruption` imports it.

Adding a disruption reason is one file that implements `disruption.Method`, plus one line in
`disruption.NewMethods`: see "How to add a disruption method".

## How to add a disruption method

A method implements `disruption.Method`: its facts, `ShouldDisrupt`, and `Generate`, which builds each move with
`Checks.NewMove(m, filter, own, sources, launches, results, terminateFirst)` (or `NewRebootMove`). Add it to
`disruption.NewMethods`; the order there only decides which moves start before later methods generate.

What is automatic:

- **The checks the move's actions require.** `NewMove` adds them from what the move does, and the method can't leave
  one out or declare one again (it panics), and the executor refuses a move built any other way that lacks one:
  - it removes or reboots nodes: **sources** (with `filter`, the method's candidate filter without events) and
    **budget**;
  - it removes nodes and adds nodes: **limits**;
  - it removes nodes: **empty**, before step 2 and, for each source, before step 3;
  - it moves pods off its sources: **destinations** before step 1 and before step 2, so a destination relabelled or
    tainted while the replacements start stops the move before any pod is evicted;
  - it moves pods to save cost (the priority's cost bit): **balanced**.
- **The destinations check simulates as planning did.** It reruns the scheduling simulation for the move's sources
  and judges the move's pods against its launches, or, for a terminate-first move, its refills (the NodeClaims
  provisioning launches after it, which its simulation planned). A static NodeClaim is opened from the move's
  template, with its labels and taints, so a pod that doesn't fit the template stops the move. Each new node the
  simulation needs for the move's pods must match a different one the move launches: the same NodePool, the same
  labels from its template, and requirements at least as narrow on every key (`Requirement.Within`), not just the
  same count and cost. A pod constraint a method adds to pod or NodeClaim requirements, such as a selector derived
  from an annotation, is therefore rechecked for every move that moves pods, and a change to it after planning stops
  the move; the next pass plans it again.
- **Every check runs before every step it lists**, including step 2, where the sources' pods are evicted, and step 3,
  where each empty source's NodeClaim is deleted.
- **Budgets, PDBs, do-not-disrupt, nomination, ranking, footprints and rollback**, as for every other method, from
  the move's actions and the method's facts.
- **Every node a method disrupts goes through the executor.** No controller deletes NodeClaims for a disruption
  reason on its own: legacy node repair (`--legacy-node-repair`) is the `LegacyRepair` method (legacyrepair.go), so
  admission, budgets and the checks its actions require, and anything later added to them, apply to it. A method
  that must be forceful is forceful only in how its sources drain: it sets the candidate's `TerminationGracePeriod`
  (legacy repair sets 0, as the old controller's termination timestamp of now did), and its move is still admitted
  against its budget reason and checked before each step.

What the author still decides:

- **Which nodes are candidates** (`ShouldDisrupt`, and its event-free form for the sources check) and their class
  (graceful, eventual or repair), which decides how PDBs and do-not-disrupt apply.
- **What each move does**: which nodes it removes, what it launches, and whether it terminates first. A method that
  launches from a template rather than from a simulation (as static drift does) must give its launches the template
  the queue will create.
- **The checks of its reason** (`own`): any rule it applied at generation that can change before the move acts, such
  as drift's back-off, the static replacement rule, repair's unhealthy cutoff, a reboot's eligibility, or a price
  limit. They run after sources, budget and limits, and before destinations. Each says which steps it runs before.
- **Which price a rule uses.** A planned launch has two prices (move.go). `MaxLaunchPrice` (`MaxLaunchCost` for
  several) is the most it can cost: its dearest launchable offering across all its instance types and every capacity
  type its requirements allow, because the cloud provider may launch any of them, and a launch that allows spot and
  on-demand falls back to on-demand when spot runs out. A rule that caps what a move launches ("a replacement costs
  at most X") uses it, at generation and in its own check. `CheapestLaunchPrice` is what the move is expected to save
  and is for savings and ranking only. To make a launch fit a cap, narrow the launch rather than the price: drop the
  instance types over the cap (`RemoveInstanceTypeOptionsByPriceAndMinValues`) and pin it to spot (`PinToSpot`), as
  consolidation does, so a spot shortage fails the launch instead of launching dearer on-demand.
- **Its two reasons.** `Reason` is what its moves are reported under (events, metrics, the DisruptionReason
  condition, log lines) and what reason-keyed behavior, such as drift's back-off, keys on. `BudgetReason` is whose
  NodePool budgets they count against. A method that shares drift's budget returns `Drifted` from `BudgetReason` and
  its own `Reason`, so it doesn't share drift's back-off or reporting. A new budget reason also needs the API's
  `DisruptionReason` value.
- **Which undefined labels a compatibility check accepts.** Each check passes its own set to
  `scheduling.AllowUndefined` (most pass `v1.WellKnownLabels`). To let one check accept a new key, pass a wider set
  at that check; there is no shared option to widen, so the other checks are unaffected.
- **Its priority bit** in order.go, if no existing bit gives its moves the right rank, and its delay.
- **How it simulates**, if not as drift, consolidation or repair do: the destinations check simulates a move as
  `Move.simulation` derives from the move (a cost move doesn't use nodes within consolidateAfter, a repair move
  includes pods whose eviction is blocked, a terminate-first move credits back its source's reservation). A method
  that plans with other simulation options must add its case there.

## A pass of each copy

**Provisioning copy.** It runs in the provisioner's batch loop. For each batch it executes the provisioning move at
once (`ProvisioningCopy.PlanProvisioning`): it records the batch's decisions and creates its NodeClaims, exactly as
today, with no search before the launch. The provisioning move is not rechecked, so the executor runs it without
waiting for any other move.

**Consolidation copy.** It is the disruption controller's pass. Each pass runs every method, where today each pass
stops at the first method that acts.

1. Every method generates its moves against the cluster as the pass starts: repair, static drift, drift, emptiness,
   multi-node and single-node consolidation, in `NewMethods` order. The order decides nothing about which move
   wins; it decides which method generates first, which matters for skipped generation (see "Which moves run") and
   for the generation budget. Emptiness, multi-node and single-node consolidation share one time budget per
   pass (`ConsolidationTimeBudget`, 30s, on the real clock; provisioning is not under it). It is the only limit on
   how long generation takes: no method has a timeout of its own. Emptiness, the cheapest,
   goes first. Each method checks the budget between units of work (an empty node, a single-node candidate, a step of
   the multi-node binary search), and on the real clock a simulation in progress stops at the deadline too. A
   method the budget stops keeps the moves it found and resumes where it stopped in the next pass: single-node at the
   candidate it would have evaluated next, multi-node within the bounds of its binary search if its candidates are
   the same (falling back to the largest prefix it had found); emptiness keeps the moves it made and starts over. A
   method the budget stopped, or ran out before, generates right after emptiness in the next pass, so later methods
   aren't skipped forever. Each pass records whether the budget ran out, which methods it stopped in and which it
   didn't reach (`Controller.LastGeneration`, the pass's log line, and the counters below).
2. The pass executes in two rounds (`Controller.reconcileMoves`). The first round is the moves of repair, static
   drift, drift and emptiness, the cheap methods. It starts executing as soon as emptiness has generated.
   Multi-node and single-node consolidation then generate while the first round executes: at once by default
   (`ParallelGeneration`), one after the other with it off, each against the same first round. Their moves are the
   second round.
   - **Budget left.** Each budgeted method generates against each NodePool's disruption budget less what the moves
     generated before it need there, and without the nodes those moves remove (`Controller.generateFrom`): emptiness
     against the repair and drift moves, consolidation against the whole first round. One function computes it
     (`budgetsLeft`). The second round's budgets are read once for each reason before the first round starts executing,
     so a first-round source that has already been marked for deletion isn't counted twice. So if empty-node deletes use a
     NodePool's whole budget, no consolidation is generated there in this pass; a NodePool with budget left still gets
     consolidation moves in the same pass. If no NodePool has budget left, the method doesn't generate at all.
   - **Ranking.** Each round is ranked by `disruption.ExecutionOrder` (see "Which moves run"), so among moves ranked
     together savings come first, whichever method made them. A second-round move that shares a node or pod with a
     first-round move is deferred to the next pass. Budget goes to moves awaiting admission by priority vector first,
     then rank (`Executor.ahead`), across rounds as within one: a repair, static drift or drift move always gets
     budget before a consolidation move, and the first round, ranked before the second is generated, gets it before
     the second round's moves of the same vector.
   - **Delays.** Each move carries its generator's delay: 15s for emptiness and consolidation (today's validation
     delay, a check that the cluster has settled), none for repair, static drift and drift moves. Each move's
     delay starts when it is generated, and its first check runs after it (`Executor.waitDelay`); a move with no delay
     runs at once. A move whose wait has ended runs if it doesn't conflict with a move already executing; a
     higher-ranked move of its round that is still waiting holds back every lower-ranked move it conflicts with until
     its outcome is known, so among moves whose waits end together, rank order decides.
     A delayed move holds its share of its NodePools' budgets while it waits: an empty-node delete awaiting admission
     through its 15s wait leaves that budget to no lower-ranked move.
3. Emptiness makes one move per empty node. A node that changed during the wait fails its own move's predicate and
   drops out alone, as today's emptiness validator drops it.
4. The executor scores each round's moves with the cost bit against the NodePools' totals, puts them in
   `disruption.ExecutionOrder` (see "Which moves run") and runs them, checking each move's predicate before each of
   its steps. A consolidation move its predicate stops, before step 1 or step 2, is counted in `FailedValidationsTotal`
   and emits ConsolidationRejected events naming the failing check.

Because the wait is now in the pass, `EvaluationDurationSeconds`, which times a method's `Generate`, no longer
includes the 15s validation wait.

## Which moves run

`disruption.ExecutionOrder` ranks a plan's moves:

1. By priority vector (`disruption.Priority`, order.go), higher first. The bits, from most to least significant, are
   repair, static drift, drift, and cost. Emptiness, multi-node and single-node consolidation, and provisioning moves
   share the cost bit. Each generator declares the bits its moves set (`Generator.Priority`). A move that does
   two things, such as a drift replacement that is also cheaper, may set two bits and then beats a move with only one
   of them; no generator does that yet. The bit values in order.go are the whole policy, so changing it is changing
   data: giving two bits the same value merges them and lets savings decide between their moves, and the type could
   later become a weight.
2. Within an equal vector, moves that place pending pods come first, as the paper's stage 4 says.
3. Then by savings, whichever generator made the move. The Balanced threshold, checked by each move's balanced
   check, decides whether a move is acceptable at all; among acceptable moves, the one that saves more goes first.
   This keeps a small move with a high ratio from blocking a much larger one it conflicts with: in the benchmark, a
   single-node delete ranked by ratio deferred a 101-node merge. The provisioning move saves nothing, so it comes last.
4. Ties break by score, then lower disruption cost, then ID. The score is the one the move's generator computed
   (`Move.Score`, set by `approveBalanced`): the lowest Balanced score across the Balanced NodePools a single-node or
   multi-node consolidation move deletes from, when it was generated. It is not computed again against the NodePools'
   current totals, and it is 0 for emptiness moves, for moves in NodePools without the Balanced policy and for moves
   of other reasons, so among those a savings tie goes to disruption cost.

Today the method's position (emptiness, then multi-node, then single-node) decides which consolidation runs; here the
acceptable move that saves the most wins, whichever method made it.

Both copies use one rule, in `Executor.Execute`. The executor walks a plan's moves in `disruption.ExecutionOrder`
order. A move that shares a node or pod with a move that started earlier in the pass is deferred to the next pass,
which plans against the cluster that move leaves behind. A move that shares a node or pod only with moves their
predicates stopped is still tried, so a stopped move's next-best alternative runs in its place (a stopped 2-node merge
doesn't hold back the single-node delete that overlaps it). The sources of a move a check stopped, before step 1 or in
the queue, are not candidates in the next pass (`Queue.yieldNextPass`): methods list candidates in a fixed order, so a
source whose move is stopped on every pass would otherwise take its NodePool's budget for good. A move that failed with another error may have written
something, so it defers conflicting moves as a started move does. Since a pass is one plan, a drift move and an
emptiness move on the same node are always decided by their bits, whatever order their methods generate in.

Moves run in parallel unless they share a node or pod, both recheck the same NodePool's limits, or a NodePool's
disruption budget is used up (`Executor.admit`). A NodePool's budget is a count, not a lock: the executor admits as many moves that remove nodes from a NodePool as the budget left now allows, after the shares of
the moves executing now. So every empty node's move runs at once, as upstream's single emptiness command did. A move
that finds the budget used up waits only while an executing move holds some of it, since that move may roll back;
otherwise it runs, and its budget check stops it. Budget goes by priority vector, then rank: a move also leaves room
for the moves ahead of it that haven't been admitted yet, so it never takes budget a move ahead of it needs. Moves of every reason count against a NodePool's budget, as upstream counts every node
marked for deletion. Two moves that add nodes in the same NodePool and recheck its limits still run one
after the other. A move that is not rechecked (a provisioning move) waits for nothing.

## What a predicate checks

A move's actions say what it depends on: the nodes it removes or reboots (with their candidates), the NodeClaims it
adds, the pods it unbinds, and where it binds pods, pending or not. The queue executes the add-node, remove-node and
reboot-node actions. The move's footprint and its checks both read the actions, so an action added to a move is
executed, checked and kept apart from other moves.

Today's validation re-simulates scheduling for the whole cluster and throws a command away if the result differs at
all. A predicate rechecks only what its move depends on. The constructors build a move's predicate from these named
checks (checks.go): the ones its actions require, then the ones its generator adds for its reason (see "How to add a
disruption method"). Every check reads the cluster through a `disruption.Reader` (reader.go), as planning does: the nodes, each node's candidate for a class, budgets, NodePool totals, pending
pods, PDBs, each node's pods, NodePools and NodeClaims. The reader keeps nothing: it reads every value, and the clock,
as they are at the read (see "How a predicate is evaluated again"). Readers for checks publish no events, and the methods give their checks a filter that publishes none either. The
destinations check simulates against the nodes, pending pods and PDBs as they are; the scheduler it builds still reads its
NodePools, instance types, daemonsets and topology itself, as every simulation does.

- **sources** (before step 1): each source is still a candidate (`Reader.Sources`). An
  existing node is still a candidate of the move's class (`NewCandidate`: do-not-disrupt, PDBs, nomination, not
  already being disrupted) and the method's filter still accepts it.
- **budget** (1): the disruption budgets for the move's budget reason still cover its sources in each NodePool
  (`Reader.Budgets`, the count planning reads too). Only initialized sources count; for repair's Unhealthy reason,
  NotReady nodes don't consume the budget either.
- **limits** (1): the NodePools the move launches in are not over their limits, the check `Provisioner.Create`
  makes before it creates each NodeClaim; and a static NodePool has room under its node limit for the move's static
  NodeClaims (`RemainingNodeCount`). The queue reserves that room just before it creates them. A node counts against
  its NodePool's limits until it is deleted, not only until it is marked for deletion (`Cluster.NodePoolResourcesFor`):
  a move's sources stay marked through their drain and are reopened if the move stops, so the room they would free
  is not given to provisioning or to other moves until their NodeClaims are deleted.
- **destinations** (1, 2): `SimulateScheduling`, the simulation every method plans with, run for the move's current
  sources with the options the move's method planned it with (`Move.simulation`). DRA, PDBs and pending pods are
  handled there, in one place. But only the move's own pods are judged. They must all be placed, on initialized nodes
  or on no more new nodes than the move plans: its launches, or a terminate-first move's refills (`Move.Refills`, the
  NodeClaims its simulation planned for reactive provisioning, or static provisioning's refill from the template). A
  static NodePool isn't reactively scheduled, so the move's static NodeClaims are opened from their templates before
  scheduling (`scheduling.OpenStaticNodeClaims`) and its pods may be placed on them, as on any new node. New nodes that hold only
  other pods are ignored, so an unrelated pending pod that needs its own node no longer throws the move away. As today,
  a single replacement's instance types must still fit. Each new node the pods need must also match a NodeClaim the
  move launches (`matchLaunches`): the same NodePool and template labels, and requirements at least as narrow on every
  key but the hostname and instance type, so a launch whose labels no longer suit its pods stops the move even when
  the count and cost still match. Unlike today, it doesn't fail a move whose pods now fit with no
  new node: that a cheaper move exists is left to the next planning simulation, which still prefers existing nodes, as
  a cheaper replacement is. The simulation runs before step 1. Before step 2 (`destinationsBeforeUnbind`), the
  replacements are nodes and the sources are closed and marked deleting: the check first replays the record of the
  last simulation with each planned NodeClaim replaced by the node it became (`placementRecord.onNodes`, from the
  pairing of launches the record keeps), so each pod is tried only where it was placed; if every pod fits there, the
  move goes on. Otherwise it simulates the pods of every deleting node with the pending pods, and each of the move's
  pods must fit on an existing node, its own replacements included, or on its refills. Only that simulation stops the
  move; the replacements stay, and emptiness or consolidation reclaims them. The pods it judges are the ones on the
  sources now, so a pod that bound before kube-scheduler saw the taint is judged with the others.
- **empty** (2, 3): before step 2, a move that evicts nothing (emptiness) needs each source empty already, and a move
  whose drain has no deadline needs every pod on its sources evictable now (no do-not-disrupt pod, and PDBs allow
  it). Before step 3, the source about to be removed must be empty: the drain has nothing left to wait for
  (`Terminator.WaitingPods` with `SkipDaemonSets`): every pod is terminal, a mirror pod, a DaemonSet pod, tolerates
  the disruption taint, or is stuck terminating. Pods that tolerate the taint are not evicted: the drain skips them,
  as upstream's does, and they stay until the instance terminates. A move that evicts nothing gives back a source
  that isn't empty; one that evicts goes on draining it.
- **balanced** (1): the move's savings, from its sources' and launches' current prices, with its sources' current disruption cost (a source that lost pods
  disrupts less), still pass the Balanced check against the current totals of its Balanced NodePools.
- **backoff** (1): the move's NodePool is not in drift back-off.
- **rebootable** (1): a reboot move's NodeClaim is not already rebooting or deleting.
- **static** (1): each static NodePool the move deletes from is not scaling down (it has no more nodes than its
  replicas, deleting nodes not counted), and, for a move that terminates its source before the replacement exists,
  the NodePool is ready and not deleting, so static provisioning can still refill it. These are the rules static
  drift and repair applied when they chose to replace the node, read again from the NodePool as it is now.
- **unhealthy-breaker** (1): none of a repair move's NodePools has more than 20% of its nodes unhealthy now (a
  node counts as unhealthy as soon as one of its conditions matches a repair policy, whatever the policy's
  toleration; the count rounds up). It is the cutoff repair applied when it generated the move.
- **not-rechecked** (`NotRechecked(why)`): runs before no step. A move must have at least one check, and `NewMove`
  panics without one, so a move that is deliberately not rechecked says so and why.

| Generator | Checks its moves' actions require | Checks of its reason |
|---|---|---|
| emptiness (one move per empty node) | sources, budget | |
| single-node and multi-node consolidation | sources, budget, limits (when it replaces), destinations, pods, balanced | |
| drift | sources, budget, limits (when it replaces), destinations and pods (when the node has pods) | backoff |
| static drift | as drift | backoff, static |
| repair | as drift; sources and budget for a reboot | unhealthy-breaker; static when its source is in a static NodePool; rebootable for a reboot |
| provisioning | none | not-rechecked, as today |

A reboot gets no destinations check: its pods return to the same node, and the reboot controller's drain leaves the
ones it can't evict on it, so it plans no destination for them.

Before steps 1 and 2, the existing nodes the **destinations** check placed the move's pods on are added to the move's
footprint (`Move.Claim`) by an optimistic claim (`Executor.claim`). Destinations checks run in parallel; only the claim
is serialized, under the executor's lock. It refuses nodes another executing move uses, which stops the move, and
nodes another move claimed since the check's simulation began, which runs the check again once (twice refused stops
the move). So two moves can't count the same free capacity on a node neither footprint listed; later moves that need
the claimed nodes are held back. A reboot move's **rebootable**
check (before step 1) rereads the NodeClaim from the API server, because cluster state can lag; the queue's write then
uses an optimistic lock.

## How a predicate is evaluated again

The rule: each check is judged correct from its own code, against the cluster as it is read when the check runs. A
cache may only save work; it never changes an answer.

- **Every check runs in full before each of its steps.** Nothing a check returned earlier is kept and reused as an
  answer: not a pass, not a value it read. The balanced check computes the move's savings from current prices each
  time. The destinations check keeps one thing, where the last simulation for the move placed its pods, and replays
  it (below): the replay decides afresh, through the scheduler's own checks, whether those placements still hold; a
  replay that can't decide, or doesn't hold, makes the check simulate as before. The stored placements only save the
  search; they never pass a move a fresh check of them would fail, and never fail a move.
- **Checks read the cluster and the clock as they are.** A check's reader keeps nothing and computes each value at each read: each source's candidate (from its node, its pods and the PDBs), NodePools and
  their instance types, NodePool totals, pending pods. The clock is read when a check reads it.
- **One stored value is read: each NodePool's budget count.** Recounting a NodePool's nodes under cluster state's read
  lock on every budget read cost too much at 5,000 nodes (see the comment in `Checks.Budget`). Cluster state instead
  keeps each NodePool's count and recounts the nodes every change to a node's budget facts touches, under its lock
  (`state/budgets.go`). The budget check reads that count with the NodePool and the clock as they are. Specs in
  `state/budgets_test.go` make each kind of cluster state change in turn and compares the kept counts with a recount after each; shadow mode recounts on
  every budget read.
- **Parallel moves are kept apart by the executor, not by the checks.** The destinations check claims the existing
  nodes it placed pods on (`Executor.claim`), and admission (`Executor.admit`) keeps moves that share a node or pod, or
  need the same budget, from running at once. Each check judges only its own move against the cluster; that two
  moves together stay within a budget, or don't count the same free capacity twice, is the executor's part.
- **Each method plans from the cluster as it is when it starts.** A method lists its candidates, and multi-node and
  single-node consolidation their NodePool totals, through the same reader the
  checks use, when it starts generating, as today each method lists its candidates when it runs. A listing reads the
  clock once, so every candidate it lists gets the same disruption cost. Multi-node and single-node
  consolidation start together, so they share one listing of their class's candidates, taken by the first that needs
  it, and each filters it. Consolidation methods compute totals only for the Balanced NodePools, the only ones their
  Balanced score reads. Planning decides which moves exist, never
  whether one is safe: each move's checks run against the cluster as it is before its steps. Across passes,
  generation keeps only where a stopped method resumes, and, as upstream, the cluster-wide consolidated state
  (`Cluster.ConsolidationState`, reset by `MarkUnconsolidated` on any change that may allow consolidation and after
  5 minutes): single-node and multi-node consolidation skip generating while nothing changed since they last found
  nothing. Neither reaches a check.

**Replaying the destinations check's record** (`disruption/replay.go`, `provisioning/scheduling/dependencies.go`).
A simulation run with `RecordPlacements` records where it placed each pod: an existing node, or a new NodeClaim of a
NodePool. Moves keep their planning simulation's record, and the destinations check keeps the record of each
simulation it runs. Before steps 1 and 2 the check replays the record: a simulation that builds existing nodes only
for the destinations of the move's pods (the other nodes count only for topology domains and NodePool limits), and
tries each recorded pod there only where it was placed, with the pods, nodes, DaemonSets, PVCs, NodePools, instance
types and prices as they are now. It guarantees that the recorded placement is still valid, not that a fresh greedy
simulation would choose it; a higher-weight NodePool or a cheaper replacement that became possible isn't looked for
(the next pass finds better moves).
- Each step of `ExistingNode.CanAdd` and `NodeClaim.CanAdd` (`existingNodeSteps`, `nodeClaimSteps`) says how a replay
  re-evaluates it: `Replayed` (running it again re-evaluates what it read) or `NotReplayed(why)`. The zero value counts
  as not replayed, so a step added without a replay makes its placements simulate. DRA claims are not replayed: the
  allocator searches devices shared across pods and nodes. `TestPlacementSteps` parses the two files and fails if
  `CanAdd` is anything but the loop over its steps, if a step lacks a replay function, or if the steps differ from its
  list.
- A replay tries again every recorded pod on an existing node (the move's pods, and the pending pods the record placed
  anywhere), and the recorded pods on the move's new NodeClaims. The other pods to place now (new pending pods, pods of
  newly deleting nodes, recorded pods left unplaced or on other new NodeClaims) compete: each counts against the room,
  host ports and volumes of every destination it tolerates and whose labels its required node affinity accepts,
  whatever order they would bind in. (Counting the record's pending pods that way too, the simple rule first tried,
  made every replay fail in the benchmarks: 250 pending pods at 5% of a node each are more than any node's room.) One that a replayed pod's topology counts, whose required anti-affinity selects a replayed pod, or that
  could go on a NodeClaim of a replayed NodeClaim's NodePool, leaves the replay undecided. A new pod on a source, an
  unreplayable placement, a replayed pod that doesn't fit, or a replay the judge rejects: each makes the check simulate
  and keep the new record. A replay doesn't ask whether a moved pod on a new NodeClaim now fits an existing node; that
  is an optimality question, which no check asks (above).
- A replay reads only what it places pods on: it looks up the destinations' records by name, and the NodePools' usage
  for their limits from cluster state's totals (`Cluster.NodePoolResourcesFor`) less the sources' capacity. The other
  nodes are read for the pods of deleting nodes and, when a replayed pod has topology constraints, for their domains.
- Nothing is copied: cluster state never edits a node's record (`state.StateNode`), every update replaces it, so a
  simulation reads the records as they were when it listed them (`Cluster.ListNodes`) without holding the lock, and
  the scheduler keeps the pods it adds to a node, with their host ports and volumes, beside the record
  (`scheduling.ExistingNode`). A record holds its pods' totals, not each pod's usage, which cluster state keeps
  apart, so a pod event builds one new record without copying anything that grows with the node's pods but its host
  ports and volumes, and a pod event that changes no total (a new condition) keeps the record.
- Pods of other executing moves never compete: until their step 1 their nodes aren't deleting, so no simulation has
  them; the executor's claim keeps two moves off the same destination.

**Shadow mode** (built only with `-tags test_instrument`, instrument.go; with the tag the disruption and planner suites turn it on and fail a spec that recorded a mismatch). Every check that fails is run again with a fresh reader, writing nothing, and a fresh pass is a mismatch. A destinations failure that comes from the claim
(another move holds the nodes) is not compared. Every budget read also recounts every NodePool's nodes and compares the
kept counts, which covers the passing direction for the one stored value. Every destinations check that keeps its
record is checked too: the record is replayed against every node with the pods it left out placed as any
simulation places them, and a replayed pod that doesn't fit there is a mismatch; a fresh simulation the judge rejects
is counted as a divergence (`shadow/divergence`), not a mismatch, since a different valid placement may exist. The
specs in `disruption/replay_test.go` make each kind of change a placement step reads, with the expected outcome, and
random sequences of them.

**Counters** (`disruption.Counters`, built only with `-tags test_instrument` or `test_performance`, for the benchmark and tests): `check-runs/<check>` (a check ran; for
destinations, a simulation ran), `claim-reruns`, `generation-skipped/<consolidation type>`, `generation-budget-hit`,
`generation-stopped-in/<consolidation type>`, `generation-not-reached/<consolidation type>`, `destinations/kept`
(a replay kept the record), `destinations/fallback/<reason>` (the check simulated, and why), `destinations/simulations`,
`shadow/divergence`, and the simulation timers `us/simulate/<caller>[/pending]`, `us/simulate/new-scheduler`,
`us/simulate/solve` (microseconds; `n/...` counts them).

## Planning writes nothing

Generating a move reads the cluster and writes nothing that another move or controller reads. The writes happen when
the move executes:

- **Static node count.** Static drift and repair read the NodePool's remaining node count
  (`NodePoolState.RemainingNodeCount`) to choose between replacing first and terminating first, and the **limits**
  check rereads it before step 1. The queue reserves the count in step 1, just before it creates the
  replacement, and `CreateNodeClaims` releases it, as for the static provisioning controller. A move that is deferred
  or stopped holds no reservation. If another controller takes the room between the check and the reservation, the
  move fails at step 1 and its taints are removed.
- **Reboot handoff.** Repair plans a reboot as a move with a reboot-node action. The queue hands the node to the reboot
  controller when it executes the move.
- **Drift back-off.** The queue records drift outcomes (`Fail`, `Reset`) when moves finish or fail to launch, as
  before; a move stopped for another reason (a check before step 2, a do-not-disrupt pod, a drain given up) records
  nothing. Planning only reads the back-off state, and the **backoff** check reads it fresh before steps 1 and 2: the back-off state isn't cluster state, so the reader doesn't hold it.

The `Invalidation` spec in `repros_test.go` shows the difference. A pod for an unrelated NodePool arrives during the
wait. Validation throws away the correct delete; the predicate keeps it.

## The three reproductions

`repros_test.go` runs the paper's scenarios against the planner. `pkg/controllers/disruption/*_repro_test.go` run
the churn and missed-plans scenarios with provisioning done outside the planner (`ExpectProvisioned`), as upstream's
separate provisioning loop does, so they still show today's outcome; the invalidation repro there now shows the delete
running.

| Scenario | Today | Planner |
|---|---|---|
| Churn: P pending, A underutilized | provisioning launches N; consolidation replaces A and N with C; 2 launches, 3 evictions | the same as today: provisioning launches N at once, and consolidation never deletes an in-flight NodeClaim |
| Missed plans: P pending, large E empty | P binds to E; consolidation replaces E and evicts P | the same as today: provisioning acts first and nominates E for P |
| Invalidation: unrelated pod pending during the wait | the delete is thrown away | the delete runs |

## Tests

The disruption and provisioning suites run through the planner, as the operator does (`newController` in
`pkg/controllers/disruption/validation_test.go`). The disruption and planner suites run in shadow mode. A spec that
changes the cluster behind a reconcile (binds a pod during the wait) tells cluster state about it, as the operator's
informers do (`ExpectPodsStateUpdated`): the checks see a change only once cluster state records it. Specs that asserted today's behavior where the planner differs (every
method per pass, predicates instead of validation, executor ordering and deferral, emptiness dropping
changed nodes) assert the planner's behavior instead. The one pre-existing failure, a DRA spec in disruption, also
fails on upstream main.

## Behavior changes from today

- **Every method in one plan.** Each pass runs every method and executes all their moves as one plan, where today
  each pass stops at the first method that acts. Every method plans against the cluster as the pass starts, so a
  consolidation method may plan a move on a node a drift move then takes; that move is deferred.
- **Priority is a bit vector.** Repair, static drift and drift each have a bit; emptiness, consolidation and
  provisioning moves share the cost bit. Emptiness no longer beats drift, as it does today: a drift move defers an
  emptiness move on the same node.
- **Provisioning first.** Each batch's provisioning move runs at once, as today. Consolidation counts in-flight
  NodeClaims as capacity and never deletes one. The churn and missed-plans cases are therefore as today.
- **Drift, static drift and repair are rechecked.** Their moves are checked before each step for their sources and
  budget, where today they are not rechecked. Repair's budget check keeps its rule (uninitialized and NotReady nodes
  don't count against the Unhealthy budget).
- **Drift, static drift, repair and terminate-first moves check their pods' destinations.** Before steps 1 and 2 a
  move that moves pods simulates them again, as its method planned, and stops if one of them no longer fits on
  existing nodes and the NodeClaims the move plans; before step 2 it replays where it placed them onto the
  replacement nodes, and, if the replay doesn't hold, simulates them once more and stops if one no longer fits on an
  existing node, so a destination relabelled or tainted while the replacements started, or a pod that bound before
  the taint, is caught before any pod is evicted. Today the queue deletes the sources once the replacements are initialized. The new nodes the
  pods need are matched to the move's launches by NodePool, template labels and requirements, where today's
  validation compares only their number and instance types. Today none of these is rechecked, so a drifted static node whose pods need a label the new
  template dropped is replaced and its pods are left pending. A static move also stops when its pods would need a
  dynamic NodePool's new node: it plans none. The destinations check claims the nodes it places pods on, so these
  moves no longer run alongside a move that uses the same free capacity.
- **A move removes only empty nodes.** Today a move deletes its sources' NodeClaims once its replacements are
  initialized, and the termination controller evicts their pods after the last check. Now the move evicts them
  itself, in step 2, through the same drain and eviction queue (`Terminator.Drain`, DaemonSet pods left for the
  termination controller), while it can still stop, and deletes each source in step 3 as soon as it is empty.
  Today's steps 1 and 2 are one step: the checks run once, then the move closes its sources, launches and marks
  them deleting, so a pod that bound before the taint is found before step 2, after the launch. Each step's stop:
  - before step 2, or partway through it: the sources the move hasn't deleted are reopened. Their pods come off
    the eviction queue (`terminator.Queue.Remove`), the termination-timestamp annotation and `Drained` come off
    their NodeClaims, and the taint and DisruptionReason come off. Evicted pods stay where kube-scheduler bound
    them, and the replacements stay, for emptiness to remove if they are empty;
  - a do-not-disrupt pod that appears during a drain with no deadline stops the move, since the node would never
    empty;
  - a drain with no deadline gives up after `--disruption-drain-timeout` (`DISRUPTION_DRAIN_TIMEOUT`, 15 minutes by
    default; 0 never gives up): a PDB can block a graceful drain indefinitely. The node is reopened and is not a
    candidate for the same duration. `karpenter_voluntary_disruption_drains_abandoned_total` counts these;
  - a source another controller deletes during the drain is left to it, with its taint and queued evictions;
  - a source that is NotReady and whose instance is gone is deleted at once, as the termination controller does.
  Deadlines: a graceful move's drain has none (the NodeClaim's terminationGracePeriod applies to its deletion). An
  eventual move's drain is bounded by the NodeClaim's terminationGracePeriod, and a repair move's by its policy's
  bound, from when the drain starts, which today is when the NodeClaim is deleted: the queue stamps the annotation
  then. A multi-node move deletes each source as soon as it is empty. After a restart, a source whose drain had
  started and that is still tainted is drained again as a move of its own and marked deleting before budgets are
  counted, and its checks before step 2 (empty, destinations) run again before it evicts more; one whose taint is gone
  is reopened. A stopped move that can't reopen its sources (API errors) stays in the queue and retries the reopen, so
  the next pass doesn't take them for a drain a restart interrupted. The NodeClaim's deletionTimestamp is now set when the node is
  empty, not when the drain starts; `DisruptionTerminating` events and the disruption counters move to the start of
  the drain; the queue counts `NodesDrainedTotal` and sets `Drained` itself, so the termination controller doesn't
  wait `MinDrainTime` a second time; and the termination controller's duration metrics no longer include the drain
  for Karpenter's own removals (`karpenter_voluntary_disruption_drain_duration_seconds` measures it). Static
  scale-down still deletes NodeClaims directly.
- **Legacy repair is a disruption method.** With `--legacy-node-repair`, the node.health controller no longer
  deletes unhealthy NodeClaims itself. `LegacyRepair` builds a terminate-first move for each node past its toleration,
  which the executor admits against the NodePool's Unhealthy budgets (a budget must name the Unhealthy reason to
  apply, as for repair; the old controller ignored budgets), and checks for its sources, budget, the 20% unhealthy
  cutoff, its pods' destinations (on existing nodes or the NodeClaims provisioning would launch) and its pods. It
  drains at once, as before. A NodeClaim without a NodePool, which the controller deleted, is left alone: it has no
  budget or limits, so it can't be a move's source.
- **Drift and repair replacements check limits.** A move that replaces a node stops before step 1 if a NodePool it
  launches in is over its limits, where today the launch fails after the taint. Such moves now wait for
  other moves that launch in the same NodePool.
- **The back-off check.** Drift and static drift moves stop if their NodePool entered drift back-off after they were
  planned, for example because an earlier static drift move in the same pool failed to launch.
- **Static room is a check.** Static drift moves, and repair moves that launch a static replacement, stop before step
  1 if the static NodePool has no room under its node limit.
- **One move per empty node, run together.** Emptiness used to delete all of a pass's empty nodes in one command. Now
  each node is its own move, so the decision metrics (`DecisionsPerformedTotal`, `NodepoolDecisionsPerformed`) count
  one decision per node. The moves run in parallel as far as the budget allows. A node that changed during the wait
  drops out alone, as before.
- **Emptiness emits ConsolidationRejected.** A stopped emptiness move now emits ConsolidationRejected events naming
  the failing check, as single-node and multi-node consolidation moves do.
- **Checks publish nothing.** Rechecking a move publishes no Blocked or Unconsolidatable events and sets no budget
  metrics; planning still does.
- **Multi-node candidate events.** Multi-node consolidation narrows a replacement that repeats a source's instance
  type before it builds the move, so it emits ConsolidationCandidate events only for moves it keeps, with their
  narrowed savings.
- **Static reservations at execution.** The node count is reserved in step 1, not while planning.
- **Reboots at execution.** The reboot is handed off when the move executes, not while repair plans it.
- **Moves execute as they are generated.** The moves of repair, drift and emptiness start executing while
  multi-node and single-node consolidation still generate, and consolidation plans only against the budget and nodes
  those moves leave (see "A pass of each copy"). Today emptiness acts alone when it finds empty nodes, and
  consolidation waits for the next pass; here a NodePool with budget left gets consolidation in the same pass, and one
  whose budget the first round uses up gets none. A consolidation move that saves more than an empty-node delete no
  longer takes budget from it.
- **Each move waits its own delay.** A move's 15s wait starts when it is generated, not when the whole plan has been
  generated.
- **Consolidation generation is bounded.** Emptiness, multi-node and single-node consolidation share a time
  budget per pass (`ConsolidationTimeBudget`, 30s), where today multi-node has a minute and single-node three minutes
  each, and a method the budget stops resumes there in the next pass (see "A pass of each copy"). As today,
  single-node and multi-node consolidation skip the search while the cluster's consolidated state hasn't changed since
  they last found nothing (for up to 5 minutes, as `ConsolidationState` forces a search at least that often). A search
  the budget stopped doesn't count as finding nothing: it doesn't mark the cluster consolidated, so the next pass
  resumes it.
- **EvaluationDurationSeconds** times a method's `Generate`, which no longer includes the 15s validation wait.
- **Nominations come from the move's actions.** A disruption move nominates only the existing nodes its own pods are
  bound to, not every node its simulation placed pending pods on, and emits no scheduling-failure events for the
  simulation's other pods. When some of a move's sources fail to be tainted, the move also stops nominating the
  destinations of those sources' pods.
- **Two launch prices, named for their use.** A move's savings are its sources' price minus `CheapestLaunchCost` of
  its launches: each new node at its cheapest launchable, compatible offering across all its instance types. Today's
  savings priced only the first instance type option. A rule that caps what a move may launch uses `MaxLaunchCost`:
  each new node at its dearest launchable, compatible offering across all its instance types and capacity types,
  since a launch that allows spot and on-demand falls back to on-demand when spot runs out.

## Decisions to revisit

- **Checks don't read one snapshot.** Each check reads the cluster as it is when it runs, so a step's checks read
  it at slightly different times. Generators still read live cluster state, as today's
  simulation does, and the scheduling simulation reads its own. Parallel planners will need every stage to read one
  consistent view, and capacity reservations on destination nodes (so two moves can share one).
- **Inputs without change signals.** Offerings' availability and instance types change in the cloud provider without
  notice between pricing refreshes. The checks read them as the cloud provider reports them at each check; an
  offering that becomes unavailable after the check before step 1 makes the launch fail and the move roll back, as today.
- **Gangs** need a transaction (launch all N or delete the ones that launched). Nothing here handles them.

## Options

`planner.Options` configures the planner; `DefaultOptions()` gives the defaults below. The operator reads the
environment variables once at startup (`planner.OptionsFromEnv`), logs the options it ends up with, and fails to start
if a value doesn't parse. Unset or empty variables keep the default.

| Option | Default | Environment variable | What it does |
|---|---|---|---|
| `ConsolidationTimeBudget` | `30s` | `PLANNER_CONSOLIDATION_TIME_BUDGET` | How long emptiness, multi-node and single-node consolidation may generate in each consolidation pass, together, on the real clock (a Go duration; `0` means no bound). A method the budget stops keeps what it found and resumes where it stopped in the next pass. |
| `ParallelGeneration` | `true` | `PLANNER_PARALLEL_GENERATION` | Whether multi-node and single-node consolidation generate at once (`true`) or one after the other (`false`), within the pass's time budget. |

The rest is fixed: provisioning always acts first, the consolidation copy always plans every method's moves together
and checks predicates instead of validating, and consolidation moves wait 15s before first
being checked.

## Running the tests

```
go test ./pkg/controllers/planner/...
go test ./pkg/controllers/disruption/ ./pkg/controllers/provisioning/...
```
