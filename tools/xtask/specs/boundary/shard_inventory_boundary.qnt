// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How `check-tests` joins the inventories of the two shards of `check-tests-workspace` (#2177).
//
// Each shard builds one half of the test executables and leaves an inventory of what it built. No
// job builds both halves, so a half that is lost, short or mixed up must stop `check-tests`. The
// executables are those of the small workspace in `tools/xtask/tests/merge_group_split/`.
//
// Pekko: no counterpart.
module shard_inventory_rules {
  // fraktor-added: the test executables of the workspace: package and target.
  type Target =
    | PlainUnit
    | WideUnit
    | WideFirst
    | HeldOnly
    | HeldIntegration
    | PlainFirst
    | PlainIntegration

  // fraktor-added: the two jobs of the matrix.
  type Shard = Shard1 | Shard2

  // fraktor-added: what a job left in its artifact.
  type Evidence = NoInventory | Inventory(Set[Target])

  // fraktor-added: what `check-tests` answers. `Waiting` stands for not asked yet.
  type Verdict = Waiting | Complete | Absent | Unplanned | Missing

  // fraktor-added: what goes into the join, and what comes out.
  type Contract = { first: Evidence, second: Evidence, verdict: Verdict, joined: Set[Target] }

  // fraktor-added: every test executable that `cargo test --workspace` builds.
  pure val TODAY: Set[Target] = Set(
    PlainUnit, WideUnit, WideFirst, HeldOnly, HeldIntegration, PlainFirst, PlainIntegration
  )

  // fraktor-added: the half of one shard, by the split of `merge_group_split.qnt`: shard 1 has the
  // unit tests of the libraries.
  pure def halfOf(shard: Shard): Set[Target] =
    match shard {
      | Shard1 => Set(PlainUnit, WideUnit, WideFirst)
      | Shard2 => Set(HeldOnly, HeldIntegration, PlainFirst, PlainIntegration)
    }

  // fraktor-added: whether both shards left exactly their half.
  pure def bothWhole(c: Contract): bool = and {
    c.first == Inventory(halfOf(Shard1)),
    c.second == Inventory(halfOf(Shard2)),
  }

  // fraktor-added: only two whole halves join, and together they are the workspace.
  pure def contractHolds(c: Contract): bool = and {
    c.verdict != Waiting implies (c.verdict == Complete iff bothWhole(c)),
    c.verdict == Complete implies c.joined == TODAY,
    c.verdict != Complete implies c.joined == Set(),
    c.verdict != Waiting implies
      (c.verdict == Absent iff (c.first == NoInventory or c.second == NoInventory)),
  }
}

module shard_inventory_boundary {
  import shard_inventory_rules.*

  // fraktor-added: how an inventory differs from the half of its shard.
  type Edit = Keep | Lose | Gain

  // fraktor-added: one record, whose contract holds the evidence and the answer.
  type State = { seen: Contract }

  // fraktor-added: the call that a replay makes, with its arguments.
  type Action =
    | Init
    | Leave({ shard: Shard, listed: Set[Target] })
    | LeaveNothing({ shard: Shard })
    | Join
    | MutantHalfIsEnough
    | MutantLossUnseen

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: before a job ended.
  pure val initial: State = {
    seen: { first: NoInventory, second: NoInventory, verdict: Waiting, joined: Set() },
  }

  // fraktor-added: the inventory of a shard that lost or gained one executable.
  pure def edited(shard: Shard, edit: Edit, target: Target): Set[Target] =
    match edit {
      | Keep => halfOf(shard)
      | Lose => halfOf(shard).exclude(Set(target))
      | Gain => halfOf(shard).union(Set(target))
    }

  // fraktor-added: a new artifact of one shard asks for a new answer.
  pure def withEvidence(c: Contract, shard: Shard, evidence: Evidence): Contract =
    match shard {
      | Shard1 => { ...c, first: evidence, verdict: Waiting, joined: Set() }
      | Shard2 => { ...c, second: evidence, verdict: Waiting, joined: Set() }
    }

  // fraktor-added: the executables in an artifact, none when there is no artifact.
  pure def listedIn(evidence: Evidence): Set[Target] =
    match evidence {
      | Inventory(listed) => listed
      | NoInventory => Set()
    }

  // fraktor-added: `inventory_verdict`, by the first difference that it names.
  pure def verdictOf(first: Evidence, second: Evidence): Verdict = {
    val lists1 = listedIn(first)
    val lists2 = listedIn(second)
    if (first == NoInventory or second == NoInventory) Absent
    else if (lists1.exclude(halfOf(Shard1)).union(lists2.exclude(halfOf(Shard2))) != Set()) Unplanned
    else if (halfOf(Shard1).exclude(lists1).union(halfOf(Shard2).exclude(lists2)) != Set()) Missing
    else Complete
  }

  // fraktor-added: the inventory of the workspace is written only for `Complete`.
  pure def join(c: Contract): Contract = {
    val verdict = verdictOf(c.first, c.second)
    val both = listedIn(c.first).union(listedIn(c.second))
    { ...c, verdict: verdict, joined: if (verdict == Complete) both else Set() }
  }

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: a shard uploads the inventory of what it built.
  action leave(shard: Shard, listed: Set[Target]): bool = all {
    state' = { seen: withEvidence(state.seen, shard, Inventory(listed)) },
    lastAction' = Leave({ shard: shard, listed: listed }),
  }

  // fraktor-added: a shard ends without an artifact.
  action leaveNothing(shard: Shard): bool = all {
    state' = { seen: withEvidence(state.seen, shard, NoInventory) },
    lastAction' = LeaveNothing({ shard: shard }),
  }

  // fraktor-added: `check-inventory --merge-shards`.
  action joinBoth: bool = all { state' = { seen: join(state.seen) }, lastAction' = Join }

  // fraktor-added: every artifact of either shard, and the join at any time.
  action step: bool = {
    nondet shard = Set(Shard1, Shard2).oneOf()
    nondet edit = Set(Keep, Lose, Gain).oneOf()
    nondet target = TODAY.oneOf()
    any {
      leave(shard, edited(shard, edit, target)),
      leaveNothing(shard),
      joinBoth,
    }
  }

  // fraktor-added: negative control, a join that takes the artifact it finds for the whole.
  action mutantHalfIsEnough: bool = all {
    state' = { seen: { ...state.seen, verdict: Complete, joined: listedIn(state.seen.first) } },
    lastAction' = MutantHalfIsEnough,
  }

  // fraktor-added: negative control, a join that compares nothing with the plan.
  action mutantLossUnseen: bool = all {
    state.seen.first != NoInventory,
    state.seen.second != NoInventory,
    state' = {
      seen: {
        ...state.seen, verdict: Complete,
        joined: listedIn(state.seen.first).union(listedIn(state.seen.second)),
      },
    },
    lastAction' = MutantLossUnseen,
  }

  // fraktor-added: no test executable of the workspace is absent from a joined inventory.
  val nothingIsLost: bool = state.seen.verdict == Complete implies TODAY.subseteq(state.seen.joined)

  // fraktor-added: the contract at every step.
  val invariant: bool = and { nothingIsLost, contractHolds(state.seen) }

  // fraktor-added: two whole halves join in either order of the jobs.
  run wholeHalvesJoinTest = init
    .then(leave(Shard2, halfOf(Shard2)))
    .then(leave(Shard1, halfOf(Shard1)))
    .then(joinBoth).expect(state.seen.verdict == Complete and state.seen.joined == TODAY and invariant)

  // fraktor-added: one artifact is not enough, whichever shard it is of.
  run absentInventoryTest = init
    .then(joinBoth).expect(state.seen.verdict == Absent and invariant)
    .then(leave(Shard1, halfOf(Shard1)))
    .then(joinBoth).expect(state.seen.verdict == Absent and invariant)
    .then(leave(Shard2, halfOf(Shard2)))
    .then(leaveNothing(Shard1))
    .then(joinBoth).expect(state.seen.verdict == Absent and invariant)

  // fraktor-added: one executable less in either artifact.
  run missingTargetTest = init
    .then(leave(Shard1, edited(Shard1, Lose, WideFirst)))
    .then(leave(Shard2, halfOf(Shard2)))
    .then(joinBoth).expect(state.seen.verdict == Missing and invariant)
    .then(leave(Shard1, halfOf(Shard1)))
    .then(leave(Shard2, edited(Shard2, Lose, PlainIntegration)))
    .then(joinBoth).expect(state.seen.verdict == Missing and invariant)

  // fraktor-added: an executable of the other half, also when the union is the whole workspace.
  run unplannedTargetTest = init
    .then(leave(Shard1, edited(Shard1, Gain, HeldOnly)))
    .then(leave(Shard2, halfOf(Shard2)))
    .then(joinBoth).expect(state.seen.verdict == Unplanned and invariant)
    .then(leave(Shard2, edited(Shard2, Lose, HeldOnly)))
    .then(joinBoth).expect(state.seen.verdict == Unplanned and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantHalfIsEnoughTest = init
    .then(leave(Shard1, halfOf(Shard1)))
    .then(mutantHalfIsEnough).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantLossUnseenTest = init
    .then(leave(Shard1, halfOf(Shard1)))
    .then(leave(Shard2, edited(Shard2, Lose, HeldOnly)))
    .then(mutantLossUnseen).expect(not(invariant))
}
