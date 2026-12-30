// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How `check-tests` joins the inventories of the shards of `check-tests-workspace` (#2177).
//
// `matrix-plan` gives the number of shards. Each shard builds one part of the test executables and
// leaves an inventory of what it built. No job builds all parts, so a part that is lost, short or
// mixed up must stop `check-tests`. The executables are those of the small workspace in
// `tools/xtask/tests/merge_group_split/`. The model has one, two and four shards; the parts of
// eight and sixteen are checked by `merge_group_split.qnt`.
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

  // fraktor-added: what `check-tests` answers. `Waiting` stands for not asked yet.
  type Verdict = Waiting | Complete | Absent | Unplanned | Missing

  // fraktor-added: what goes into the join, and what comes out. `left` has the inventory of each
  // shard that left one.
  type Contract = { shards: int, left: int -> Set[Target], verdict: Verdict, joined: Set[Target] }

  // fraktor-added: every test executable that `cargo test --workspace` builds.
  pure val TODAY: Set[Target] = Set(
    PlainUnit, WideUnit, WideFirst, HeldOnly, HeldIntegration, PlainFirst, PlainIntegration
  )

  // fraktor-added: the numbers of shards of the model.
  pure val SIZES: Set[int] = Set(1, 2, 4)

  // fraktor-added: the part of each shard, for each number of shards, by the split of
  // `merge_group_split.qnt`. One shard has everything.
  pure val PARTS: int -> (int -> Set[Target]) = Map(
    1 -> Map(1 -> TODAY),
    2 -> Map(
      1 -> Set(PlainUnit, WideUnit, WideFirst),
      2 -> Set(HeldOnly, HeldIntegration, PlainFirst, PlainIntegration)
    ),
    4 -> Map(
      1 -> Set(PlainUnit, WideUnit),
      2 -> Set(WideFirst, HeldOnly, PlainFirst),
      3 -> Set(HeldIntegration),
      4 -> Set(PlainIntegration)
    )
  )

  // fraktor-added: only whole parts of all shards join, and together they are the workspace.
  pure def contractHolds(c: Contract): bool = and {
    c.verdict != Waiting implies (c.verdict == Complete iff c.left == PARTS.get(c.shards)),
    c.verdict == Complete implies c.joined == TODAY,
    c.verdict != Complete implies c.joined == Set(),
    c.verdict != Waiting implies
      (c.verdict == Absent iff c.left.keys() != PARTS.get(c.shards).keys()),
  }
}

module shard_inventory_boundary {
  import shard_inventory_rules.*

  // fraktor-added: how an inventory differs from the part of its shard.
  type Edit = Keep | Lose | Gain

  // fraktor-added: one record, whose contract holds the inventories and the answer.
  type State = { seen: Contract }

  // fraktor-added: the call that a replay makes, with its arguments.
  type Action =
    | Init
    | Plan({ shards: int })
    | Leave({ shard: int, listed: Set[Target] })
    | LeaveNothing({ shard: int })
    | Join
    | MutantOneIsEnough
    | MutantLossUnseen
    | MutantCountUnseen

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: the matrix with `shards` shards, before a job ended.
  pure def planned(shards: int): State =
    { seen: { shards: shards, left: Map(), verdict: Waiting, joined: Set() } }

  // fraktor-added: the inventory of a shard that lost or gained one executable.
  pure def edited(part: Set[Target], edit: Edit, target: Target): Set[Target] =
    match edit {
      | Keep => part
      | Lose => part.exclude(Set(target))
      | Gain => part.union(Set(target))
    }

  // fraktor-added: the inventories without that of one shard.
  pure def without(left: int -> Set[Target], shard: int): int -> Set[Target] =
    left.keys().exclude(Set(shard)).mapBy(other => left.get(other))

  // fraktor-added: every executable that an inventory lists.
  pure def listedIn(left: int -> Set[Target]): Set[Target] =
    left.keys().map(shard => left.get(shard)).flatten()

  // fraktor-added: `inventory_verdict`, by the first difference that it names.
  pure def verdictOf(left: int -> Set[Target], parts: int -> Set[Target]): Verdict =
    if (left.keys() != parts.keys()) Absent
    else if (left.keys().exists(shard => not(left.get(shard).subseteq(parts.get(shard))))) Unplanned
    else if (left != parts) Missing
    else Complete

  // fraktor-added: the inventory of the workspace is written only for `Complete`.
  pure def join(c: Contract): Contract = {
    val verdict = verdictOf(c.left, PARTS.get(c.shards))
    { ...c, verdict: verdict, joined: if (verdict == Complete) listedIn(c.left) else Set() }
  }

  // fraktor-added: starts with two shards.
  action init: bool = all { state' = planned(2), lastAction' = Init }

  // fraktor-added: `matrix-plan` starts a matrix, which has no artifact yet.
  action plan(shards: int): bool = all {
    state' = planned(shards),
    lastAction' = Plan({ shards: shards }),
  }

  // fraktor-added: a shard uploads the inventory of what it built, so there is no answer any more.
  action leave(shard: int, listed: Set[Target]): bool = all {
    state' = {
      seen: { ...state.seen, left: state.seen.left.put(shard, listed), verdict: Waiting, joined: Set() },
    },
    lastAction' = Leave({ shard: shard, listed: listed }),
  }

  // fraktor-added: a shard ends without an artifact.
  action leaveNothing(shard: int): bool = all {
    state' = {
      seen: { ...state.seen, left: without(state.seen.left, shard), verdict: Waiting, joined: Set() },
    },
    lastAction' = LeaveNothing({ shard: shard }),
  }

  // fraktor-added: `check-inventory --merge-shards`.
  action joinAll: bool = all { state' = { seen: join(state.seen) }, lastAction' = Join }

  // fraktor-added: every artifact of any shard, and the join at any time. The number of shards is
  // set before the first artifact.
  action step: bool = {
    nondet shards = SIZES.oneOf()
    nondet shard = PARTS.get(state.seen.shards).keys().oneOf()
    nondet edit = Set(Keep, Lose, Gain).oneOf()
    nondet target = TODAY.oneOf()
    any {
      all { state.seen.left.keys() == Set(), plan(shards) },
      leave(shard, edited(PARTS.get(state.seen.shards).get(shard), edit, target)),
      leaveNothing(shard),
      joinAll,
    }
  }

  // fraktor-added: negative control, a join that takes the artifacts it finds for the whole.
  action mutantOneIsEnough: bool = all {
    state' = { seen: { ...state.seen, verdict: Complete, joined: listedIn(state.seen.left) } },
    lastAction' = MutantOneIsEnough,
  }

  // fraktor-added: negative control, a join that compares nothing with the plan.
  action mutantLossUnseen: bool = all {
    state.seen.left.keys() == PARTS.get(state.seen.shards).keys(),
    state' = { seen: { ...state.seen, verdict: Complete, joined: listedIn(state.seen.left) } },
    lastAction' = MutantLossUnseen,
  }

  // fraktor-added: negative control, a join that always takes the parts of two shards.
  action mutantCountUnseen: bool = all {
    state' = {
      seen: {
        ...state.seen, verdict: verdictOf(state.seen.left, PARTS.get(2)), joined: Set(),
      },
    },
    lastAction' = MutantCountUnseen,
  }

  // fraktor-added: no test executable of the workspace is absent from a joined inventory.
  val nothingIsLost: bool = state.seen.verdict == Complete implies TODAY.subseteq(state.seen.joined)

  // fraktor-added: the contract at every step.
  val invariant: bool = and { nothingIsLost, contractHolds(state.seen) }

  // fraktor-added: two whole parts join in either order of the jobs.
  run wholePartsJoinTest = init
    .then(leave(2, PARTS.get(2).get(2)))
    .then(leave(1, PARTS.get(2).get(1)))
    .then(joinAll).expect(state.seen.verdict == Complete and state.seen.joined == TODAY and invariant)

  // fraktor-added: one shard has the whole workspace, and four join only with the last of them.
  run everyNumberOfShardsJoinsTest = init
    .then(plan(1))
    .then(leave(1, TODAY))
    .then(joinAll).expect(state.seen.verdict == Complete and state.seen.joined == TODAY and invariant)
    .then(plan(4))
    .then(leave(1, PARTS.get(4).get(1)))
    .then(leave(2, PARTS.get(4).get(2)))
    .then(leave(3, PARTS.get(4).get(3)))
    .then(joinAll).expect(state.seen.verdict == Absent and invariant)
    .then(leave(4, PARTS.get(4).get(4)))
    .then(joinAll).expect(state.seen.verdict == Complete and state.seen.joined == TODAY and invariant)

  // fraktor-added: the parts of two shards are not those of four.
  run partsOfAnotherNumberTest = init
    .then(plan(4))
    .then(leave(1, PARTS.get(2).get(1)))
    .then(leave(2, PARTS.get(2).get(2)))
    .then(joinAll).expect(state.seen.verdict == Absent and invariant)
    .then(leave(3, Set()))
    .then(leave(4, Set()))
    .then(joinAll).expect(state.seen.verdict == Unplanned and invariant)

  // fraktor-added: one artifact is not enough, whichever shard it is of.
  run absentInventoryTest = init
    .then(joinAll).expect(state.seen.verdict == Absent and invariant)
    .then(leave(1, PARTS.get(2).get(1)))
    .then(joinAll).expect(state.seen.verdict == Absent and invariant)
    .then(leave(2, PARTS.get(2).get(2)))
    .then(leaveNothing(1))
    .then(joinAll).expect(state.seen.verdict == Absent and invariant)

  // fraktor-added: one executable less in either artifact.
  run missingTargetTest = init
    .then(leave(1, edited(PARTS.get(2).get(1), Lose, WideFirst)))
    .then(leave(2, PARTS.get(2).get(2)))
    .then(joinAll).expect(state.seen.verdict == Missing and invariant)
    .then(leave(1, PARTS.get(2).get(1)))
    .then(leave(2, edited(PARTS.get(2).get(2), Lose, PlainIntegration)))
    .then(joinAll).expect(state.seen.verdict == Missing and invariant)

  // fraktor-added: an executable of another part, also when the union is the whole workspace.
  run unplannedTargetTest = init
    .then(leave(1, edited(PARTS.get(2).get(1), Gain, HeldOnly)))
    .then(leave(2, PARTS.get(2).get(2)))
    .then(joinAll).expect(state.seen.verdict == Unplanned and invariant)
    .then(leave(2, edited(PARTS.get(2).get(2), Lose, HeldOnly)))
    .then(joinAll).expect(state.seen.verdict == Unplanned and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantOneIsEnoughTest = init
    .then(leave(1, PARTS.get(2).get(1)))
    .then(mutantOneIsEnough).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantLossUnseenTest = init
    .then(leave(1, PARTS.get(2).get(1)))
    .then(leave(2, edited(PARTS.get(2).get(2), Lose, HeldOnly)))
    .then(mutantLossUnseen).expect(not(invariant))

  // fraktor-added: the third negative control breaks the contract.
  run mutantCountUnseenTest = init
    .then(plan(1))
    .then(leave(1, TODAY))
    .then(mutantCountUnseen).expect(not(invariant))
}
