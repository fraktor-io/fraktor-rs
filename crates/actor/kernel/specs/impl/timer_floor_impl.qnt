// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The floor of the executor's receive timeouts (#2322): a time that is never later
// than a deadline in the executor's index. A look at the index is skipped while the
// clock has not reached the floor. Every deadline that enters the index lowers the
// floor, and a look sets it to the earliest deadline left. A timeout that is turned
// off leaves the floor too low, which costs one more look.
//
// An actor sets or turns off its timeout while it handles a message. The run that
// hands it the message begins with a look, so `reserve` and `turnOff` do as well.
//
// Time is counted in ticks, and the clock stands on tick boundaries. How a delay is
// rounded to a tick is in ../interface/executor_timer_deadline_contract.qnt.
//
// `init` is any state that keeps the invariant, so `quint verify` proves it by
// induction in one step, for walks of any length. A replay starts at `start`.
//
// | spec | Rust |
// |---|---|
// | `reserve` | `run_one`, up to `sync_receive_timeout_index` with `TimerFloor::lower` |
// | `turnOff` | `run_one`, up to `sync_receive_timeout_index` without a deadline |
// | `look` | `fire_timers_due_by`, with `may_be_due` and `next_timer_to_floor` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the floor
// is written only under the executor's lock, together with the index, so there is no
// state between the two. No callback runs and no value drops there.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:74-78, actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:95-102, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:90-103, actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:144-165
// Differences: `index` and `floor` have no counterpart in Pekko, where each receive timeout is a task on
// the wheel. Recorded in docs/pekko-differences/36-deadline-table-per-system.yaml.
module timer_floor_impl {
  import timer_floor_rules as contract from "../boundary/timer_floor_boundary"

  // fraktor-added: two actors, so that one deadline can hide the other.
  pure val ACTORS = Set(0, 1)

  // fraktor-added: delays in ticks. A later one can follow an earlier one.
  pure val DELAYS = Set(1, 2, 3)

  // fraktor-added: how far the clock moves in one step, in ticks.
  pure val ADVANCES = Set(1, 2)

  // fraktor-added: `TimerFloor` of the executor. `NoDeadline` is `TimerFloor::NONE`.
  type Floor = NoDeadline | At(int)

  // fraktor-added: one record. `delivered` counts the timeouts of each actor for the replay.
  type State = {
    now: int,
    index: int -> contract::Wait,
    floor: Floor,
    delivered: int -> int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a system whose actors have set no timeout.
  pure val initial: State = {
    now: 0,
    index: ACTORS.mapBy(_ => contract::Idle),
    floor: NoDeadline,
    delivered: ACTORS.mapBy(_ => 0),
    seen: contract::fresh(ACTORS),
  }

  // fraktor-added: `TimerFloor::lower` for the row of one actor.
  pure def lowered(floor: Floor, wait: contract::Wait): Floor =
    match wait {
      | Idle => floor
      | WaitsUntil(at) => match floor {
        | NoDeadline => At(at)
        | At(least) => if (at < least) At(at) else floor
      }
    }

  // fraktor-added: the earliest deadline of the index, as `next_timer_to_floor` sets it.
  pure def earliest(index: int -> contract::Wait): Floor =
    ACTORS.fold(NoDeadline, (floor, actor) => lowered(floor, index.get(actor)))

  // fraktor-added: `TimerFloor::may_be_due`.
  pure def mayBeDue(floor: Floor, now: int): bool =
    match floor {
      | NoDeadline => false
      | At(least) => least <= now
    }

  // fraktor-added: the floor is never later than the deadline of a row.
  pure def coversEveryRow(s: State): bool =
    ACTORS.forall(actor => match s.index.get(actor) {
      | Idle => true
      | WaitsUntil(at) => mayBeDue(s.floor, at)
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:74-78
  pure def reserved(s: State, actor: int, delay: int, floor: Floor): State = {
    ...s,
    index: s.index.set(actor, contract::WaitsUntil(s.now + delay)),
    floor: floor,
    seen: contract::books(s.seen, actor, s.now + delay),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  pure def looked(s: State): State = {
    pure val looks = mayBeDue(s.floor, s.now)
    pure val served = ACTORS.filter(actor => looks and contract::isDue(s.index.get(actor), s.now))
    pure val left = ACTORS.mapBy(actor => if (served.contains(actor)) contract::Idle else s.index.get(actor))
    {
      now: s.now,
      index: left,
      floor: if (looks) earliest(left) else s.floor,
      delivered: ACTORS.mapBy(actor => s.delivered.get(actor) + (if (served.contains(actor)) 1 else 0)),
      seen: contract::looks(s.seen, s.now, served),
    }
  }

  // fraktor-added: the first state of a replay.
  action start: bool = state' = initial

  // fraktor-added: any state that keeps the invariant. No step reads `delivered`, so it starts at 0.
  action anywhere: bool = {
    nondet now = Int.oneOf()
    nondet waiting = ACTORS.powerset().oneOf()
    nondet first = Int.oneOf()
    nondet second = Int.oneOf()
    nondet hasFloor = Bool.oneOf()
    nondet least = Int.oneOf()
    val index = ACTORS.mapBy(actor =>
      if (waiting.contains(actor)) contract::WaitsUntil(if (actor == 0) first else second) else contract::Idle)
    val s: State = {
      now: now,
      index: index,
      floor: if (hasFloor) At(least) else NoDeadline,
      delivered: ACTORS.mapBy(_ => 0),
      seen: { waits: index, missed: false, early: false },
    }
    all { coversEveryRow(s), state' = s }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:74-78
  action reserve(actor: int, delay: int): bool = {
    val s = looked(state)
    state' = reserved(s, actor, delay, lowered(s.floor, contract::WaitsUntil(s.now + delay)))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:95-102
  action turnOff(actor: int): bool = {
    val s = looked(state)
    state' = { ...s, index: s.index.set(actor, contract::Idle), seen: contract::turnsOff(s.seen, actor) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  action look: bool = state' = looked(state)

  // fraktor-added: the clock moves on.
  action advance(by: int): bool = state' = { ...state, now: state.now + by }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet actor = ACTORS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet by = ADVANCES.oneOf()
    any { reserve(actor, delay), turnOff(actor), look, advance(by) }
  }

  // fraktor-added: negative control, a deadline enters the index and leaves the floor where it was.
  action mutantReserveKeepsFloor(actor: int, delay: int): bool = {
    val s = looked(state)
    state' = reserved(s, actor, delay, s.floor)
  }

  // fraktor-added: negative control, a later deadline raises the floor over an earlier one.
  action mutantReserveRaisesFloor(actor: int, delay: int): bool =
    state' = reserved(looked(state), actor, delay, At(state.now + delay))

  // fraktor-added: negative control, a look forgets the deadlines that are left.
  action mutantLookClearsFloor: bool =
    state' = { ...looked(state), floor: if (mayBeDue(state.floor, state.now)) NoDeadline else state.floor }

  // fraktor-added: the walks of `mutantReserveKeepsFloor`.
  action mutantStepReserveKeepsFloor: bool = {
    nondet actor = ACTORS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet by = ADVANCES.oneOf()
    any { mutantReserveKeepsFloor(actor, delay), turnOff(actor), look, advance(by) }
  }

  // fraktor-added: the walks of `mutantReserveRaisesFloor`.
  action mutantStepReserveRaisesFloor: bool = {
    nondet actor = ACTORS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet by = ADVANCES.oneOf()
    any { mutantReserveRaisesFloor(actor, delay), turnOff(actor), look, advance(by) }
  }

  // fraktor-added: the walks of `mutantLookClearsFloor`.
  action mutantStepLookClearsFloor: bool = {
    nondet actor = ACTORS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet by = ADVANCES.oneOf()
    any { reserve(actor, delay), turnOff(actor), mutantLookClearsFloor, advance(by) }
  }

  // fraktor-added: a look at or after a deadline finds it.
  val floorCoversEveryRow: bool = coversEveryRow(state)

  // fraktor-added: the index holds what the actors wait for.
  val indexHoldsEveryWait: bool = state.index == state.seen.waits

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:90-103
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    floorCoversEveryRow,
    indexHoldsEveryWait,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:90-103
  run floorFollowsTheTimeoutTest = start
    .then(reserve(0, 2)).expect(state.floor == At(2) and invariant)
    .then(advance(1)).then(look).expect(state.floor == At(2) and state.delivered.get(0) == 0 and invariant)
    .then(advance(1)).then(look).expect(state.floor == NoDeadline and state.delivered.get(0) == 1 and invariant)

  // fraktor-added: a look sets the floor to the deadline of the other actor.
  run aLookKeepsTheNextDeadlineTest = start
    .then(reserve(0, 1)).then(reserve(1, 3)).expect(state.floor == At(1) and invariant)
    .then(advance(1)).then(look).expect(state.floor == At(3) and state.delivered.get(0) == 1 and invariant)
    .then(advance(2)).then(look).expect(state.floor == NoDeadline and state.delivered.get(1) == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:144-165
  run aTimeoutTurnedOffLeavesTheFloorTest = start
    .then(reserve(0, 1)).then(turnOff(0)).expect(state.floor == At(1) and invariant)
    .then(advance(1)).then(look).expect(state.floor == NoDeadline and state.delivered.get(0) == 0 and invariant)

  // fraktor-added: the run in which an actor sets its timeout delivers the one of the other actor.
  run aRunBeginsWithALookTest = start
    .then(reserve(0, 1)).then(advance(1)).then(reserve(1, 2))
    .expect(state.floor == At(3) and state.delivered.get(0) == 1 and invariant)

  // fraktor-added: the negative control hides the only deadline.
  run mutantReserveKeepsFloorTest = start
    .then(mutantReserveKeepsFloor(0, 1)).expect(not(floorCoversEveryRow) and not(invariant))
    .then(advance(1)).then(look).expect(state.delivered.get(0) == 0 and state.seen.missed)

  // fraktor-added: the negative control hides the earlier deadline.
  run mutantReserveRaisesFloorTest = start
    .then(mutantReserveRaisesFloor(0, 1)).then(mutantReserveRaisesFloor(1, 3))
    .expect(not(floorCoversEveryRow) and not(invariant))
    .then(advance(1)).then(look).expect(state.delivered.get(0) == 0 and state.seen.missed)

  // fraktor-added: the negative control hides the deadline that is left.
  run mutantLookClearsFloorTest = start
    .then(reserve(0, 1)).then(reserve(1, 2)).then(advance(1)).then(mutantLookClearsFloor)
    .expect(state.delivered.get(0) == 1 and not(floorCoversEveryRow) and not(invariant))
    .then(advance(1)).then(look).expect(state.delivered.get(1) == 0 and state.seen.missed)
}
