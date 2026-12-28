// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which variables `NAME_0`, `NAME_1`, ... the probe behind `${NAME[]}` asks for, and when it stops: at the first
// one that is not set, or when no further index can be counted.
//
// Pekko hands HOCON to Lightbend `config` v1.4.9 and has no code for environment lists. The rule is that of
// `HOCON.md:893-917` of config v1.4.9 (#974). Its `config/src/main` was not read. The list that a user gets from
// `${NAME[]}` belongs to `config_resolution_contract`. This is the step inside it.
//
// Rust-specific transitions: a probe is a plain value without `Drop` and calls nobody back, so none is in flight
// and none re-enters.
//
// Pekko: no counterpart.
module list_index_probe_rules {
  // fraktor-added: the highest count, `u64::MAX`. `HOCON.md` names no limit.
  pure val LIMIT = 18446744073709551615

  // fraktor-added: what the caller saw. `asked` indices were looked up, and `set` of them named a variable.
  type Contract = {
    asked: int,
    set: int,
    // A variable that was asked for is not set.
    gap: bool,
    // An index was left out or came twice.
    outOfOrder: bool,
    // An index behind the first gap was asked for.
    behindGap: bool,
  }

  // fraktor-added: no variable was looked up.
  pure val NOTHING_ASKED: Contract = { asked: 0, set: 0, gap: false, outOfOrder: false, behindGap: false }

  // fraktor-added: `HOCON.md:904-908` of config v1.4.9, the index goes up by one until a variable is not found.
  pure def lookedUp(c: Contract, index: int, present: bool): Contract = {
    asked: c.asked + 1,
    set: if (present) c.set + 1 else c.set,
    gap: c.gap or not(present),
    outOfOrder: c.outOfOrder or index != c.asked,
    behindGap: c.behindGap or c.gap,
  }

  // fraktor-added: `HOCON.md:904-908` of config v1.4.9, the list has the variables before the first gap, and only a gap or the limit ends it.
  pure def contractHolds(c: Contract, count: int, stopped: bool): bool = and {
    not(c.outOfOrder),
    not(c.behindGap),
    count == c.set,
    count <= LIMIT,
    stopped iff (c.gap or c.set == LIMIT),
  }
}

module list_index_probe_boundary {
  import list_index_probe_rules.*

  // fraktor-added: the answer of `ListIndexProbe::index`.
  type Index = Next(int) | Stopped

  // fraktor-added: the two answers of the probe, and the contract state that they have to keep.
  type State = { index: Index, count: int, seen: Contract }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action = Begin | Record(bool) | ReachTheEnd

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: `HOCON.md:906` of config v1.4.9, the first index is 0.
  pure val initial: State = { index: Next(0), count: 0, seen: NOTHING_ASKED }

  // fraktor-added: the answer after `count` variables were found.
  pure def indexAfter(count: int): Index = if (count == LIMIT) Stopped else Next(count)

  // fraktor-added: `HOCON.md:904-908` of config v1.4.9, a stopped probe asks for nothing, so nothing changes.
  pure def recorded(s: State, present: bool): State = match s.index {
    | Stopped => s
    | Next(index) => {
      val count = if (present) s.count + 1 else s.count
      {
        index: if (present) indexAfter(count) else Stopped,
        count: count,
        seen: lookedUp(s.seen, index, present),
      }
    }
  }

  // fraktor-added: `ListIndexProbe::new`.
  action init: bool = all { state' = initial, lastAction' = Begin }

  // fraktor-added: `ListIndexProbe::record`.
  action record(present: bool): bool = all {
    state' = recorded(state, present),
    lastAction' = Record(present),
  }

  // fraktor-added: one more variable than this fills the count. It stands for `u64::MAX - 1` calls of `record`.
  action reachTheEnd: bool = {
    val found = LIMIT - 1
    all {
      state' = { index: Next(found), count: found, seen: { ...NOTHING_ASKED, asked: found, set: found } },
      lastAction' = ReachTheEnd,
    }
  }

  // fraktor-added: the steps that a caller can take, and so the ones that are replayed. `init` begins another list.
  action walk: bool = {
    nondet present = Set(true, false).oneOf()
    any { record(present), init }
  }

  // fraktor-added: next-state relation of the model. No caller lives long enough to take `reachTheEnd`.
  action step: bool = any { walk, reachTheEnd }

  // fraktor-added: negative control, a gap is passed over.
  action mutantPassesTheGap: bool = all {
    state == initial,
    state' = { index: Next(1), count: 0, seen: lookedUp(state.seen, 0, false) },
    lastAction' = Record(false),
  }

  // fraktor-added: negative control, the variable that is not set counts as an element.
  action mutantCountsTheGap: bool = all {
    state == initial,
    state' = { index: Stopped, count: 1, seen: lookedUp(state.seen, 0, false) },
    lastAction' = Record(false),
  }

  // fraktor-added: negative control, the index does not go up.
  action mutantKeepsTheIndex: bool = all {
    state == initial,
    state' = { index: Next(0), count: 1, seen: lookedUp(state.seen, 1, true) },
    lastAction' = Record(true),
  }

  // fraktor-added: negative control, a stopped probe goes on.
  action mutantGoesOnAfterTheGap: bool = all {
    state.index == Stopped,
    state.count == 0,
    state' = { index: Next(1), count: 1, seen: lookedUp(state.seen, 1, true) },
    lastAction' = Record(true),
  }

  // fraktor-added: negative control, the probe asks for an index that no count can follow.
  action mutantPassesTheLimit: bool = all {
    state.index == Next(LIMIT - 1),
    state' = {
      index: Next(LIMIT),
      count: LIMIT,
      seen: lookedUp(state.seen, LIMIT - 1, true),
    },
    lastAction' = Record(true),
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantWalkPassesTheGap: bool = any { walk, mutantPassesTheGap }

  // fraktor-added: walks with the negative control of the same name.
  action mutantWalkCountsTheGap: bool = any { walk, mutantCountsTheGap }

  // fraktor-added: walks with the negative control of the same name.
  action mutantWalkKeepsTheIndex: bool = any { walk, mutantKeepsTheIndex }

  // fraktor-added: walks with the negative control of the same name.
  action mutantWalkGoesOnAfterTheGap: bool = any { walk, mutantGoesOnAfterTheGap }

  // fraktor-added: `HOCON.md:904-908` of config v1.4.9, the next index is the number of variables found.
  val asksForTheNextOne: bool = match state.index {
    | Next(index) => index == state.count
    | Stopped => true
  }

  // fraktor-added: what the probe answers, and that the caller sees the list of `HOCON.md:893-917`.
  val invariant: bool = and {
    contractHolds(state.seen, state.count, state.index == Stopped),
    asksForTheNextOne,
  }

  // fraktor-added: `HOCON.md:904-908` of config v1.4.9, two variables are set and the third is not.
  run stopsAtTheFirstGapTest = init
    .then(record(true)).expect(state.index == Next(1) and state.count == 1 and invariant)
    .then(record(true)).expect(state.index == Next(2) and state.count == 2 and invariant)
    .then(record(false)).expect(state.index == Stopped and state.count == 2 and invariant)

  // fraktor-added: `HOCON.md:910-913` of config v1.4.9, `NAME_0` is not set.
  run noElementTest = init
    .then(record(false)).expect(state.index == Stopped and state.count == 0 and invariant)

  // fraktor-added: a stopped probe keeps its answers, whatever it is told.
  run stoppedProbeIsStableTest = init
    .then(record(true)).then(record(false))
    .then(record(true)).expect(state.index == Stopped and state.count == 1 and invariant)
    .then(record(false)).expect(state.index == Stopped and state.count == 1 and invariant)

  // fraktor-added: the last variable that can be counted ends the list without a gap.
  run stopsAtTheLimitTest = init
    .then(reachTheEnd).expect(state.index == Next(LIMIT - 1) and invariant)
    .then(record(true)).expect(state.index == Stopped and state.count == LIMIT and invariant)
    .then(record(true)).expect(state.index == Stopped and state.count == LIMIT and invariant)

  // fraktor-added: a gap in the last place ends the list one element earlier.
  run gapBeforeTheLimitTest = init
    .then(reachTheEnd)
    .then(record(false)).expect(state.index == Stopped and state.count == LIMIT - 1 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantPassesTheGap).expect(not(invariant))
    .then(init).then(mutantCountsTheGap).expect(not(invariant))
    .then(init).then(mutantKeepsTheIndex).expect(not(invariant))
    .then(init).then(record(false)).then(mutantGoesOnAfterTheGap).expect(not(invariant))
    .then(init).then(reachTheEnd).then(mutantPassesTheLimit).expect(not(invariant))
}
