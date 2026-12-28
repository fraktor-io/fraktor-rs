// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The global offsets of a `FileJournal`. A write takes its offsets before its file work, so writes to
// different logs overlap and end in any order. Queries stop below the lowest offset of an open write. A write
// that fails or panics leaves a gap. A journal that is opened again continues after its highest stored event.
//
// One reader follows the tag of all events with the exclusive offset of the last one it got.
//
// Pekko: no counterpart.
module file_event_order_impl {
  import file_row_visibility_rules as contract from "../boundary/file_row_visibility_rules"

  // fraktor-added: bound of the offsets of one run.
  pure val MAX_OFFSET = 6

  // fraktor-added: the offsets of the model.
  pure val OFFSETS = 1.to(MAX_OFFSET)

  // fraktor-added: two logs, whose writes overlap.
  pure val LOGS = Set("orders", "payments")

  // fraktor-added: what became of an offset.
  type Fate = Unused | Open | Stored | Lost

  // fraktor-added: the open write of a log. A write of no events stands for none.
  type Write = { first: int, count: int }

  // fraktor-added: the offsets, the open writes, the reader, and the contract state.
  type State = {
    last: int,
    fates: int -> Fate,
    writes: str -> Write,
    // Highest offset that a query reports.
    highest: int,
    cursor: int,
    got: int -> bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an empty journal, and a reader that has got nothing.
  pure val initial: State = {
    last: 0,
    fates: OFFSETS.mapBy(_ => Unused),
    writes: LOGS.mapBy(_ => { first: 0, count: 0 }),
    highest: 0,
    cursor: 0,
    got: OFFSETS.mapBy(_ => false),
    seen: contract::initial,
  }

  // fraktor-added: the log has no open write.
  pure def free(s: State, id: str): bool = s.writes.get(id).count == 0

  // fraktor-added: no open write has an offset up to `offset`.
  pure def readable(s: State, offset: int): bool =
    not(OFFSETS.exists(o => o <= offset and s.fates.get(o) == Open))

  // fraktor-added: the highest stored offset, among the readable ones or among all.
  pure def highestStored(s: State, all_: bool): int =
    OFFSETS.fold(0, (top, o) => if (o > top and s.fates.get(o) == Stored and (all_ or readable(s, o))) o else top)

  // fraktor-added: the state after a step, with the offset that queries report and the promises.
  pure def rested(s: State): State = {
    val top = highestStored(s, false)
    val missed = OFFSETS.exists(o => s.fates.get(o) == Stored and o <= s.cursor and not(s.got.get(o)))
    val early = OFFSETS.exists(o => s.got.get(o) and s.fates.get(o) != Stored)
    val hidden = OFFSETS.exists(o => and {
      s.fates.get(o) == Stored, o > top,
      LOGS.forall(id => free(s, id) or s.writes.get(id).first > o),
    })
    { ...s, highest: top, seen: contract::rests(s.seen, missed, early, hidden) }
  }

  // fraktor-added: the open write of `id` ends, and its offsets get `fate`.
  pure def ended(s: State, id: str, fate: Fate): State = {
    val write = s.writes.get(id)
    rested({
      ...s,
      writes: s.writes.set(id, { first: 0, count: 0 }),
      fates: OFFSETS.mapBy(o => if (write.first <= o and o < write.first + write.count) fate else s.fates.get(o)),
    })
  }

  // fraktor-added: the reader gets every stored event after its cursor up to `top`.
  pure def followed(s: State, top: int): State =
    rested({
      ...s,
      got: OFFSETS.mapBy(o => s.got.get(o) or (s.fates.get(o) == Stored and s.cursor < o and o <= top)),
      cursor: if (top > s.cursor) top else s.cursor,
    })

  // fraktor-added: an empty journal, and a reader that has got nothing.
  action init: bool = state' = initial

  // fraktor-added: a write of `count` events takes its offsets and stays in its file work.
  action beginWrite(id: str, count: int): bool = all {
    free(state, id),
    state.last + count <= MAX_OFFSET,
    state' = rested({
      ...state,
      last: state.last + count,
      writes: state.writes.set(id, { first: state.last + 1, count: count }),
      fates: OFFSETS.mapBy(o => if (state.last < o and o <= state.last + count) Open else state.fates.get(o)),
    }),
  }

  // fraktor-added: the file work succeeds.
  action endWrite(id: str): bool = all { not(free(state, id)), state' = ended(state, id, Stored) }

  // fraktor-added: the file work fails half way, and the journal takes the bytes back.
  action failWrite(id: str): bool = all { not(free(state, id)), state' = ended(state, id, Lost) }

  // fraktor-added: the file work panics.
  action unwindWrite(id: str): bool = all { not(free(state, id)), state' = ended(state, id, Lost) }

  // fraktor-added: the reader asks for the events after its cursor.
  action follow: bool = state' = followed(state, state.highest)

  // fraktor-added: the journal is opened again. The offsets above the highest stored one are free again.
  action reopen: bool = all {
    LOGS.forall(id => free(state, id)),
    state' = rested({
      ...state,
      last: state.highest,
      fates: OFFSETS.mapBy(o => if (o > state.highest) Unused else state.fates.get(o)),
    }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet id = LOGS.oneOf()
    nondet count = 1.to(2).oneOf()
    any { beginWrite(id, count), endWrite(id), failWrite(id), unwindWrite(id), follow, reopen }
  }

  // fraktor-added: negative control, a reader that passes an open write.
  action mutantFollowPastOpen: bool = all {
    highestStored(state, true) > state.highest,
    state' = followed(state, highestStored(state, true)),
  }

  // fraktor-added: negative control, a failed write that keeps its offsets and holds back every later event.
  action mutantFailHoldsBack(id: str): bool = all {
    not(free(state, id)),
    highestStored(state, true) > state.writes.get(id).first,
    LOGS.forall(other => other == id or free(state, other)),
    state' = ended(state, id, Open),
  }

  // fraktor-added: negative control, a journal that counts from the start when it is opened again.
  action mutantReopenForgets: bool = all {
    LOGS.forall(id => free(state, id)),
    state.highest > 0,
    state' = rested({ ...state, last: 0 }),
  }

  // `follow` stays enabled, so that no walk ends before its last step.
  // fraktor-added: the model with a reader that passes open writes.
  action mutantFollowStep: bool = {
    nondet id = LOGS.oneOf()
    nondet count = Set(1).oneOf()
    any { beginWrite(id, count), endWrite(id), follow, mutantFollowPastOpen }
  }

  // fraktor-added: the model with failed writes that hold back later events.
  action mutantFailStep: bool = {
    nondet id = LOGS.oneOf()
    nondet count = Set(1).oneOf()
    any { beginWrite(id, count), endWrite(id), follow, mutantFailHoldsBack(id) }
  }

  // fraktor-added: the model with a journal that forgets its offsets.
  action mutantReopenStep: bool = {
    nondet id = LOGS.oneOf()
    nondet count = Set(1).oneOf()
    any { beginWrite(id, count), endWrite(id), follow, mutantReopenForgets }
  }

  // fraktor-added: no used offset is given out again.
  val usedOffsetsStayBehind: bool = OFFSETS.forall(o => state.fates.get(o) != Unused implies o <= state.last)

  // fraktor-added: the contract and the rules of the model.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    usedOffsetsStayBehind,
    state.cursor <= state.highest,
  }

  // fraktor-added: the later write ends first, and the reader waits for the earlier one.
  run laterWriteWaitsTest = init
    .then(beginWrite("orders", 1)).then(beginWrite("payments", 2)).then(endWrite("payments")).then(follow)
    .expect(state.last == 3 and state.highest == 0 and state.cursor == 0 and invariant)
    .then(endWrite("orders")).then(follow)
    .expect(state.cursor == 3 and OFFSETS.forall(o => state.got.get(o) == (o <= 3)) and invariant)

  // fraktor-added: a write that fails, and one that panics, let the later events through.
  run lostWritesLeaveGapsTest = init
    .then(beginWrite("orders", 1)).then(beginWrite("payments", 1)).then(endWrite("payments")).then(failWrite("orders"))
    .expect(state.highest == 2 and invariant)
    .then(follow).then(beginWrite("orders", 2)).then(unwindWrite("orders"))
    .expect(state.last == 4 and state.cursor == 2 and not(state.got.get(1)) and invariant)

  // fraktor-added: a journal that is opened again reuses only the offsets after its highest stored event.
  run reopenedJournalContinuesTest = init
    .then(beginWrite("orders", 2)).then(endWrite("orders")).then(follow)
    .then(beginWrite("payments", 1)).then(failWrite("payments")).then(reopen)
    .expect(state.last == 2 and invariant)
    .then(beginWrite("payments", 1)).then(endWrite("payments")).then(follow)
    .expect(state.cursor == 3 and state.got.get(3) and invariant)

  // fraktor-added: the negative control breaks the contract once the earlier write ends.
  run mutantFollowPastOpenTest = init
    .then(beginWrite("orders", 1)).then(beginWrite("payments", 1)).then(endWrite("payments"))
    .then(mutantFollowPastOpen).then(endWrite("orders")).expect(state.seen.missed and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantFailHoldsBackTest = init
    .then(beginWrite("orders", 1)).then(beginWrite("payments", 1)).then(endWrite("payments"))
    .then(mutantFailHoldsBack("orders")).expect(state.seen.hidden and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReopenForgetsTest = init
    .then(beginWrite("orders", 1)).then(endWrite("orders")).then(mutantReopenForgets).expect(not(invariant))
}
