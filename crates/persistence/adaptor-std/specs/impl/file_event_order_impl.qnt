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

  // The state holds plain fields, one per offset and one per log, so that Apalache gets no quantifier.
  // fraktor-added: bound of the offsets of one run.
  pure val MAX_OFFSET = 4

  // fraktor-added: two logs, whose writes overlap.
  pure val LOGS = Set("orders", "payments")

  // fraktor-added: no open write.
  pure val NO_WRITE = { first: 0, count: 0 }

  // fraktor-added: what became of an offset.
  type Fate = Unused | Open | Stored | Lost

  // fraktor-added: the fate of each offset.
  type Fates = { o1: Fate, o2: Fate, o3: Fate, o4: Fate }

  // fraktor-added: the offsets that the reader has got.
  type Got = { o1: bool, o2: bool, o3: bool, o4: bool }

  // fraktor-added: the open write of a log. A write of no events stands for none.
  type Write = { first: int, count: int }

  // fraktor-added: the offsets, the open writes, the reader, and the contract state.
  type State = {
    last: int,
    fates: Fates,
    orders: Write,
    payments: Write,
    // Highest offset that a query reports.
    highest: int,
    cursor: int,
    got: Got,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an empty journal, and a reader that has got nothing.
  pure val initial: State = {
    last: 0,
    fates: { o1: Unused, o2: Unused, o3: Unused, o4: Unused },
    orders: NO_WRITE,
    payments: NO_WRITE,
    highest: 0,
    cursor: 0,
    got: { o1: false, o2: false, o3: false, o4: false },
    seen: contract::initial,
  }

  // fraktor-added: the open write of `id`.
  pure def writeOf(s: State, id: str): Write = if (id == "orders") s.orders else s.payments

  // fraktor-added: the log has no open write.
  pure def free(s: State, id: str): bool = writeOf(s, id).count == 0

  // fraktor-added: no log has an open write.
  pure def allFree(s: State): bool = s.orders.count == 0 and s.payments.count == 0

  // fraktor-added: the lowest open offset, or the one after all offsets.
  pure def lowestOpen(fates: Fates): int =
    if (fates.o1 == Open) 1
    else if (fates.o2 == Open) 2
    else if (fates.o3 == Open) 3
    else if (fates.o4 == Open) 4
    else MAX_OFFSET + 1

  // fraktor-added: no open write has an offset up to `offset`, when `lowest` is the lowest open one.
  pure def readable(lowest: int, offset: int): bool = offset < lowest

  // fraktor-added: the highest stored offset that is readable when `lowest` is the lowest open one.
  pure def highestStored(fates: Fates, lowest: int): int =
    if (fates.o4 == Stored and readable(lowest, 4)) 4
    else if (fates.o3 == Stored and readable(lowest, 3)) 3
    else if (fates.o2 == Stored and readable(lowest, 2)) 2
    else if (fates.o1 == Stored and readable(lowest, 1)) 1
    else 0

  // fraktor-added: the highest stored offset, with no regard to open writes.
  pure def highestOfAll(fates: Fates): int = highestStored(fates, MAX_OFFSET + 1)

  // fraktor-added: the open write, if there is one, starts after `offset`.
  pure def startsAfter(write: Write, offset: int): bool = write.count == 0 or write.first > offset

  // fraktor-added: the reader has passed the finished row `offset` without getting it.
  pure def missedAt(fate: Fate, got: bool, offset: int, cursor: int): bool =
    fate == Stored and offset <= cursor and not(got)

  // fraktor-added: no query reports the finished row `offset`, though no open write holds it back.
  pure def hiddenAt(s: State, fate: Fate, offset: int, top: int): bool = and {
    fate == Stored, offset > top, startsAfter(s.orders, offset), startsAfter(s.payments, offset),
  }

  // fraktor-added: the state after a step, with the offset that queries report and the promises.
  pure def rested(moved: State): State = {
    val fates = moved.fates
    val got = moved.got
    val cursor = moved.cursor
    val lowest = lowestOpen(fates)
    val top = highestStored(fates, lowest)
    val missed = or {
      missedAt(fates.o1, got.o1, 1, cursor), missedAt(fates.o2, got.o2, 2, cursor),
      missedAt(fates.o3, got.o3, 3, cursor), missedAt(fates.o4, got.o4, 4, cursor),
    }
    val early = or {
      got.o1 and fates.o1 != Stored, got.o2 and fates.o2 != Stored,
      got.o3 and fates.o3 != Stored, got.o4 and fates.o4 != Stored,
    }
    val hidden = or {
      hiddenAt(moved, fates.o1, 1, top), hiddenAt(moved, fates.o2, 2, top),
      hiddenAt(moved, fates.o3, 3, top), hiddenAt(moved, fates.o4, 4, top),
    }
    { ...moved, highest: top, seen: contract::rests(moved.seen, missed, early, hidden) }
  }

  // fraktor-added: the offsets from `first` to `end` get `fate`.
  pure def marked(fates: Fates, first: int, end: int, fate: Fate): Fates = {
    o1: if (first <= 1 and 1 <= end) fate else fates.o1,
    o2: if (first <= 2 and 2 <= end) fate else fates.o2,
    o3: if (first <= 3 and 3 <= end) fate else fates.o3,
    o4: if (first <= 4 and 4 <= end) fate else fates.o4,
  }

  // fraktor-added: `write` is the open write of `id`.
  pure def withWrite(s: State, id: str, write: Write): State = {
    ...s,
    orders: if (id == "orders") write else s.orders,
    payments: if (id == "orders") s.payments else write,
  }

  // fraktor-added: the open write of `id` ends, and its offsets get `fate`.
  pure def ended(s: State, id: str, fate: Fate): State = {
    val write = writeOf(s, id)
    val moved = {
      ...withWrite(s, id, NO_WRITE),
      fates: marked(s.fates, write.first, write.first + write.count - 1, fate),
    }
    rested(moved)
  }

  // fraktor-added: the reader has the event at `offset` once it has read up to `top`.
  pure def gotAt(s: State, fate: Fate, got: bool, offset: int, top: int): bool =
    got or (fate == Stored and s.cursor < offset and offset <= top)

  // fraktor-added: the reader gets every stored event after its cursor up to `top`.
  pure def followed(s: State, top: int): State = {
    val moved = {
      ...s,
      got: {
        o1: gotAt(s, s.fates.o1, s.got.o1, 1, top),
        o2: gotAt(s, s.fates.o2, s.got.o2, 2, top),
        o3: gotAt(s, s.fates.o3, s.got.o3, 3, top),
        o4: gotAt(s, s.fates.o4, s.got.o4, 4, top),
      },
      cursor: if (top > s.cursor) top else s.cursor,
    }
    rested(moved)
  }

  // fraktor-added: a write of `count` events takes its offsets.
  pure def begun(s: State, id: str, count: int): State = {
    val moved = {
      ...withWrite(s, id, { first: s.last + 1, count: count }),
      last: s.last + count,
      fates: marked(s.fates, s.last + 1, s.last + count, Open),
    }
    rested(moved)
  }

  // fraktor-added: the journal goes on after its highest stored event.
  pure def reopened(s: State): State = {
    val moved = { ...s, last: s.highest, fates: marked(s.fates, s.highest + 1, MAX_OFFSET, Unused) }
    rested(moved)
  }

  // fraktor-added: an empty journal, and a reader that has got nothing.
  action init: bool = state' = initial

  // fraktor-added: a write of `count` events takes its offsets and stays in its file work.
  action beginWrite(id: str, count: int): bool = all {
    free(state, id),
    state.last + count <= MAX_OFFSET,
    state' = begun(state, id, count),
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
  action reopen: bool = all { allFree(state), state' = reopened(state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    { nondet id = LOGS.oneOf() nondet count = Set(1, 2).oneOf() beginWrite(id, count) },
    { nondet id = LOGS.oneOf() endWrite(id) },
    { nondet id = LOGS.oneOf() failWrite(id) },
    { nondet id = LOGS.oneOf() unwindWrite(id) },
    follow,
    reopen,
  }

  // fraktor-added: negative control, a reader that passes an open write.
  action mutantFollowPastOpen: bool = all {
    highestOfAll(state.fates) > state.highest,
    state' = followed(state, highestOfAll(state.fates)),
  }

  // fraktor-added: negative control, a failed write that keeps its offsets and holds back every later event.
  action mutantFailHoldsBack(id: str): bool = all {
    not(free(state, id)),
    highestOfAll(state.fates) > writeOf(state, id).first,
    allFree(withWrite(state, id, NO_WRITE)),
    state' = ended(state, id, Open),
  }

  // fraktor-added: negative control, a journal that counts from the start when it is opened again.
  action mutantReopenForgets: bool = all {
    allFree(state),
    state.highest > 0,
    state' = {
      val moved = { ...state, last: 0 }
      rested(moved)
    },
  }

  // `follow` stays enabled, so that no walk ends before its last step.
  // fraktor-added: the model with a reader that passes open writes.
  action mutantFollowStep: bool = any {
    { nondet id = LOGS.oneOf() nondet count = Set(1).oneOf() beginWrite(id, count) },
    { nondet id = LOGS.oneOf() endWrite(id) },
    follow,
    mutantFollowPastOpen,
  }

  // fraktor-added: the model with failed writes that hold back later events.
  action mutantFailStep: bool = any {
    { nondet id = LOGS.oneOf() nondet count = Set(1).oneOf() beginWrite(id, count) },
    { nondet id = LOGS.oneOf() endWrite(id) },
    follow,
    { nondet id = LOGS.oneOf() mutantFailHoldsBack(id) },
  }

  // fraktor-added: the model with a journal that forgets its offsets.
  action mutantReopenStep: bool = any {
    { nondet id = LOGS.oneOf() nondet count = Set(1).oneOf() beginWrite(id, count) },
    { nondet id = LOGS.oneOf() endWrite(id) },
    follow,
    mutantReopenForgets,
  }

  // fraktor-added: no used offset is given out again.
  val usedOffsetsStayBehind: bool = and {
    state.fates.o1 != Unused implies 1 <= state.last,
    state.fates.o2 != Unused implies 2 <= state.last,
    state.fates.o3 != Unused implies 3 <= state.last,
    state.fates.o4 != Unused implies 4 <= state.last,
  }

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
    .expect(state.cursor == 3 and state.got == { o1: true, o2: true, o3: true, o4: false } and invariant)

  // fraktor-added: a write that fails, and one that panics, let the later events through.
  run lostWritesLeaveGapsTest = init
    .then(beginWrite("orders", 1)).then(beginWrite("payments", 1)).then(endWrite("payments")).then(failWrite("orders"))
    .expect(state.highest == 2 and invariant)
    .then(follow).then(beginWrite("orders", 2)).then(unwindWrite("orders"))
    .expect(state.last == 4 and state.cursor == 2 and not(state.got.o1) and invariant)

  // fraktor-added: a journal that is opened again reuses only the offsets after its highest stored event.
  run reopenedJournalContinuesTest = init
    .then(beginWrite("orders", 2)).then(endWrite("orders")).then(follow)
    .then(beginWrite("payments", 1)).then(failWrite("payments")).then(reopen)
    .expect(state.last == 2 and invariant)
    .then(beginWrite("payments", 1)).then(endWrite("payments")).then(follow)
    .expect(state.cursor == 3 and state.got.o3 and invariant)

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
