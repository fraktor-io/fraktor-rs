// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Who owns an element while it crosses an island boundary (`interpreter/element_batch.rs`,
// `boundary/island_*_boundary.rs`, #101).
//
// | spec | Rust |
// |---|---|
// | `Store` | `ElementBatch`: `inRun` of its `count` elements are in `run`, whose `memory` stays, and the rest in `others` |
// | `alone` | the element is in the `others` of a batch, or a single event, in a box or cell of its own |
// | `outgoing`, `buffer` | `OutputState::batch`, `InputState::buffer` |
// | `inFlight` | the elements of `DownstreamBoundaryEvent::Next` or `NextBatch` in the queue of the downstream island |
// | `slot` | the element in the connection behind `IslandInputBoundary` |
// | `hasUpCell`, `hasDownCell` | `Connection::spare` of the connections before and behind the boundary |
// | `Small`, `Other` | elements of two types that a connection keeps in a cell |
// | `InBox` | an element of the type `Small` that its stage pushes in a box |
// | `push`, `flush` | one turn of the upstream island: every push before the flush, and the flush at its end |
// | `receive`, `hear` | the downstream island takes the elements, and the end of the upstream, out of its queue |
//
// Elements are numbered from 1 in the order of their pushes. A store holds consecutive elements, so a count says which.
// `held` counts the elements that live, and `kept` the memory blocks for elements: a cell, a box, or the memory of a run.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): `inFlight` is the event in flight. A callback
// cannot reach a batch while an element moves, because no element is dropped inside the lock. A `Drop` that panics is
// left to `interpreter/connection_test.rs`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:209-273, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:463-515, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:46-51, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:249-320, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:381-414
// Differences: Pekko queues references in arrays. fraktor queues the elements themselves, side by side as long as they
// have one type, so runs, cells and boxes have no counterpart.
module element_batch_ownership_impl {
  import element_batch_ownership_rules as contract from "../boundary/element_batch_ownership_rules"

  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 3

  // fraktor-added: a batch without memory.
  pure val EMPTY: Store = { count: 0, inRun: 0, memory: NoRun }

  // fraktor-added: no element has a block of its own in a batch.
  pure val NONE: Alone = { first: false, second: false, third: false }

  // fraktor-added: how a stage pushes an element.
  type Form = Small | Other | InBox

  // fraktor-added: the memory for the elements of one type, side by side. No box is ever in a run.
  type Run = NoRun | RunSmall | RunOther

  // fraktor-added: how many elements a batch holds, and how many of them are in its run.
  type Store = { count: int, inRun: int, memory: Run }

  // fraktor-added: the forms of the elements 1, 2 and 3. That of an element that was not pushed means nothing.
  type Forms = { first: Form, second: Form, third: Form }

  // fraktor-added: which of the elements 1, 2 and 3 have a block of their own in a batch.
  type Alone = { first: bool, second: bool, third: bool }

  // The turn of the upstream, its event on the way, and the turns of the downstream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:487-505
  type Phase = Filling | InFlight | Arrived | Cancelled | Aborted | Released

  // `Completing` and `Failing` are on their way behind the elements.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:517-535
  type Upstream = Running | Completing | Failing | Completed | Failed

  // fraktor-added: one record for the owners, what can be counted from outside, and the contract state.
  type State = {
    phase: Phase,
    upstream: Upstream,
    forms: Forms,
    alone: Alone,
    outgoing: Store,
    inFlight: Store,
    buffer: Store,
    slot: int,
    isPulled: bool,
    hasUpCell: bool,
    hasDownCell: bool,
    got: int,
    held: int,
    kept: int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Push({ form: Form })
    | Flush({ end: Upstream })
    | Receive
    | Hear
    | Pull
    | Grab
    | Cancel
    | Abort
    | Release

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:451-453
  pure val initial: State = {
    phase: Filling, upstream: Running, forms: { first: Small, second: Small, third: Small }, alone: NONE,
    outgoing: EMPTY, inFlight: EMPTY, buffer: EMPTY, slot: 0, isPulled: false, hasUpCell: false, hasDownCell: false,
    got: 0, held: 0, kept: 0, seen: contract::initial,
  }

  // fraktor-added: the form of an element.
  pure def formOf(forms: Forms, element: int): Form =
    if (element == 1) forms.first else if (element == 2) forms.second else forms.third

  // fraktor-added: `forms` with that of `element`.
  pure def withForm(forms: Forms, element: int, form: Form): Forms =
    if (element == 1) { ...forms, first: form }
    else if (element == 2) { ...forms, second: form }
    else { ...forms, third: form }

  // fraktor-added: whether an element has a block of its own.
  pure def isAlone(alone: Alone, element: int): bool =
    if (element == 1) alone.first else if (element == 2) alone.second else alone.third

  // fraktor-added: `alone` with what holds for `element`.
  pure def withAlone(alone: Alone, element: int, is: bool): Alone =
    if (element == 1) { ...alone, first: is }
    else if (element == 2) { ...alone, second: is }
    else { ...alone, third: is }

  // fraktor-added: the run for elements of `form`, which is not `InBox`.
  pure def runOf(form: Form): Run = if (form == Small) RunSmall else RunOther

  // fraktor-added: an element goes into the run of its type, whatever lies beside that. An empty run makes way for it.
  pure def joinsRun(store: Store, form: Form): bool =
    form != InBox and (store.inRun == 0 or store.memory == runOf(form))

  // An element moves to the end of `store`, into the run or beside it. The run stays as it is in both cases.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:463-485
  pure def appended(store: Store, form: Form, isInRun: bool): Store =
    if (isInRun) { count: store.count + 1, inRun: store.inRun + 1, memory: runOf(form) }
    else { ...store, count: store.count + 1 }

  // The first element leaves `store`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:209-223
  pure def popped(store: Store, wasAlone: bool): Store =
    { ...store, count: store.count - 1, inRun: if (wasAlone) store.inRun else store.inRun - 1 }

  // fraktor-added: 1 for a cell or an element that is there.
  pure def one(isThere: bool): int = if (isThere) 1 else 0

  // The upstream has completed and nothing is left, or it has failed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  pure def isEnded(s: State): bool =
    s.upstream == Failed or (s.upstream == Completed and s.buffer.count == 0)

  // The boundary stage stops with the end of the upstream, and the memory of its buffer goes with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  pure def settled(s: State): State = if (isEnded(s)) { ...s, buffer: EMPTY } else s

  // fraktor-added: brings `held` and `kept` in line with the owners.
  pure def counted(s: State): State = {
    ...s,
    held: s.outgoing.count + s.inFlight.count + s.buffer.count + one(s.slot != 0),
    kept: one(s.outgoing.memory != NoRun) + one(s.inFlight.memory != NoRun) + one(s.buffer.memory != NoRun)
      + one(s.alone.first) + one(s.alone.second) + one(s.alone.third)
      + one(s.slot != 0) + one(s.hasUpCell) + one(s.hasDownCell),
  }

  // The first element of the buffer moves into the connection, if the downstream has pulled. A typed element is in the
  // one cell of the connection then, and a box passes beside it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:304-318
  pure def delivered(s: State, element: int): State =
    if (s.isPulled and s.buffer.count > 0) {
      ...s, buffer: popped(s.buffer, isAlone(s.alone, element)), slot: element, isPulled: false,
      alone: withAlone(s.alone, element, false),
      hasDownCell: s.hasDownCell and formOf(s.forms, element) == InBox,
    } else s

  // One element of the event moves into the buffer, and on into the connection if it can. In a batch, only an element
  // of the run goes into the run, and any other one keeps its block. A single one goes where a push puts it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:241-249
  pure def received(s: State, element: int): State =
    if (element > s.inFlight.count) s
    else {
      val form = formOf(s.forms, element)
      val isInRun = joinsRun(s.buffer, form) and (s.inFlight.count == 1 or not(isAlone(s.alone, element)))
      delivered({
        ...s, buffer: appended(s.buffer, form, isInRun), alone: withAlone(s.alone, element, not(isInRun)),
      }, element)
    }

  // fraktor-added: the state after the whole event, one element after the other.
  pure def drained(s: State): State = {
    val one = received(s, 1)
    val two = received(one, 2)
    val three = received(two, 3)
    { ...three, inFlight: EMPTY, phase: Arrived }
  }

  // fraktor-added: no signal of the upstream is on its way, so that a command of the downstream comes next.
  pure def isQuiet(s: State): bool = s.phase == Arrived and s.upstream != Completing and s.upstream != Failing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:451-453
  action init: bool = all { state' = initial, lastAction' = Init }

  // The element leaves its cell for the run and the cell stays. If the run is of another type, the cell goes too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:463-485
  action push(form: Form): bool = all {
    state.phase == Filling, state.seen.sent < MAX_ELEMENTS,
    state' = {
      val element = state.seen.sent + 1
      val isInRun = joinsRun(state.outgoing, form)
      counted({
        ...state, forms: withForm(state.forms, element, form),
        alone: withAlone(state.alone, element, not(isInRun)),
        outgoing: appended(state.outgoing, form, isInRun),
        hasUpCell: if (form == InBox) state.hasUpCell else isInRun,
        seen: contract::pushes(state.seen),
      })
    },
    lastAction' = Push({ form: form }),
  }

  // A single element goes in a cell or its box and leaves the run behind. More go as they are.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:487-505
  action flush(end: Upstream): bool = all {
    state.phase == Filling, end == Running or end == Completing or end == Failing,
    state.outgoing.count > 0 or end != Running,
    state' = counted({
      ...state, upstream: end,
      phase: if (state.outgoing.count == 0) Arrived else InFlight,
      outgoing: if (state.outgoing.count > 1) EMPTY else { ...state.outgoing, count: 0, inRun: 0 },
      inFlight: if (state.outgoing.count == 1) { ...EMPTY, count: 1 } else state.outgoing,
      alone: if (state.outgoing.count == 1) { ...NONE, first: true } else state.alone,
      seen: state.seen,
    }),
    lastAction' = Flush({ end: end }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:251-257
  action receive: bool = all {
    state.phase == InFlight,
    state' = counted({ ...drained(state), seen: state.seen }),
    lastAction' = Receive,
  }

  // A completion waits for the buffer, and a failure empties it. Both leave the connection as it is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-283
  action hear: bool = all {
    state.phase == Arrived, state.upstream == Completing or state.upstream == Failing,
    state' =
      if (state.upstream == Completing) counted(settled({ ...state, upstream: Completed, seen: state.seen }))
      else counted({
        ...state, upstream: Failed, buffer: EMPTY, alone: NONE, seen: contract::fails(state.seen, state.slot != 0),
      }),
    lastAction' = Hear,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:304-318
  action pull: bool = all {
    state.phase == Filling or isQuiet(state), not(isEnded(state)), not(state.isPulled), state.slot == 0,
    state' = counted({
      ...settled(delivered({ ...state, isPulled: true }, state.seen.received + 1)), seen: state.seen,
    }),
    lastAction' = Pull,
  }

  // The element leaves its cell, which stays, or its box, which goes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:209-223
  action grab: bool = all {
    isQuiet(state), state.slot != 0,
    state' = counted({
      ...state, slot: 0, got: state.slot,
      hasDownCell: state.hasDownCell or formOf(state.forms, state.slot) != InBox,
      seen: contract::receives(state.seen, state.slot),
    }),
    lastAction' = Grab,
  }

  // The downstream cancels. The connection drops its element and keeps the cell for the stage that still owns it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:225-239
  action cancel: bool = all {
    isQuiet(state), not(isEnded(state)),
    state' = counted({
      ...state, phase: Cancelled, buffer: EMPTY, alone: NONE, slot: 0, isPulled: false,
      hasDownCell: state.hasDownCell or (state.slot != 0 and formOf(state.forms, state.slot) != InBox),
      seen: contract::cancels(state.seen),
    }),
    lastAction' = Cancel,
  }

  // Both islands stop, wherever the elements are. The batch that was flushed keeps its memory, like the array in Pekko.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:507-515
  action abort: bool = all {
    state.phase == InFlight or state.phase == Arrived or state.phase == Cancelled,
    state' = counted({
      ...state, phase: Aborted, inFlight: EMPTY, buffer: EMPTY, alone: NONE, slot: 0, isPulled: false,
      hasUpCell: false, hasDownCell: false, seen: contract::aborts(state.seen),
    }),
    lastAction' = Abort,
  }

  // fraktor-added: the graph is dropped, and nothing may be left.
  action release: bool = all {
    state.phase == Aborted,
    state' = counted({ ...state, phase: Released, outgoing: EMPTY, seen: contract::releases(state.seen) }),
    lastAction' = Release,
  }

  // fraktor-added: a push of any form.
  action pushAny: bool = {
    nondet form = Set(Small, Other, InBox).oneOf()
    push(form)
  }

  // fraktor-added: a flush with any end.
  action flushAny: bool = {
    nondet end = Set(Running, Completing, Failing).oneOf()
    flush(end)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { pushAny, flushAny, receive, hear, pull, grab, cancel, abort, release }

  // fraktor-added: negative control, the element is in its batch and still in its cell.
  action mutantPushLeavesTheElementInItsCell: bool = all {
    state.phase == Filling, state.outgoing.count == 0,
    state' = {
      ...state, outgoing: { count: 1, inRun: 1, memory: RunSmall }, hasUpCell: true, held: 2, kept: 2,
      seen: contract::pushes(state.seen),
    },
    lastAction' = Push({ form: Small }),
  }

  // fraktor-added: negative control, with an element of another type the batch has `count` elements.
  action mutantOtherElement(count: int): bool = all {
    state.phase == Filling, state.outgoing == { count: 1, inRun: 1, memory: RunSmall },
    state' = counted({
      ...state, forms: withForm(state.forms, 2, Other), alone: withAlone(state.alone, 2, true), hasUpCell: false,
      outgoing: { ...state.outgoing, count: count }, seen: contract::pushes(state.seen),
    }),
    lastAction' = Push({ form: Other }),
  }

  // fraktor-added: negative control, a box behind a run gives every element of the run a cell.
  action mutantBoxBreaksUpTheRun: bool = all {
    state.phase == Filling, state.outgoing.inRun == 2, state.outgoing.count == 2,
    state' = counted({
      ...state, forms: withForm(state.forms, 3, InBox), alone: { first: true, second: true, third: true },
      outgoing: { ...state.outgoing, count: 3, inRun: 0 }, seen: contract::pushes(state.seen),
    }),
    lastAction' = Push({ form: InBox }),
  }

  // fraktor-added: negative control, the same in the buffer.
  action mutantReceiveBreaksUpTheRun: bool = all {
    state.phase == InFlight, state.inFlight.count == 3, not(state.isPulled),
    state' = {
      val after = drained(state)
      counted({
        ...after, alone: { first: true, second: true, third: true }, buffer: { ...after.buffer, inRun: 0 },
        seen: state.seen,
      })
    },
    lastAction' = Receive,
  }

  // fraktor-added: negative control, the last element of the event gets into the connection before the first.
  action mutantReceiveTakesTheLast: bool = all {
    state.phase == InFlight, state.isPulled,
    state' = counted({ ...drained(state), slot: state.inFlight.count, seen: state.seen }),
    lastAction' = Receive,
  }

  // fraktor-added: negative control, an element gets lost on its way from the buffer into the connection.
  action mutantPullLosesAnElement: bool = all {
    isQuiet(state), state.buffer.count > 0,
    state' = {
      val after = delivered({ ...state, isPulled: true }, state.seen.received + 1)
      counted({ ...after, slot: 0, seen: state.seen })
    },
    lastAction' = Pull,
  }

  // fraktor-added: negative control, the end of the upstream does what the other end should do to the buffer.
  action mutantHearConfusesTheEnds: bool = all {
    state.phase == Arrived, state.upstream == Completing or state.upstream == Failing,
    state' =
      if (state.upstream == Completing) counted({ ...state, upstream: Completed, buffer: EMPTY, seen: state.seen })
      else { ...state, upstream: Failed, seen: contract::fails(state.seen, state.slot != 0) },
    lastAction' = Hear,
  }

  // fraktor-added: negative control, a cancellation leaves the buffer as it is.
  action mutantCancelKeepsTheBuffer: bool = all {
    isQuiet(state), state.buffer.count > 0,
    state' = counted({ ...state, phase: Cancelled, slot: 0, seen: contract::cancels(state.seen) }),
    lastAction' = Cancel,
  }

  // fraktor-added: negative control, an abort forgets the event on its way, or the connection.
  action mutantAbortForgets(isInFlight: bool): bool = all {
    if (isInFlight) state.inFlight.count > 0 else state.slot != 0,
    state' = counted({
      ...state, phase: Aborted, buffer: EMPTY, hasUpCell: false, hasDownCell: false,
      seen: contract::aborts(state.seen),
    }),
    lastAction' = Abort,
  }

  // fraktor-added: negative control, the memory of the outgoing batch outlives the graph.
  action mutantReleaseKeepsTheRun: bool = all {
    state.phase == Aborted, state.outgoing.memory != NoRun,
    state' = { ...state, phase: Released, seen: contract::releases(state.seen) },
    lastAction' = Release,
  }

  // fraktor-added: every element that is owed is in one place, and one in a batch is in its run or alone.
  val storesAreConsistent: bool = and {
    state.outgoing.count == 0 or state.phase == Filling,
    state.inFlight.count == 0 or state.phase == InFlight,
    state.outgoing.inRun + state.inFlight.inRun + state.buffer.inRun
      + one(state.alone.first) + one(state.alone.second) + one(state.alone.third)
      == state.outgoing.count + state.inFlight.count + state.buffer.count,
    state.slot != 0 implies state.slot == state.seen.received + 1,
  }

  // fraktor-added: the first element without a box opens the run, and leaves it only for a connection or as a single
  // event. So nothing that is pushed behind it gives it a cell.
  val aRunStaysWhole: bool = {
    val first = if (state.forms.first != InBox) 1 else if (state.forms.second != InBox) 2 else 3
    isAlone(state.alone, first) and formOf(state.forms, first) != InBox implies state.inFlight.count == 1
  }

  // fraktor-added: the promise, and what it rests on.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.held, state.kept),
    storesAreConsistent,
    aRunStaysWhole,
  }

  // Elements of one type share a block on both sides, and the first is delivered at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:46-51
  run elementsOfOneTypeShareARunTest = init
    .then(pull)
    .then(push(Small)).expect(state.kept == 2 and invariant)
    .then(push(Small)).then(push(Small)).expect(state.held == 3 and state.kept == 2 and invariant)
    .then(flush(Running)).expect(state.kept == 2 and invariant)
    .then(receive).expect(state.slot == 1 and state.kept == 3 and invariant)
    .then(grab).then(pull).then(grab).then(pull).then(grab)
    .expect(state.got == 3 and state.held == 0 and invariant)

  // fraktor-added: an element of another type stays in its cell, on both sides, and the run stays whole.
  run anotherTypeKeepsItsCellTest = init
    .then(push(Small)).then(push(Small)).expect(state.kept == 2 and invariant)
    .then(push(Other)).expect(state.held == 3 and state.kept == 2 and not(state.hasUpCell) and invariant)
    .then(flush(Running)).then(receive).expect(state.held == 3 and state.kept == 2 and invariant)
    .then(pull).then(grab).expect(state.got == 1 and invariant)
    .then(pull).then(grab).expect(state.got == 2 and invariant)
    .then(pull).then(grab).expect(state.got == 3 and state.held == 0 and invariant)

  // fraktor-added: a box behind a run costs only itself, on both sides.
  run aBoxLeavesTheRunWholeTest = init
    .then(push(Small)).then(push(Small)).then(push(InBox)).expect(state.kept == 3 and state.hasUpCell and invariant)
    .then(flush(Running)).then(receive).expect(state.buffer.inRun == 2 and state.kept == 3 and invariant)
    .then(pull).then(grab).then(pull).then(grab).then(pull).then(grab)
    .expect(state.got == 3 and state.held == 0 and invariant)

  // fraktor-added: the run goes on behind a box, and the elements keep their order.
  run aRunGoesOnBehindABoxTest = init
    .then(push(Other)).then(push(InBox)).then(push(Other))
    .expect(state.outgoing.inRun == 2 and state.kept == 3 and invariant)
    .then(flush(Running)).then(receive).expect(state.buffer.inRun == 2 and state.kept == 3 and invariant)
    .then(pull).then(grab).then(pull).then(grab).expect(state.got == 2 and state.hasDownCell and invariant)
    .then(pull).then(grab).expect(state.got == 3 and state.held == 0 and invariant)

  // fraktor-added: a box stays the box of its element, before and behind typed ones.
  run aBoxKeepsItsPlaceTest = init
    .then(push(InBox)).expect(state.kept == 1 and invariant)
    .then(push(Small)).then(push(InBox)).expect(state.kept == 4 and invariant)
    .then(flush(Running)).then(receive).then(pull).then(grab)
    .then(pull).then(grab).expect(state.got == 2 and state.hasDownCell and invariant)
    .then(pull).expect(state.kept == 4 and invariant)
    .then(grab).expect(state.got == 3 and state.kept == 3 and invariant)

  // fraktor-added: a box that is delivered at once leaves the run behind it in the buffer.
  run aBoxInFrontOfARunTest = init
    .then(pull).then(push(InBox)).then(push(Other)).then(push(Other)).then(flush(Running))
    .then(receive).expect(state.slot == 1 and state.buffer.inRun == 2 and invariant)
    .then(grab).then(pull).then(grab).then(pull).then(grab).expect(state.got == 3 and state.held == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:498
  run aSingleElementLeavesTheRunBehindTest = init
    .then(push(Other)).then(flush(Running)).expect(state.outgoing.memory == RunOther and state.kept == 3 and invariant)
    .then(receive).then(pull).then(grab).expect(state.got == 1 and state.held == 0 and invariant)
    .then(abort).expect(state.kept == 1 and invariant)
    .then(release).expect(state.kept == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  run aCompletionWaitsForTheBufferTest = init
    .then(push(Small)).then(push(Other)).then(flush(Completing)).then(receive)
    .then(hear).expect(state.held == 2 and invariant)
    .then(pull).then(grab).then(pull).expect(isEnded(state) and state.held == 1 and invariant)
    .then(grab).expect(state.got == 2 and state.held == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-268
  run aFailureDropsTheBufferTest = init
    .then(pull).then(push(Small)).then(push(Other)).then(push(InBox)).then(flush(Failing)).then(receive)
    .then(hear).expect(state.held == 1 and invariant)
    .then(grab).expect(state.got == 1 and state.held == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:225-239
  run aCancellationDropsBufferAndConnectionTest = init
    .then(pull).then(push(Small)).then(push(Small)).then(push(Other)).then(flush(Running)).then(receive)
    .then(cancel).expect(state.held == 0 and invariant)
    .then(abort).then(release).expect(state.kept == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:381-414
  run anAbortDropsARunInFlightTest = init
    .then(push(Small)).then(push(Small)).then(flush(Running))
    .then(abort).expect(state.held == 0 and state.kept == 0 and invariant).then(release).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:381-414
  run anAbortDropsAMixedBatchInFlightTest = init
    .then(push(Small)).then(push(Other)).then(flush(Completing))
    .then(abort).expect(state.held == 0 and state.kept == 0 and invariant).then(release).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:381-414
  run anAbortDropsBufferAndConnectionTest = init
    .then(pull).then(push(Other)).then(push(InBox)).then(push(Small)).then(flush(Running)).then(receive)
    .then(abort).expect(state.held == 0 and state.kept == 0 and invariant).then(release).expect(invariant)

  // fraktor-added: the element has two owners.
  run mutantPushLeavesTheElementInItsCellTest = init
    .then(mutantPushLeavesTheElementInItsCell).expect(not(invariant))

  // fraktor-added: one of the two elements is gone.
  run mutantOtherElementGetsLostTest = init
    .then(push(Small)).then(mutantOtherElement(1)).expect(not(invariant))

  // fraktor-added: one of the two elements is there twice.
  run mutantOtherElementIsDoubledTest = init
    .then(push(Small)).then(mutantOtherElement(3)).expect(not(invariant))

  // fraktor-added: the elements of the run have a cell each.
  run mutantBoxBreaksUpTheRunTest = init
    .then(push(Small)).then(push(Small)).then(mutantBoxBreaksUpTheRun).expect(not(invariant))

  // fraktor-added: the elements of the run get a cell each on the other side.
  run mutantReceiveBreaksUpTheRunTest = init
    .then(push(Small)).then(push(Small)).then(push(InBox)).then(flush(Running))
    .then(mutantReceiveBreaksUpTheRun).expect(not(invariant))

  // fraktor-added: the second element arrives first.
  run mutantReceiveTakesTheLastTest = init
    .then(pull).then(push(Small)).then(push(Small)).then(flush(Running))
    .then(mutantReceiveTakesTheLast).then(grab).expect(not(invariant))

  // fraktor-added: the first element is gone.
  run mutantPullLosesAnElementTest = init
    .then(push(Small)).then(push(Other)).then(flush(Running)).then(receive)
    .then(mutantPullLosesAnElement).expect(not(invariant))

  // fraktor-added: the completion drops the buffer.
  run mutantCompletionDropsTheBufferTest = init
    .then(push(Small)).then(push(Small)).then(flush(Completing)).then(receive)
    .then(mutantHearConfusesTheEnds).expect(not(invariant))

  // fraktor-added: the failure keeps the buffer.
  run mutantFailureKeepsTheBufferTest = init
    .then(push(Small)).then(push(Other)).then(flush(Failing)).then(receive)
    .then(mutantHearConfusesTheEnds).expect(not(invariant))

  // fraktor-added: the buffer outlives the cancellation.
  run mutantCancelKeepsTheBufferTest = init
    .then(push(Small)).then(push(Other)).then(flush(Running)).then(receive)
    .then(mutantCancelKeepsTheBuffer).expect(not(invariant))

  // fraktor-added: the event outlives the abort.
  run mutantAbortForgetsTheEventTest = init
    .then(push(Small)).then(push(Other)).then(flush(Running))
    .then(mutantAbortForgets(true)).expect(not(invariant))

  // fraktor-added: the element in the connection outlives the abort.
  run mutantAbortForgetsTheConnectionTest = init
    .then(pull).then(push(Small)).then(flush(Running)).then(receive)
    .then(mutantAbortForgets(false)).expect(not(invariant))

  // fraktor-added: a block is left without its graph.
  run mutantReleaseKeepsTheRunTest = init
    .then(push(Other)).then(flush(Running)).then(abort)
    .then(mutantReleaseKeepsTheRun).expect(not(invariant))
}
