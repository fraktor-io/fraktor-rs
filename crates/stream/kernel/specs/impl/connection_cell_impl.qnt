// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a connection uses one cell for element after element (`interpreter/connection.rs`, #101).
//
// | spec | Rust |
// |---|---|
// | `pending`, `delivered` | `Connection::slot`, `Connection::delivered_slot` |
// | `InCell`, `Boxed` | `ElementPayload::Cell`, `ElementPayload::Boxed` |
// | `spare` | `Connection::spare`, whose cell is empty |
// | `Small`, `Other`, `Large` | the three element types of the replay, of `bytesOf` bytes |
// | `isReused` | `CellReuse::is_reused` of `fraktor-stream-kernel-domain`, for every size in `tools/lean/product/CellReuse` |
// | `push` | `StageContext::push`, or `push_any` with a box of the stage if `isBoxed` |
// | `grab`, `grabBoxed` | `StageContext::grab` of the type `wanted`, `StageContext::grab_any` |
// | `release`, `clear` | `Connection::release_stage_owner` for both stages, `Connection::clear_all` |
//
// `blocks` counts the memory blocks that were allocated for elements, those of the stages included. `held` and
// `kept` follow from the slots and the spare.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the model has no panic in the `Drop` of an
// element. `tests/element_drop_test.rs` and `interpreter/connection_test.rs` show that the element has left the
// connection by then. An element cannot reach the connection from its `Drop`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:117-127, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:398-409, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-822, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-935, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-829, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:872-893
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:98-110, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:351-417, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:599-715, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:1069-1107, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:318-359
// Differences: Pekko's slot holds a reference to an element that the stage has allocated. fraktor moves the element
// into the connection, which therefore needs memory for it. Which block a connection uses again has no
// counterpart in Pekko.
module connection_cell_impl {
  import connection_cell_rules as contract from "../boundary/connection_cell_boundary"

  // fraktor-added: the types of the elements.
  type Kind = Small | Other | Large

  // fraktor-added: how a slot holds its element.
  type Payload = Nothing | Boxed(Kind) | InCell(Kind)

  // fraktor-added: `Filled` occurs only in a negative control.
  type Spare = NoSpare | Empty(Kind) | Filled(Kind)

  // The port as far as the slots depend on it. `LeftAsked` has an upstream that still sees a demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:46-58
  type Port = Idle | Asked | Pushed | LeftAsked | Left

  // fraktor-added: one record for the port, the slots, what can be counted from outside, and the contract state.
  type State = {
    port: Port,
    pending: Payload,
    delivered: Payload,
    spare: Spare,
    held: int,
    kept: int,
    blocks: int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Pull
    | Push({ element: Kind, isBoxed: bool })
    | PushToLeaver({ element: Kind })
    | Deliver
    | Grab({ wanted: Kind })
    | GrabBoxed
    | Cancel
    | End({ isFailure: bool })
    | Release
    | Clear

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:124-127
  pure val initial: State = {
    port: Idle, pending: Nothing, delivered: Nothing, spare: NoSpare, held: 0, kept: 0, blocks: 0,
    seen: contract::initial,
  }

  // fraktor-added: the elements in a slot, which are also its blocks.
  pure def sizeOf(payload: Payload): int = if (payload == Nothing) 0 else 1

  // fraktor-added: brings `held` and `kept` in line with the slots and the spare.
  pure def counted(s: State): State = {
    val inSlots = sizeOf(s.pending) + sizeOf(s.delivered)
    val inSpare = match s.spare { | Filled(_) => 1 | _ => 0 }
    { ...s, held: inSlots + inSpare, kept: inSlots + (if (s.spare == NoSpare) 0 else 1) }
  }

  // fraktor-added: the spare once the element of `payload` is gone.
  pure def spareAfter(s: State, payload: Payload): Spare =
    match payload { | InCell(kind) => Empty(kind) | _ => s.spare }

  // fraktor-added: the size of an element type in bytes.
  pure def bytesOf(kind: Kind): int = match kind { | Small => 32 | Other => 64 | Large => 96 }

  // fraktor-added: a type without a size needs no memory, and one above 64 bytes would leave too much with an idle
  // connection.
  pure def isReused(bytes: int): bool = 0 < bytes and bytes <= 64

  // A typed push of an element whose type has a cell uses the spare, or replaces it with a cell for its type.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:872-881
  pure def stored(s: State, element: Kind, isBoxed: bool): State =
    if (isBoxed or not(isReused(bytesOf(element)))) { ...s, pending: Boxed(element), blocks: s.blocks + 1 }
    else {
      ...s, pending: InCell(element), spare: NoSpare,
      blocks: s.blocks + (if (s.spare == Empty(element)) 0 else 1),
    }

  // fraktor-added: an element in a cell needs a box of its own when a stage takes it without its type.
  pure def boxesToGrab(payload: Payload): int = match payload { | InCell(_) => 1 | _ => 0 }

  // fraktor-added: whether a grab of the type `wanted` finds it in the cell.
  pure def isTyped(payload: Payload, wanted: Kind): bool = payload == InCell(wanted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:124-127
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-752
  action pull: bool = all {
    state.port == Idle, state.seen.isOwned, not(state.seen.isEnded),
    state' = counted({
      ...state, port: Asked, delivered: Nothing, spare: spareAfter(state, state.delivered),
      seen: contract::pulls(state.seen),
    }),
    lastAction' = Pull,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:872-881
  action push(element: Kind, isBoxed: bool): bool = all {
    state.port == Asked, state.seen.isOwned, not(state.seen.isEnded),
    state' = counted({ ...stored(state, element, isBoxed), port: Pushed, seen: contract::pushes(state.seen) }),
    lastAction' = Push({ element: element, isBoxed: isBoxed }),
  }

  // The upstream has not heard of the cancellation, so its push is ignored.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:662-683
  action pushToLeaver(element: Kind): bool = all {
    state.port == LeftAsked, state.seen.isOwned,
    state' = { ...state, port: Left },
    lastAction' = PushToLeaver({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:709-718
  action deliver: bool = all {
    state.port == Pushed, state.seen.isOwned,
    state' = counted({
      ...state, port: Idle, pending: Nothing, delivered: state.pending, seen: contract::delivers(state.seen),
    }),
    lastAction' = Deliver,
  }

  // A grab of another type takes the element without its type first, and drops it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:799-829
  action grab(wanted: Kind): bool = all {
    state.delivered != Nothing, state.seen.isOwned,
    state' = counted({
      ...state, delivered: Nothing, spare: spareAfter(state, state.delivered), seen: contract::grabs(state.seen),
      blocks: state.blocks + (if (isTyped(state.delivered, wanted)) 0 else boxesToGrab(state.delivered)),
    }),
    lastAction' = Grab({ wanted: wanted }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:799-829
  action grabBoxed: bool = all {
    state.delivered != Nothing, state.seen.isOwned,
    state' = counted({
      ...state, delivered: Nothing, spare: spareAfter(state, state.delivered), seen: contract::grabs(state.seen),
      blocks: state.blocks + boxesToGrab(state.delivered),
    }),
    lastAction' = GrabBoxed,
  }

  // An element of an upstream that has ended stays available, but not one that is still on its way.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  action cancel: bool = all {
    Set(Idle, Asked, Pushed).contains(state.port), state.seen.isOwned,
    state' = {
      val withoutPending = { ...state, spare: spareAfter(state, state.pending) }
      counted({
        ...state,
        port: if (state.port == Asked and not(state.seen.isEnded)) LeftAsked else Left,
        pending: Nothing, delivered: if (state.seen.isEnded) state.delivered else Nothing,
        spare: if (state.seen.isEnded) withoutPending.spare else spareAfter(withoutPending, state.delivered),
        seen: contract::cancels(state.seen),
      })
    },
    lastAction' = Cancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-917
  action end(isFailure: bool): bool = all {
    Set(Idle, Asked, Pushed).contains(state.port), state.seen.isOwned, not(state.seen.isEnded),
    state' = { ...state, seen: contract::ends(state.seen) },
    lastAction' = End({ isFailure: isFailure }),
  }

  // Both stages stop. An element that can still be grabbed stays, and the spare goes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-822
  action release: bool = all {
    state.seen.isOwned, state.pending == Nothing,
    state.seen.isEnded or Set(LeftAsked, Left).contains(state.port),
    state' = counted({ ...state, spare: NoSpare, seen: contract::releases(state.seen) }),
    lastAction' = Release,
  }

  // The interpreter is finished, which it can be more than once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:398-409
  action clear: bool = all {
    state' = counted({
      ...state, pending: Nothing, delivered: Nothing, spare: NoSpare, seen: contract::clears(state.seen),
    }),
    lastAction' = Clear,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(Small, Other, Large).oneOf()
    nondet flag = Bool.oneOf()
    any {
      pull, push(element, flag), pushToLeaver(element), deliver, grab(element), grabBoxed, cancel, end(flag),
      release, clear,
    }
  }

  // fraktor-added: negative control, a pull puts the cell aside without emptying it.
  action mutantPullKeepsTheElement: bool = all {
    state.delivered == InCell(Small),
    state' = counted({
      ...state, port: Asked, delivered: Nothing, spare: Filled(Small), seen: contract::pulls(state.seen),
    }),
    lastAction' = Pull,
  }

  // fraktor-added: negative control, a cancellation leaves the element that is on its way.
  action mutantCancelLeavesThePendingElement: bool = all {
    state.pending != Nothing,
    state' = { ...state, port: Left, seen: contract::cancels(state.seen) },
    lastAction' = Cancel,
  }

  // fraktor-added: negative control, the end of the upstream drops an element that was not grabbed.
  action mutantEndDropsTheElement: bool = all {
    state.delivered != Nothing,
    state' = counted({
      ...state, delivered: Nothing, spare: spareAfter(state, state.delivered), seen: contract::ends(state.seen),
    }),
    lastAction' = End({ isFailure: true }),
  }

  // fraktor-added: negative control, a connection that no stage owns keeps its cell.
  action mutantReleaseKeepsTheSpare: bool = all {
    state.spare != NoSpare, state.port == Left,
    state' = { ...state, seen: contract::releases(state.seen) },
    lastAction' = Release,
  }

  // fraktor-added: a cell is either in a slot or spare, and a spare cell is empty.
  val thereIsOneCell: bool = {
    val cells = boxesToGrab(state.pending) + boxesToGrab(state.delivered) + (if (state.spare == NoSpare) 0 else 1)
    and { cells <= 1, match state.spare { | Filled(_) => false | _ => true } }
  }

  // fraktor-added: the slots show what the contract says.
  val slotsMatchTheContract: bool = and {
    state.pending != Nothing iff state.seen.hasPending,
    state.delivered != Nothing iff state.seen.hasAvailable,
  }

  // fraktor-added: the promise, and what it rests on.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.held, state.kept),
    thereIsOneCell,
    slotsMatchTheContract,
  }

  // fraktor-added: the second element needs no block.
  run aCellIsUsedAgainTest = init
    .then(pull).then(push(Small, false)).expect(state.blocks == 1 and invariant)
    .then(deliver).then(grab(Small)).expect(state.held == 0 and state.kept == 1 and invariant)
    .then(pull).then(push(Small, false)).expect(state.blocks == 1 and state.held == 1 and invariant)
    .then(deliver).then(grab(Small)).expect(state.blocks == 1 and invariant)

  // The first element is dropped at the second pull, and its cell takes the second element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:98-110
  run aPullDropsTheUngrabbedElementTest = init
    .then(pull).then(push(Small, false)).then(deliver).expect(state.held == 1 and invariant)
    .then(pull).expect(state.held == 0 and state.kept == 1 and invariant)
    .then(push(Small, false)).then(deliver).expect(state.blocks == 1 and state.held == 1 and invariant)

  // fraktor-added: each change of the type needs a new cell, and the old one goes.
  run aCellForAnotherTypeMakesWayTest = init
    .then(pull).then(push(Small, false)).then(deliver).then(grab(Small))
    .then(pull).then(push(Other, false)).expect(state.blocks == 2 and state.kept == 1 and invariant)
    .then(deliver).then(grab(Other))
    .then(pull).then(push(Small, false)).expect(state.blocks == 3 and state.kept == 1 and invariant)

  // fraktor-added: a large element and one in the box of a stage pass by the spare.
  run aBoxPassesBesideTheSpareTest = init
    .then(pull).then(push(Small, false)).then(deliver).then(grab(Small))
    .then(pull).then(push(Large, false)).expect(state.blocks == 2 and state.kept == 2 and invariant)
    .then(deliver).then(grab(Large)).expect(state.kept == 1 and invariant)
    .then(pull).then(push(Other, true)).then(deliver).then(grab(Other)).expect(state.blocks == 3 and invariant)
    .then(pull).then(push(Small, false)).expect(state.blocks == 3 and state.kept == 1 and invariant)

  // fraktor-added: a stage that hands boxes on pays for one box per element.
  run aGrabWithoutTheTypeNeedsABoxTest = init
    .then(pull).then(push(Small, false)).then(deliver)
    .then(grabBoxed).expect(state.blocks == 2 and state.kept == 1 and invariant)
    .then(pull).then(push(Small, false)).then(deliver)
    .then(grab(Other)).expect(state.blocks == 3 and state.held == 0 and state.kept == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:599-683
  run aCancellationDropsThePendingElementTest = init
    .then(pull).then(push(Small, false))
    .then(cancel).expect(state.held == 0 and state.kept == 1 and invariant)
    .then(release).expect(state.kept == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:685-715
  run aCancellationDropsTheUngrabbedElementTest = init
    .then(pull).then(push(Small, false)).then(deliver)
    .then(cancel).expect(state.held == 0 and invariant)
    .then(release).expect(state.kept == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:662-683
  run anIgnoredPushStoresNothingTest = init
    .then(pull).then(cancel)
    .then(pushToLeaver(Small)).expect(state.held == 0 and state.blocks == 0 and invariant)
    .then(release).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:351-417
  run aCompletionKeepsTheElementTest = init
    .then(pull).then(push(Small, false))
    .then(end(false)).expect(state.held == 1 and invariant)
    .then(deliver).expect(state.seen.hasAvailable and invariant)
    .then(grab(Small)).expect(state.held == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:1069-1107
  run aFailureKeepsTheElementTest = init
    .then(pull).then(push(Small, false)).then(deliver)
    .then(end(true)).expect(state.held == 1 and invariant)
    .then(cancel).expect(state.held == 1 and invariant)
    .then(grab(Small)).expect(state.held == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:814-817
  run aGrabbableElementOutlivesItsStagesTest = init
    .then(pull).then(push(Small, false)).then(deliver).then(end(false))
    .then(release).expect(state.held == 1 and state.kept == 1 and invariant)
    .then(clear).expect(state.held == 0 and state.kept == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:318-359
  run aFinishedInterpreterKeepsNothingTest = init
    .then(pull).then(push(Small, false))
    .then(clear).expect(state.held == 0 and state.kept == 0 and invariant)
    .then(clear).expect(invariant)

  // fraktor-added: the element is still there after the pull.
  run mutantPullKeepsTheElementTest = init
    .then(pull).then(push(Small, false)).then(deliver)
    .then(mutantPullKeepsTheElement)
    .expect(not(contract::contractHolds(state.seen, state.held, state.kept)))

  // fraktor-added: the element is still there after the cancellation.
  run mutantCancelLeavesThePendingElementTest = init
    .then(pull).then(push(Small, false))
    .then(mutantCancelLeavesThePendingElement)
    .expect(not(contract::contractHolds(state.seen, state.held, state.kept)))

  // fraktor-added: the element is gone after the failure.
  run mutantEndDropsTheElementTest = init
    .then(pull).then(push(Small, false)).then(deliver)
    .then(mutantEndDropsTheElement)
    .expect(not(contract::contractHolds(state.seen, state.held, state.kept)))

  // fraktor-added: the memory is still there after the stages.
  run mutantReleaseKeepsTheSpareTest = init
    .then(pull).then(push(Small, false)).then(cancel)
    .then(mutantReleaseKeepsTheSpare)
    .expect(not(contract::contractHolds(state.seen, state.held, state.kept)))
}
