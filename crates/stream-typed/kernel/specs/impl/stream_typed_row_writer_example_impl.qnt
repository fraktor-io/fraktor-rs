// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `row_writer` of the `stream_typed_actor_sink_ack` example behind `ActorSink::actor_ref_with_backpressure`: a
// batch of rows, the acknowledgement that the writer holds back, and the rows that wait in the sink meanwhile.
// The replay runs a real stream into the real actor.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:53-111
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:74-92
// Differences: none in the protocol of the sink. Pekko has no such writer: its example shows only the messages.
//
// Actions and what the replay does. Each step lasts until no actor has work left:
// - `open` -> runs `every_reading(8)` into `row_sink(writer)`
// - `offerRow` -> the source emits the next row
// - `completeSource`, `completeWhileHeld` -> the source completes
// - `failSource`, `failWhileHeld` -> the source fails
// - `store`, `storeHeldBatch`, `lateStore` -> the disk sends `RowEvent::Stored` to the writer
//
// Left out: a full buffer of the sink or of the source, which take 16 and 8 rows, and the end of the writer from
// outside, which `sinkTargetTerminates` in `stream_typed_actor_source_sink_contract.qnt` covers.
module stream_typed_row_writer_example_impl {
  import stream_typed_row_writer_example_rules as contract from "../boundary/stream_typed_row_writer_example_rules"

  // fraktor-added: `buffered` counts the rows that wait in the sink, and `batch` the ones that wait for the disk.
  // `held` tells whether the writer holds an acknowledgement back, and `told` whether it knows that the source
  // has completed.
  type State = {
    buffered: int,
    batch: int,
    held: bool,
    told: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a new writer without a stream.
  pure val initial: State = { buffered: 0, batch: 0, held: false, told: false, seen: contract::initial }

  // fraktor-added: the stream runs and its source has not ended.
  pure def flowing(s: State): bool =
    s.seen.opened and s.seen.upstream == contract::Flowing

  // fraktor-added: the writer stores the rest of its rows and stops.
  pure def finishes(s: State): State =
    { ...s, batch: 0, held: false, told: true, seen: contract::completes(s.seen, s.batch) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:58-65
  // The writer acknowledges each row that leaves room in its batch, so the sink sends until its buffer is empty
  // or the batch is full. With an empty buffer, a completion that waited goes out.
  pure def flows(s: State): State = {
    val room = contract::BATCH_SIZE - s.batch
    val count = if (s.buffered < room) s.buffered else room
    val full = count == room
    val moved = {
      ...s,
      buffered: s.buffered - count,
      batch: s.batch + count,
      held: full,
      seen: contract::takes(s.seen, count, full),
    }
    if (not(full) and s.seen.upstream == contract::Finished) finishes(moved) else moved
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:87-94
  pure def offered(s: State): State = {
    val more = { ...s, buffered: s.buffered + 1, seen: contract::offers(s.seen) }
    if (s.held) more else flows(more)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:96-99
  // The sink does not wait for the acknowledgement of the last row. It waits only while its buffer has rows.
  pure def completed(s: State): State = {
    val ended = { ...s, told: s.buffered == 0, seen: contract::sourceEnds(s.seen, contract::Finished) }
    if (s.held) ended else finishes(ended)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:101-105
  // The failure overtakes the rows in the buffer of the sink.
  pure def breaks(s: State): State = {
    ...s,
    buffered: 0,
    batch: 0,
    held: false,
    seen: contract::fails(contract::sourceEnds(s.seen, contract::Broken), s.batch),
  }

  // fraktor-added: the disk stores the batch, and the writer sends the acknowledgement that it held back.
  pure def stored(s: State): State = {
    val after = { ...s, batch: 0, held: false, seen: contract::stores(s.seen, s.batch) }
    if (s.told) finishes(after) else flows(after)
  }

  // fraktor-added: the source has emitted `count` rows and still runs, and the first batch waits for the disk. The
  // negative controls start here, so that each of them shows the same numbers in every walk.
  pure def firstBatchWaits(s: State, count: int): bool =
    flowing(s) and s.held and s.seen.offered == count and s.seen.confirmed == 0

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:70-75
  action open: bool = all {
    not(state.seen.opened),
    state' = { ...state, seen: contract::opens(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:74-92
  action offerRow: bool = all {
    flowing(state),
    state.seen.offered < contract::MAX_ROWS,
    state' = offered(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:96-99
  action completeSource: bool = all {
    flowing(state),
    not(state.held),
    state' = completed(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:96-99
  action completeWhileHeld: bool = all {
    flowing(state),
    state.held,
    state' = completed(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:101-105
  action failSource: bool = all {
    flowing(state),
    not(state.held),
    state' = breaks(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:101-105
  action failWhileHeld: bool = all {
    flowing(state),
    state.held,
    state' = breaks(state),
  }

  // fraktor-added: the disk is done although no batch is full.
  action store: bool = all {
    state.seen.end == contract::Working,
    not(state.held),
    state' = stored(state),
  }

  // fraktor-added: the disk is done with the full batch.
  action storeHeldBatch: bool = all {
    state.held,
    state' = stored(state),
  }

  // fraktor-added: the disk is done after the writer has stopped, which changes nothing.
  action lateStore: bool = all {
    state.seen.end != contract::Working,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    open,
    offerRow,
    completeSource,
    completeWhileHeld,
    failSource,
    failWhileHeld,
    store,
    storeHeldBatch,
    lateStore,
  }

  // fraktor-added: the part of `step` whose walks fill batches and end while the writer holds an acknowledgement.
  action heldStep: bool = any { open, offerRow, completeWhileHeld, failWhileHeld, storeHeldBatch, lateStore }

  // fraktor-added: negative control, a writer that completes although the disk has not stored the full batch.
  action mutantCompletesWhileHeld: bool = all {
    firstBatchWaits(state, 2),
    state' = { ...finishes(state), seen: contract::completes(contract::sourceEnds(state.seen, contract::Finished), 2) },
  }

  // fraktor-added: next-state relation with `mutantCompletesWhileHeld`.
  action mutantCompletesWhileHeldStep: bool = any { open, offerRow, mutantCompletesWhileHeld }

  // fraktor-added: negative control, a writer that works on after the disk has stored the last batch.
  action mutantForgetsCompletion: bool = all {
    state.told,
    state.seen.offered == 2,
    state.seen.confirmed == 0,
    state' = { ...state, batch: 0, held: false, seen: contract::stores(state.seen, 2) },
  }

  // fraktor-added: next-state relation with `mutantForgetsCompletion`.
  action mutantForgetsCompletionStep: bool = any { open, offerRow, completeWhileHeld, mutantForgetsCompletion }

  // fraktor-added: negative control, a completion that overtakes the row in the buffer of the sink.
  action mutantCompletionSkipsBuffer: bool = all {
    state.held,
    state.seen.upstream == contract::Finished,
    state.seen.offered == 3,
    state.seen.confirmed == 0,
    state' = finishes({ ...state, batch: 0, seen: contract::stores(state.seen, 2) }),
  }

  // fraktor-added: next-state relation with `mutantCompletionSkipsBuffer`.
  action mutantCompletionSkipsBufferStep: bool = any { open, offerRow, completeWhileHeld, mutantCompletionSkipsBuffer }

  // fraktor-added: negative control, a completion that loses the rows of a batch that is not full.
  action mutantCompletionLosesRows: bool = all {
    state.seen.upstream == contract::Flowing,
    not(state.held),
    state.seen.offered == 1,
    state' = {
      ...state,
      batch: 0,
      seen: {
        ...contract::completes(contract::sourceEnds(state.seen, contract::Finished), 0),
        dropped: 1,
      },
    },
  }

  // fraktor-added: next-state relation with `mutantCompletionLosesRows`.
  action mutantCompletionLosesRowsStep: bool = any { open, offerRow, mutantCompletionLosesRows }

  // fraktor-added: negative control, a failure that waits until the disk has stored the full batch.
  action mutantFailureWaitsForDisk: bool = all {
    firstBatchWaits(state, 2),
    state' = { ...state, seen: contract::sourceEnds(state.seen, contract::Broken) },
  }

  // fraktor-added: next-state relation with `mutantFailureWaitsForDisk`.
  action mutantFailureWaitsForDiskStep: bool = any { open, offerRow, mutantFailureWaitsForDisk }

  // fraktor-added: negative control, a failure that counts the held batch as stored.
  action mutantFailureStoresBatch: bool = all {
    firstBatchWaits(state, 2),
    state' = {
      ...breaks(state),
      seen: { ...breaks(state).seen, stored: 2, dropped: 0 },
    },
  }

  // fraktor-added: next-state relation with `mutantFailureStoresBatch`.
  action mutantFailureStoresBatchStep: bool = any { open, offerRow, mutantFailureStoresBatch }

  // fraktor-added: negative control, a failure that lets the row in the buffer of the sink go first.
  action mutantFailureWaitsForBuffer: bool = all {
    firstBatchWaits(state, 3),
    state' = {
      ...breaks(state),
      seen: { ...breaks(state).seen, rows: 3, dropped: 3 },
    },
  }

  // fraktor-added: next-state relation with `mutantFailureWaitsForBuffer`.
  action mutantFailureWaitsForBufferStep: bool = any { open, offerRow, mutantFailureWaitsForBuffer }

  // fraktor-added: negative control, a writer that reports the failure and does not stop.
  action mutantOutlivesFailure: bool = all {
    firstBatchWaits(state, 2),
    state' = { ...breaks(state), seen: { ...breaks(state).seen, stopped: false } },
  }

  // fraktor-added: next-state relation with `mutantOutlivesFailure`.
  action mutantOutlivesFailureStep: bool = any { open, offerRow, mutantOutlivesFailure }

  // fraktor-added: negative control, a disk whose answer still counts after the failure.
  action mutantStoresAfterFailure: bool = all {
    state.seen.end == contract::Failed,
    state.seen.dropped == 2,
    state.seen.confirmed == 0,
    state' = { ...state, seen: { ...state.seen, stored: 2, dropped: 0 } },
  }

  // fraktor-added: next-state relation with `mutantStoresAfterFailure`.
  action mutantStoresAfterFailureStep: bool = any { open, offerRow, failWhileHeld, mutantStoresAfterFailure }

  // fraktor-added: negative control, a writer that acknowledges the row that fills the batch.
  action mutantAcceptsFullBatch: bool = all {
    firstBatchWaits(state, 2),
    state' = { ...state, seen: contract::takes(contract::offers(state.seen), 1, false) },
  }

  // fraktor-added: next-state relation with `mutantAcceptsFullBatch`.
  action mutantAcceptsFullBatchStep: bool = any { open, offerRow, mutantAcceptsFullBatch }

  // fraktor-added: negative control, a writer that does not send the held acknowledgement once the disk is done.
  action mutantKeepsAcknowledgement: bool = all {
    firstBatchWaits(state, 3),
    state' = { ...state, batch: 0, seen: contract::stores(state.seen, 2) },
  }

  // fraktor-added: next-state relation with `mutantKeepsAcknowledgement`.
  action mutantKeepsAcknowledgementStep: bool = any { open, offerRow, mutantKeepsAcknowledgement }

  // fraktor-added: what the sink and the writer hold is exactly what the contract has not seen yet.
  val nothingIsForgotten: bool = and {
    state.held == (state.batch == contract::BATCH_SIZE),
    state.buffered > 0 implies state.held,
    state.told and state.seen.end == contract::Working implies state.held and state.buffered == 0,
    state.seen.end == contract::Working implies and {
      state.seen.offered == state.seen.rows + state.buffered,
      state.batch == contract::outstanding(state.seen),
    },
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    nothingIsForgotten,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:74-92
  run fullBatchStopsTheStreamTest = init
    .then(open).then(3.reps(_ => offerRow))
    .expect(state.held and state.seen.rows == 2 and state.seen.waits == 1 and invariant)
    .then(storeHeldBatch).expect(state.seen.rows == 3 and state.seen.stored == 2 and invariant)

  // fraktor-added: a completion while the writer holds an acknowledgement waits for the disk.
  run completionWaitsForTheDiskTest = init
    .then(open).then(2.reps(_ => offerRow)).then(completeWhileHeld)
    .expect(state.told and not(state.seen.stopped) and invariant)
    .then(storeHeldBatch).expect(state.seen.end == contract::Completed and state.seen.stored == 2 and invariant)
    .then(lateStore).expect(state.seen.stored == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:58-65
  run completionWaitsForTheBufferTest = init
    .then(open).then(5.reps(_ => offerRow)).then(completeWhileHeld)
    .expect(not(state.told) and state.buffered == 3 and invariant)
    .then(storeHeldBatch).expect(state.held and state.seen.rows == 4 and state.seen.waits == 2 and invariant)
    .then(storeHeldBatch).expect(state.seen.end == contract::Completed and state.seen.stored == 5 and invariant)

  // fraktor-added: a completion stores a batch that is not full, and an empty stream stores nothing.
  run completionStoresTheRestTest = init
    .then(open).then(offerRow).then(completeSource)
    .expect(state.seen.end == contract::Completed and state.seen.stored == 1 and invariant)
    .then(init).then(open).then(completeSource)
    .expect(state.seen.end == contract::Completed and state.seen.stored == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:101-105
  run failureOvertakesTheBufferTest = init
    .then(open).then(3.reps(_ => offerRow)).then(failWhileHeld)
    .expect(state.seen.end == contract::Failed and state.seen.dropped == 2 and state.seen.rows == 2 and invariant)
    .then(lateStore).expect(state.seen.stored == 0 and invariant)

  // fraktor-added: a failure keeps the rows that the disk has stored.
  run failureKeepsTheStoredRowsTest = init
    .then(store).then(open).then(offerRow).then(store).then(offerRow).then(failSource)
    .expect(state.seen.stored == 1 and state.seen.dropped == 1 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(open).then(2.reps(_ => offerRow)).then(mutantCompletesWhileHeld).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerRow)).then(completeWhileHeld).then(mutantForgetsCompletion)
    .expect(not(invariant))
    .then(init).then(open).then(3.reps(_ => offerRow)).then(completeWhileHeld).then(mutantCompletionSkipsBuffer)
    .expect(not(invariant))
    .then(init).then(open).then(offerRow).then(mutantCompletionLosesRows).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerRow)).then(mutantFailureWaitsForDisk).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerRow)).then(mutantFailureStoresBatch).expect(not(invariant))
    .then(init).then(open).then(3.reps(_ => offerRow)).then(mutantFailureWaitsForBuffer).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerRow)).then(mutantOutlivesFailure).expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerRow)).then(failWhileHeld).then(mutantStoresAfterFailure)
    .expect(not(invariant))
    .then(init).then(open).then(2.reps(_ => offerRow)).then(mutantAcceptsFullBatch).expect(not(invariant))
    .then(init).then(open).then(3.reps(_ => offerRow)).then(mutantKeepsAcknowledgement).expect(not(invariant))
}
