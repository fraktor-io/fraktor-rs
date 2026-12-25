// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Collection of the snapshots of the running streams of a materializer.
//
// Written from Apache Pekko v2.0.0:
// - `stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:236-257`:
//   the supervisor starts one collector for each question, with its children minus the collectors
//   that still run.
// - `stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:269-310`:
//   the collector watches and asks each child, answers at once when there is none, forgets a child
//   that answered or stopped, and fails the question when its timeout ends first.
// - `stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1056-1061`:
//   a stream answers with the state that its interpreters have at that moment.
// - `stream/src/main/scala/org/apache/pekko/stream/snapshot/MaterializerState.scala:38-72`.
// - `stream-tests/src/test/scala/org/apache/pekko/stream/snapshot/MaterializerStateSpec.scala:31-46,77-96`:
//   a running stream is one snapshot, and a stopped stage of a running stream is a stopped logic.
//
// Deliberate limits: a step ends when every actor is at rest, so each running stream has answered
// before the next step. A child that never answers stands for a stream actor that is busy. The stop
// of the supervisor is left out: the collector stops with it, and only the ask of the caller ends.

module stream_snapshot_collection_contract {
  // `Idle`: not asked. `Waiting`: a collector waits. `Answered`: success. `Failed`: timeout.
  type Seen = { streams: int, stopped: int }
  // `seen` is what the streams told the collector, `answer` what the caller has got.
  type Query = { phase: str, waits: Set[int], seen: Seen, answer: Seen }

  type Action =
    | Init
    | StreamStarts
    | StageStops
    | StreamStops
    | SilentOneStarts
    | SilentTwoStarts
    | SilentOneStops
    | SilentTwoStops
    | AskFirst
    | AskSecond
    | TimeoutEnds

  var lastAction: Action
  // Running streams whose stages all run, and running streams with one stopped stage.
  var whole: int
  var partial: int
  // Children that never answer.
  var silent: Set[int]
  var first: Query
  var second: Query

  val SILENT = Set(1, 2)

  val nothing: Seen = { streams: 0, stopped: 0 }
  val idle: Query = { phase: "Idle", waits: Set(), seen: nothing, answer: nothing }
  val live: Seen = { streams: whole + partial, stopped: partial }

  // The collector answers when no child is left to respond (`:278-280,304-309`).
  def waitFor(waits: Set[int], seen: Seen): Query =
    if (waits == Set()) { phase: "Answered", waits: waits, seen: seen, answer: seen }
    else { phase: "Waiting", waits: waits, seen: seen, answer: nothing }

  // The collector forgets a child that stopped (`:295-297`).
  def forget(q: Query, id: int): Query =
    if (q.phase == "Waiting") waitFor(q.waits.exclude(Set(id)), q.seen) else q

  // The question fails, also when some streams have answered (`:298-301`).
  def expire(q: Query): Query =
    if (q.phase == "Waiting") q.with("phase", "Failed") else q

  action init = all {
    lastAction' = Init,
    whole' = 0,
    partial' = 0,
    silent' = Set(),
    first' = idle,
    second' = idle,
  }

  action streamStarts = all {
    whole < 2,
    lastAction' = StreamStarts,
    whole' = whole + 1,
    partial' = partial,
    silent' = silent,
    first' = first,
    second' = second,
  }

  action stageStops = all {
    whole > 0,
    partial < 2,
    lastAction' = StageStops,
    whole' = whole - 1,
    partial' = partial + 1,
    silent' = silent,
    first' = first,
    second' = second,
  }

  action streamStops = all {
    partial > 0,
    lastAction' = StreamStops,
    whole' = whole,
    partial' = partial - 1,
    silent' = silent,
    first' = first,
    second' = second,
  }

  action silentStarts = {
    nondet id = SILENT.oneOf()
    all {
      not(silent.contains(id)),
      lastAction' = if (id == 1) SilentOneStarts else SilentTwoStarts,
      whole' = whole,
      partial' = partial,
      silent' = silent.union(Set(id)),
      first' = first,
      second' = second,
    }
  }

  action silentStops = {
    nondet id = SILENT.oneOf()
    all {
      silent.contains(id),
      lastAction' = if (id == 1) SilentOneStops else SilentTwoStops,
      whole' = whole,
      partial' = partial,
      silent' = silent.exclude(Set(id)),
      first' = forget(first, id),
      second' = forget(second, id),
    }
  }

  action askFirst = all {
    first.phase == "Idle",
    lastAction' = AskFirst,
    whole' = whole,
    partial' = partial,
    silent' = silent,
    first' = waitFor(silent, live),
    second' = second,
  }

  // The collector of the first question is a child of the supervisor too, and is not asked.
  action askSecond = all {
    first.phase != "Idle",
    second.phase == "Idle",
    lastAction' = AskSecond,
    whole' = whole,
    partial' = partial,
    silent' = silent,
    first' = first,
    second' = waitFor(silent, live),
  }

  action timeoutEnds = all {
    lastAction' = TimeoutEnds,
    whole' = whole,
    partial' = partial,
    silent' = silent,
    first' = expire(first),
    second' = expire(second),
  }

  action step = any {
    streamStarts,
    stageStops,
    streamStops,
    silentStarts,
    silentStops,
    askFirst,
    askSecond,
    timeoutEnds,
  }

  val queries = Set(first, second)

  // An answer shows the streams as they are when they are asked.
  val inv_answer_is_live = and {
    lastAction == AskFirst implies (first.seen.streams == whole + partial and first.seen.stopped == partial),
    lastAction == AskSecond implies (second.seen.streams == whole + partial and second.seen.stopped == partial),
  }

  // Only a child that runs and has not answered holds a question up, never another collector.
  val inv_waits_for_silent_children =
    queries.forall(q => q.phase == "Waiting" implies (q.waits != Set() and q.waits.subseteq(silent)))

  // A question that some child never answered does not succeed.
  val inv_success_is_complete =
    queries.forall(q => q.phase == "Answered" implies q.waits == Set())

  val inv_timeout_ends_every_question =
    lastAction == TimeoutEnds implies queries.forall(q => q.phase != "Waiting")

  val invariant = all {
    inv_answer_is_live,
    inv_waits_for_silent_children,
    inv_success_is_complete,
    inv_timeout_ends_every_question,
  }

  run noStreamAnswersAtOnceTest =
    init
      .then(askFirst)
      .expect(first.phase == "Answered" and first.answer.streams == 0)

  run stoppedStageIsSeenTest =
    init
      .then(streamStarts)
      .then(askFirst)
      .then(stageStops)
      .then(askSecond)
      .expect(first.answer.stopped == 0 and second.phase == "Answered" and second.answer.streams == 1 and second.answer.stopped == 1)

  run stoppedStreamIsGoneTest =
    init
      .then(streamStarts)
      .then(streamStarts)
      .then(stageStops)
      .then(askFirst)
      .then(streamStops)
      .then(askSecond)
      .expect(first.answer.streams == 2 and first.answer.stopped == 1 and second.answer.streams == 1 and second.answer.stopped == 0)

  run stopOfSilentChildAnswersTest =
    init
      .then(streamStarts)
      .then(silentStarts)
      .then(askFirst)
      .then(silentStops)
      .expect(first.phase == "Answered" and first.answer.streams == 1)

  run collectorIsNotAskedTest =
    init
      .then(streamStarts)
      .then(silentStarts)
      .then(askFirst)
      .then(askSecond)
      .then(silentStops)
      .expect(first.phase == "Answered" and second.phase == "Answered" and second.answer.streams == 1)

  run timeoutFailsTheQuestionTest =
    init
      .then(streamStarts)
      .then(silentStarts)
      .then(askFirst)
      .then(timeoutEnds)
      .then(silentStops)
      .expect(first.phase == "Failed")
}
