// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// How a typed TestProbe nests `within` blocks and fishes for messages
// (#2297). Written from the Pekko v2.0.0 sources alone:
//
// - `TestProbeImpl.scala:89` keeps one `end`, `Undefined` outside of any
//   block.
// - `TestProbeImpl.scala:135-158` (`within_internal`): `rem` is what is left
//   of the enclosing block (infinite outside of one), `min > rem` fails
//   before the body runs, the new end is `start + (max min rem)`, the body
//   runs in `try f finally end = prevEnd`, and a block shorter than `min`
//   fails after the end is restored.
// - `TestProbeImpl.scala:106-118` (`remaining`, `remainingOr`): the time
//   left to `end`; `remaining` fails outside of a block.
// - `TestProbeImpl.scala:200-208` (`receiveOne_internal`): takes the head
//   of the queue.
// - `TestProbeImpl.scala:300-333` (`fishForMessage_internal`): takes one
//   message at a time and hands it to the fisher. `Complete` returns the
//   collected messages with this one, `Continue` collects it,
//   `ContinueAndIgnore` drops it, `Fail(error)` fails with
//   `"$error, hint: $hint"`, and an empty queue at the timeout fails with
//   `"timeout ($max) during fishForMessage, seen messages $seen"`. Taken
//   messages never go back to the queue, and fishing never reads `end`.
//
// Time does not pass in the model: every block runs in no time, so a
// block's end is the smaller of its `max` and the end of the block around
// it, in seconds from now. A fish ends by timeout only when the queue runs
// dry.
//
// A message carries its kind and a sequence number; its kind is the outcome
// the fisher gives
// it: 1 Continue, 2 ContinueAndIgnore, 3 Complete, 4 Fail, and 5 Echo, a
// fisher that sends the probe a Complete message from inside its callback
// (re-entry) and ignores the echo itself.
//
// The three Rust hazards each have an action: `fishEcho` is the callback
// re-entering the probe, `failInside` is a block unwound by a panic whose
// end must still be restored (the work of `finally` that a dropped guard
// does in Rust), and `fish` leaving messages queued after `Fail` is the
// in-flight state the next fish must still see.
module typed_test_probe_fishing {
  pure val Continue = 1
  pure val Ignore = 2
  pure val Complete = 3
  pure val Fail = 4
  pure val Echo = 5
  pure val MaxSends = 4
  pure val MaxDepth = 3

  type Block = { end: int, min: int }

  type Msg = { kind: int, seq: int }

  type Fished = { done: bool, verdict: str, taken: List[Msg], collected: List[Msg], echoes: int }

  // The messages in the probe's queue, oldest first.
  var queue: List[Msg]
  var nextSeq: int
  // Every message ever sent to the probe, and every message a fish took.
  var sentTotal: int
  var takenTotal: int
  // The messages the last fish took, in order.
  var lastTaken: List[Msg]
  // What the last fish returned, or, after a timeout, the seen messages of
  // its failure; empty after `Fail`, whose failure carries none.
  var lastResult: List[Msg]
  // "none", "complete", "fail" or "timeout".
  var lastVerdict: str
  // The open `within` blocks, innermost last.
  var blocks: List[Block]
  // Blocks entered and not yet left.
  var opened: int
  // How the last `within` ended or failed to start: "none", "ok",
  // "minImpossible", "tooShort" or "panicked".
  var lastWithin: str

  pure def kind(message: Msg): int = message.kind

  // The time left in the innermost block, or none outside of one.
  pure def rem(open: List[Block]): int =
    if (open.length() == 0) -1 else open[open.length() - 1].end

  // Hands the queued messages to the fisher, oldest first, until one
  // completes or fails.
  pure def fishQueue(messages: List[Msg]): Fished =
    messages.foldl(
      { done: false, verdict: "timeout", taken: List(), collected: List(), echoes: 0 },
      (acc, message) =>
        if (acc.done) acc
        else {
          val taken = acc.taken.append(message)
          if (kind(message) == Complete)
            { ...acc, done: true, verdict: "complete", taken: taken, collected: acc.collected.append(message) }
          else if (kind(message) == Fail)
            { ...acc, done: true, verdict: "fail", taken: taken }
          else if (kind(message) == Continue)
            { ...acc, taken: taken, collected: acc.collected.append(message) }
          else if (kind(message) == Echo)
            { ...acc, taken: taken, echoes: acc.echoes + 1 }
          else
            { ...acc, taken: taken }
        }
    )

  action init = all {
    queue' = List(),
    nextSeq' = 0,
    sentTotal' = 0,
    takenTotal' = 0,
    lastTaken' = List(),
    lastResult' = List(),
    lastVerdict' = "none",
    blocks' = List(),
    opened' = 0,
    lastWithin' = "none",
  }

  action keepFishing = all {
    queue' = queue,
    nextSeq' = nextSeq,
    sentTotal' = sentTotal,
    takenTotal' = takenTotal,
    lastTaken' = lastTaken,
    lastResult' = lastResult,
    lastVerdict' = lastVerdict,
  }

  action keepBlocks = all {
    blocks' = blocks,
    opened' = opened,
    lastWithin' = lastWithin,
  }

  action send(messageKind: int): bool = all {
    nextSeq < MaxSends,
    // At most one echo waits in the queue, so a fish sends at most one.
    messageKind != Echo or queue.select(message => kind(message) == Echo) == List(),
    queue' = queue.append({ kind: messageKind, seq: nextSeq }),
    nextSeq' = nextSeq + 1,
    sentTotal' = sentTotal + 1,
    takenTotal' = takenTotal,
    lastTaken' = lastTaken,
    lastResult' = lastResult,
    lastVerdict' = lastVerdict,
    keepBlocks,
  }

  // One fish over what is queued. The echo's Complete reaches the queue
  // behind the messages already there, so it is taken only when nothing
  // before it ended the fish.
  action fishWith(fished: Fished): bool = {
    val echoMessages = if (fished.echoes > 0) List({ kind: Complete, seq: nextSeq }) else List()
    val rest = queue.slice(fished.taken.length(), queue.length())
    val takesEcho = not(fished.done) and fished.echoes > 0
    val taken = if (takesEcho) fished.taken.append(echoMessages[0]) else fished.taken
    val verdict = if (takesEcho) "complete" else fished.verdict
    val collected = if (takesEcho) fished.collected.append(echoMessages[0]) else fished.collected
    all {
      queue' = if (takesEcho) List() else rest.concat(echoMessages),
      nextSeq' = nextSeq + fished.echoes,
      sentTotal' = sentTotal + fished.echoes,
      takenTotal' = takenTotal + taken.length(),
      lastTaken' = taken,
      lastResult' = if (verdict == "fail") List() else collected,
      lastVerdict' = verdict,
      keepBlocks,
    }
  }

  action fish = fishWith(fishQueue(queue))

  // A fish whose queue holds an echo: the fisher re-enters the probe.
  action fishEcho = all {
    queue.select(message => kind(message) == Echo) != List(),
    fish,
  }

  action enter(min: int, max: int): bool = all {
    blocks.length() < MaxDepth,
    val left = rem(blocks)
    if (left >= 0 and left < min) all {
      blocks' = blocks,
      opened' = opened,
      lastWithin' = "minImpossible",
    } else all {
      blocks' = blocks.append({ end: if (left >= 0 and left < max) left else max, min: min }),
      opened' = opened + 1,
      lastWithin' = "none",
    },
    keepFishing,
  }

  // The block's body returns; it took no time, so a positive `min` fails it.
  action leave = all {
    blocks.length() > 0,
    blocks' = blocks.slice(0, blocks.length() - 1),
    opened' = opened - 1,
    lastWithin' = if (blocks[blocks.length() - 1].min > 0) "tooShort" else "ok",
    keepFishing,
  }

  // The block's body panics; `finally` restores the enclosing end.
  action failInside = all {
    blocks.length() > 0,
    blocks' = blocks.slice(0, blocks.length() - 1),
    opened' = opened - 1,
    lastWithin' = "panicked",
    keepFishing,
  }

  action step = any {
    nondet messageKind = Set(Continue, Ignore, Complete, Fail, Echo).oneOf()
    send(messageKind),
    fish,
    fishEcho,
    nondet min = Set(0, 30).oneOf()
    nondet max = Set(10, 20, 40).oneOf()
    enter(min, max),
    leave,
    failInside,
  }

  // --- Invariants ---

  // Every message sent is either still queued or was taken by a fish.
  val conservation: bool = sentTotal == queue.length() + takenTotal

  // A fish returns, or reports as seen, the messages it took that the
  // fisher did not ignore, in order; a Fail reports none.
  val resultIsCollected: bool =
    if (lastVerdict == "fail") lastResult == List()
    else lastResult == lastTaken.select(message => kind(message) == Continue or kind(message) == Complete)

  // A completed fish ends with the message that completed it.
  val completeEndsWithComplete: bool =
    lastVerdict != "complete" or
    (lastResult.length() > 0 and kind(lastResult[lastResult.length() - 1]) == Complete)

  // Every block that was entered and has not ended is open.
  val openBlocksMatch: bool = blocks.length() == opened

  // An inner block never ends after the block around it.
  val innerEndsFirst: bool =
    blocks.indices().forall(i => i == 0 or blocks[i].end <= blocks[i - 1].end)

  val invariant: bool =
    conservation and
    resultIsCollected and
    completeEndsWithComplete and
    openBlocksMatch and
    innerEndsFirst

  // --- Positive runs (replayed 1:1 in Rust MBT) ---

  run fishCompleteKeepsRestTest =
    init
      .then(send(Continue))
      .then(send(Complete))
      .then(send(Continue))
      .then(fish)
      .then(send(Complete))
      .then(fish)

  run fishFailKeepsRestTest =
    init
      .then(send(Continue))
      .then(send(Fail))
      .then(send(Complete))
      .then(fish)
      .then(fish)

  run fishTimeoutReportsSeenTest =
    init
      .then(send(Continue))
      .then(send(Ignore))
      .then(send(Continue))
      .then(fish)

  run fishEchoReentersTest =
    init
      .then(send(Continue))
      .then(send(Echo))
      .then(fishEcho)

  run nestedWithinClampsTest =
    init
      .then(enter(0, 20))
      .then(enter(0, 40))
      .then(enter(0, 10))
      .then(leave)
      .then(leave)
      .then(leave)

  run withinRestoresOnPanicTest =
    init
      .then(enter(0, 40))
      .then(enter(0, 10))
      .then(failInside)
      .then(enter(0, 20))
      .then(leave)
      .then(leave)

  run withinMinChecksTest =
    init
      .then(enter(0, 20))
      .then(enter(30, 40))
      .then(leave)
      .then(enter(30, 40))
      .then(leave)

  run fishInsideWithinTest =
    init
      .then(enter(0, 10))
      .then(send(Continue))
      .then(send(Complete))
      .then(fish)
      .then(leave)

  // --- Negative-control mutants ---

  // ContinueAndIgnore collects the message as Continue does.
  action bugIgnoreCollects = {
    val fished = fishQueue(queue)
    fishWith({ ...fished, collected: fished.taken.select(message => kind(message) != Fail) })
  }

  action bugIgnoreCollectsStep = any { step, bugIgnoreCollects }

  run bugIgnoreCollectsTest =
    init
      .then(send(Continue))
      .then(send(Ignore))
      .then(send(Complete))
      .then(bugIgnoreCollects)

  // A timeout reports no seen messages.
  action bugTimeoutForgetsSeen = {
    val fished = fishQueue(queue)
    fishWith({ ...fished, collected: if (fished.done) fished.collected else List() })
  }

  action bugTimeoutForgetsSeenStep = any { step, bugTimeoutForgetsSeen }

  run bugTimeoutForgetsSeenTest =
    init
      .then(send(Continue))
      .then(bugTimeoutForgetsSeen)

  // A panic in the body leaves the inner end in place.
  action bugPanicKeepsEnd = all {
    blocks.length() > 0,
    blocks' = blocks,
    opened' = opened - 1,
    lastWithin' = "panicked",
    keepFishing,
  }

  action bugPanicKeepsEndStep = any { step, bugPanicKeepsEnd }

  run bugPanicKeepsEndTest =
    init
      .then(enter(0, 40))
      .then(enter(0, 10))
      .then(bugPanicKeepsEnd)

  // An inner block keeps its own max past the end of the block around it.
  action bugNoClamp(max: int): bool = all {
    blocks.length() > 0,
    blocks.length() < MaxDepth,
    blocks' = blocks.append({ end: max, min: 0 }),
    opened' = opened + 1,
    lastWithin' = "none",
    keepFishing,
  }

  action bugNoClampStep = any { step, bugNoClamp(40) }

  run bugNoClampTest =
    init
      .then(enter(0, 20))
      .then(bugNoClamp(40))
}
