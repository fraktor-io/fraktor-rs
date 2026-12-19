// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of the byte framing stages: delimiter framing,
// length-field framing, the JSON object scanner and the ByteStringParser loop
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Written from the Pekko main code and tests only:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Framing.scala:209-468
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/JsonFraming.scala:68-108
//   - stream/src/main/scala/org/apache/pekko/stream/impl/JsonObjectParser.scala:60-182
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:37-153
//
// Rust-specific abnormal transitions (owner 2026-12-10):
//   (1) frames popped for emitMultiple whose completion callback has not run yet (inFlight),
//   (2) frames still queued when the downstream cancels are dropped and never emitted,
//   (3) a pull delivered while the parse loop runs must not start a nested parse.
module io_framing {
  pure val MAX_FRAME = 2
  pure val MAX_READY = 2
  pure val MAX_DEPTH = 2
  pure val RECURSION_LIMIT = 2

  // Framing.scala:430-441 — length-field header decision:
  // 0 = accept, 1 = larger than maximum, 2 = negative length, 3 = below the minimum chunk size
  pure def lengthFieldDecision(parsedLength: int, frameSize: int, minimumChunk: int, maximum: int, custom: bool): int =
    if (frameSize > maximum) 1
    else if (not(custom) and parsedLength < 0) 2
    else if (frameSize < minimumChunk) 3
    else 0

  // Framing.scala:271-281 — delimiter search fails once the unterminated run exceeds the maximum
  pure def delimiterOverflow(unterminatedBytes: int, maximum: int): bool = unterminatedBytes > maximum

  // JsonObjectParser.scala:171-181 — outer byte class: 2 = object start, 1 = skipped, 0 = invalid
  pure def outerByteClass(isCurlyStart: bool, isSkippable: bool): int =
    if (isCurlyStart) 2 else if (isSkippable) 1 else 0

  type FramingState = {
    tail: int,
    ready: int,
    inFlight: int,
    emitted: int,
    depth: int,
    allowTruncation: bool,
    upstreamClosed: bool,
    completed: bool,
    failed: bool,
    cancelled: bool,
    parsing: bool,
    parseDepth: int,
    pendingPull: bool,
    steps: int,
  }

  var st: FramingState

  val terminal: bool = st.completed or st.failed or st.cancelled
  val drained: bool = st.tail == 0 and st.ready == 0 and st.inFlight == 0 and st.depth == 0

  action init: bool = st' = {
    tail: 0, ready: 0, inFlight: 0, emitted: 0, depth: 0,
    allowTruncation: false, upstreamClosed: false, completed: false, failed: false, cancelled: false,
    parsing: false, parseDepth: 0, pendingPull: false, steps: 0,
  }

  // Framing.scala:46-52 — allowTruncation is fixed when the stage is created
  action selectAllowTruncation: bool = all {
    st.emitted == 0, st.tail == 0, st.ready == 0, st.inFlight == 0, st.depth == 0, not(st.upstreamClosed),
    not(st.parsing), not(st.pendingPull), not(terminal), not(st.allowTruncation),
    st' = { ...st, allowTruncation: true },
  }

  // Framing.scala:235-238, 271-286 — an unterminated byte accumulates or fails past the maximum
  action pushByte: bool = all {
    not(terminal), not(st.upstreamClosed), not(st.parsing),
    if (delimiterOverflow(st.tail + 1, MAX_FRAME))
      st' = { ...st, failed: true }
    else
      st' = { ...st, tail: st.tail + 1 },
  }

  // Framing.scala:293-301 — a delimiter turns the buffered run into a ready frame
  action pushDelimiter: bool = all {
    not(terminal), not(st.upstreamClosed), not(st.parsing), st.depth == 0, st.ready < MAX_READY,
    st' = { ...st, tail: 0, ready: st.ready + 1 },
  }

  // JsonObjectParser.scala:159-166 — a curly brace outside a string opens or closes an object
  action jsonOpen: bool = all {
    not(terminal), not(st.upstreamClosed), not(st.parsing), st.depth < MAX_DEPTH,
    st' = { ...st, depth: st.depth + 1 },
  }

  action jsonClose: bool = all {
    not(terminal), not(st.upstreamClosed), not(st.parsing), st.depth > 0, st.ready < MAX_READY,
    st' = { ...st, depth: st.depth - 1, ready: if (st.depth == 1) st.ready + 1 else st.ready },
  }

  // Framing.scala:309-324 — doParse pops the ready frames into emitMultiple; reset runs later
  action beginEmit: bool = all {
    not(terminal), st.ready > 0, st.inFlight == 0,
    st' = { ...st, inFlight: st.ready, ready: 0 },
  }

  // Framing.scala:320-323 — the emitMultiple completion callback resets and may complete
  action finishEmit: bool = all {
    not(terminal), st.inFlight > 0,
    st' = { ...st, inFlight: 0, emitted: st.emitted + st.inFlight,
            completed: st.upstreamClosed and st.tail == 0 and st.ready == 0 and st.depth == 0 },
  }

  // Framing.scala:242-248, JsonFraming.scala:87-92 — finish completes only an empty buffer
  action onUpstreamFinish: bool = all {
    not(terminal), not(st.upstreamClosed),
    st' = { ...st, upstreamClosed: true, completed: drained },
  }

  // Framing.scala:250-257, JsonFraming.scala:104-106, ByteStringParser.scala:97-103 —
  // the pull after finish emits a truncated frame only when allowed, otherwise fails
  action onPullAfterFinish: bool = all {
    not(terminal), st.upstreamClosed, st.inFlight == 0, st.ready == 0, (st.tail > 0 or st.depth > 0),
    if (st.allowTruncation and st.depth == 0)
      st' = { ...st, tail: 0, emitted: st.emitted + 1, completed: true }
    else
      st' = { ...st, failed: true },
  }

  // Rust (2): cancel drops the queued and in-flight frames without emitting them
  action downstreamCancel: bool = all {
    not(terminal),
    st' = { ...st, cancelled: true, ready: 0, inFlight: 0, tail: 0, parsing: false, parseDepth: 0, pendingPull: false },
  }

  // ByteStringParser.scala:108-118 — the parse loop starts once per handler call
  action beginParse: bool = all {
    not(terminal), not(st.parsing),
    st' = { ...st, parsing: true, parseDepth: 1, steps: 0 },
  }

  // ByteStringParser.scala:77-78, 108-114 — a step without output recurses until the limit fails
  action parseNoProgress: bool = all {
    not(terminal), st.parsing,
    if (st.steps + 1 >= RECURSION_LIMIT)
      st' = { ...st, failed: true, parsing: false, parseDepth: 0 }
    else
      st' = { ...st, steps: st.steps + 1 },
  }

  // Rust (3): a pull delivered while the loop runs is remembered, not run as a nested parse
  action reentrantPull: bool = all {
    not(terminal), st.parsing, not(st.pendingPull),
    st' = { ...st, pendingPull: true },
  }

  action endParse: bool = all {
    not(terminal), st.parsing,
    st' = { ...st, parsing: false, parseDepth: 0, steps: 0 },
  }

  // ByteStringParser.scala:122 — the remembered pull runs as the next, separate parse loop
  action resumeDeferredPull: bool = all {
    not(terminal), not(st.parsing), st.pendingPull,
    st' = { ...st, parsing: true, parseDepth: 1, steps: 0, pendingPull: false },
  }

  action idle: bool = st' = st

  action step: bool = any {
    selectAllowTruncation,
    pushByte,
    pushDelimiter,
    jsonOpen,
    jsonClose,
    beginEmit,
    finishEmit,
    onUpstreamFinish,
    onPullAfterFinish,
    downstreamCancel,
    beginParse,
    parseNoProgress,
    reentrantPull,
    endParse,
    resumeDeferredPull,
    idle,
  }

  // --- Invariants ---
  val frameWithinMaximum = st.failed or (st.tail <= MAX_FRAME)
  val completionLeavesNoTruncatedFrame = st.completed implies drained
  val noCompletionWhileEmitting = st.completed implies st.inFlight == 0
  val cancelDropsQueuedFrames = st.cancelled implies (st.ready == 0 and st.inFlight == 0)
  val parseLoopBounded = st.steps < RECURSION_LIMIT
  val noNestedParse = st.parseDepth <= 1 and (st.parsing implies st.parseDepth == 1)
  val jsonDepthNonNegative = st.depth >= 0

  val invariant = and {
    frameWithinMaximum,
    completionLeavesNoTruncatedFrame,
    noCompletionWhileEmitting,
    cancelDropsQueuedFrames,
    parseLoopBounded,
    noNestedParse,
    jsonDepthNonNegative,
  }

  // --- Negative-control bug actions ---
  action bugAcceptOversizedFrame: bool = all {
    not(terminal), st.tail == MAX_FRAME,
    st' = { ...st, tail: st.tail + 1 },
  }

  action bugCompleteWithTruncatedFrame: bool = all {
    not(terminal), st.upstreamClosed, st.tail > 0, not(st.allowTruncation),
    st' = { ...st, completed: true },
  }

  action bugCompleteBeforeEmitCallback: bool = all {
    not(terminal), st.inFlight > 0, st.upstreamClosed,
    st' = { ...st, completed: true },
  }

  action bugEmitQueuedAfterCancel: bool = all {
    not(terminal), st.ready > 0,
    st' = { ...st, cancelled: true },
  }

  action bugUnboundedParseLoop: bool = all {
    not(terminal), st.parsing, st.steps + 1 >= RECURSION_LIMIT,
    st' = { ...st, steps: st.steps + 1 },
  }

  action bugNestedParseOnPull: bool = all {
    not(terminal), st.parsing,
    st' = { ...st, parseDepth: st.parseDepth + 1 },
  }

  action bugCompleteInsideJsonObject: bool = all {
    not(terminal), st.upstreamClosed, st.depth > 0,
    st' = { ...st, completed: true },
  }

  action bugCloseWithoutOpen: bool = all {
    not(terminal), st.depth == 0,
    st' = { ...st, depth: st.depth - 1 },
  }

  action mutantStep: bool = any { step, bugCompleteWithTruncatedFrame }

  // --- Positive witness runs ---
  run delimiterTruncationTest =
    init
      .then(pushByte)
      .then(pushDelimiter)
      .then(beginEmit)
      .then(finishEmit)
      .then(pushByte)
      .then(onUpstreamFinish)
      .then(onPullAfterFinish)
      .expect(and {
        invariant,
        st.failed,
        not(st.completed),
        delimiterOverflow(3, MAX_FRAME),
        not(delimiterOverflow(2, MAX_FRAME)),
      })

  run allowTruncationEmitsFinalFrameTest =
    init
      .then(selectAllowTruncation)
      .then(pushByte)
      .then(pushDelimiter)
      .then(pushByte)
      .then(beginEmit)
      .then(onUpstreamFinish)
      .then(finishEmit)
      .then(onPullAfterFinish)
      .expect(and {
        invariant,
        st.completed,
        st.emitted == 2,
        drained,
      })

  run lengthFieldDecisionTest =
    init
      .then(pushByte)
      .then(pushByte)
      .then(pushByte)
      .expect(and {
        invariant,
        st.failed,
        lengthFieldDecision(4, 8, 4, 8, false) == 0,
        lengthFieldDecision(5, 9, 4, 8, false) == 1,
        lengthFieldDecision(-1, 3, 4, 8, false) == 2,
        lengthFieldDecision(0, 3, 4, 8, true) == 3,
        lengthFieldDecision(0, 4, 4, 8, false) == 0,
      })

  run jsonPartialObjectFailsTest =
    init
      .then(jsonOpen)
      .then(jsonOpen)
      .then(jsonClose)
      .then(onUpstreamFinish)
      .then(onPullAfterFinish)
      .expect(and {
        invariant,
        st.failed,
        outerByteClass(true, false) == 2,
        outerByteClass(false, true) == 1,
        outerByteClass(false, false) == 0,
      })

  run jsonObjectEmittedTest =
    init
      .then(jsonOpen)
      .then(jsonClose)
      .then(beginEmit)
      .then(onUpstreamFinish)
      .then(finishEmit)
      .expect(and { invariant, st.completed, st.emitted == 1 })

  run parserRecursionLimitTest =
    init
      .then(beginParse)
      .then(reentrantPull)
      .then(parseNoProgress)
      .then(parseNoProgress)
      .expect(and { invariant, st.failed, not(st.parsing) })

  run parserReentrantPullDeferredTest =
    init
      .then(beginParse)
      .then(reentrantPull)
      .then(endParse)
      .then(resumeDeferredPull)
      .then(endParse)
      .then(pushDelimiter)
      .then(beginEmit)
      .then(finishEmit)
      .expect(and { invariant, st.emitted == 1, not(st.pendingPull), not(st.parsing), st.parseDepth == 0 })

  run cancelDropsQueuedFramesTest =
    init
      .then(pushDelimiter)
      .then(pushDelimiter)
      .then(beginEmit)
      .then(downstreamCancel)
      .expect(and { invariant, st.cancelled, st.emitted == 0, not(st.completed) })

  // --- Negative-control runs ---
  run bugAcceptOversizedFrameTest =
    init
      .then(pushByte)
      .then(pushByte)
      .then(bugAcceptOversizedFrame)
      .expect(not(frameWithinMaximum) and not(invariant))

  run bugCompleteWithTruncatedFrameTest =
    init
      .then(pushByte)
      .then(onUpstreamFinish)
      .then(bugCompleteWithTruncatedFrame)
      .expect(not(completionLeavesNoTruncatedFrame) and not(invariant))

  run bugCompleteBeforeEmitCallbackTest =
    init
      .then(pushDelimiter)
      .then(beginEmit)
      .then(onUpstreamFinish)
      .then(bugCompleteBeforeEmitCallback)
      .expect(not(noCompletionWhileEmitting) and not(invariant))

  run bugEmitQueuedAfterCancelTest =
    init
      .then(pushDelimiter)
      .then(bugEmitQueuedAfterCancel)
      .expect(not(cancelDropsQueuedFrames) and not(invariant))

  run bugUnboundedParseLoopTest =
    init
      .then(beginParse)
      .then(parseNoProgress)
      .then(bugUnboundedParseLoop)
      .expect(not(parseLoopBounded) and not(invariant))

  run bugNestedParseOnPullTest =
    init
      .then(beginParse)
      .then(bugNestedParseOnPull)
      .expect(not(noNestedParse) and not(invariant))

  run bugCompleteInsideJsonObjectTest =
    init
      .then(jsonOpen)
      .then(onUpstreamFinish)
      .then(bugCompleteInsideJsonObject)
      .expect(not(completionLeavesNoTruncatedFrame) and not(invariant))

  run bugCloseWithoutOpenTest =
    init
      .then(bugCloseWithoutOpen)
      .expect(not(jsonDepthNonNegative) and not(invariant))
}
