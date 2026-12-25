// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of TestSink.Probe assertion and timeout outcomes
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/StreamTestKitSpec.scala:36-65,77-107,124-150,168-193,203-208
//
// The probe holds the signals upstream has delivered so far. Each expectation consumes signals
// from the head and either passes or fails the test. A failed assertion aborts the test, so
// nothing happens after it. The expectation deadline is logical: a timed expectation that finds
// no signal fails with a timeout, and an element delivered later is a delayed element.
// Expectations with the default deadline are only taken when the signals they read are present.
module test_sink_probe {
  type Signal = { kind: str, value: int }

  pure val VALUES: Set[int] = Set(1, 2)
  pure val MAX_QUEUE: int = 3
  pure val ERROR: Signal = { kind: "error", value: 0 }
  pure val COMPLETE: Signal = { kind: "complete", value: 0 }
  pure val NO_SIGNAL: Signal = { kind: "none", value: 0 }
  pure val TIMED: Set[str] = Set("expectNextWithTimeoutPF", "expectNextChainingPFWithin")

  pure def nextOf(v: int): Signal = { kind: "next", value: v }

  pure def nextValues(signals: List[Signal]): List[int] =
    signals.foldl([], (acc, s) => if (s.kind == "next") acc.append(s.value) else acc)

  // What each expectation accepts. A partial function is defined only at its expected value.
  pure def acceptsOne(expectation: str, want: int, got: Signal): bool =
    if (expectation == "expectNextOrError") got == nextOf(want) or got.kind == "error"
    else if (expectation == "expectError") got.kind == "error"
    else if (expectation == "expectComplete") got.kind == "complete"
    else got == nextOf(want)

  pure def accepts(expectation: str, want: List[int], got: List[Signal]): bool =
    if (expectation == "toStrict") got.length() > 0 and got[got.length() - 1] == COMPLETE
    else if (expectation == "expectNextElements") got == want.foldl([], (acc, v) => acc.append(nextOf(v)))
    else got.length() == 1 and acceptsOne(expectation, want[0], got[0])

  var queue: List[Signal]
  var terminated: bool
  var expectation: str
  var expected: List[int]
  var consumed: List[Signal]
  var verdict: str
  var failure: str
  var collected: List[int]

  val nextSignal: Signal = if (queue.length() > 0) queue[0] else NO_SIGNAL

  action init: bool = all {
    queue' = [],
    terminated' = false,
    expectation' = "",
    expected' = [],
    consumed' = [],
    verdict' = "none",
    failure' = "",
    collected' = [],
  }

  action deliver(signal: Signal): bool = all {
    verdict != "fail",
    not(terminated),
    queue.length() < MAX_QUEUE,
    queue' = queue.append(signal),
    terminated' = signal.kind != "next",
    expectation' = expectation,
    expected' = expected,
    consumed' = consumed,
    verdict' = verdict,
    failure' = failure,
    collected' = collected,
  }

  action emitNext(v: int): bool = deliver(nextOf(v))

  action emitError: bool = deliver(ERROR)

  action emitComplete: bool = deliver(COMPLETE)

  // Consumes the head signal; `ok` is whether the expectation accepted it.
  action consumeHead(name: str, want: int, ok: bool, failureKind: str): bool = all {
    verdict != "fail",
    queue.length() > 0,
    queue' = queue.slice(1, queue.length()),
    terminated' = terminated,
    expectation' = name,
    expected' = [want],
    consumed' = [nextSignal],
    verdict' = if (ok) "pass" else "fail",
    failure' = if (ok) "" else failureKind,
    collected' = collected,
  }

  // A timed expectation whose window closes before any signal arrives.
  action timeOut(name: str, want: int): bool = all {
    verdict != "fail",
    queue.length() == 0,
    queue' = queue,
    terminated' = terminated,
    expectation' = name,
    expected' = [want],
    consumed' = [],
    verdict' = "fail",
    failure' = "timeout",
    collected' = collected,
  }

  // StreamTestKitSpec.scala:73-85
  action expectNextOrError(v: int): bool =
    consumeHead("expectNextOrError", v, nextSignal == nextOf(v) or nextSignal.kind == "error", "mismatch")

  // StreamTestKitSpec.scala:87-95
  action expectError: bool = consumeHead("expectError", 0, nextSignal.kind == "error", "mismatch")

  // StreamTestKitSpec.scala:97-107
  action expectComplete: bool = consumeHead("expectComplete", 0, nextSignal.kind == "complete", "mismatch")

  pure def pfFailure(got: Signal): str = if (got.kind == "next") "no-match" else "mismatch"

  // StreamTestKitSpec.scala:117-130
  action expectNextPF(v: int): bool = consumeHead("expectNextPF", v, nextSignal == nextOf(v), pfFailure(nextSignal))

  // StreamTestKitSpec.scala:152-174
  action expectNextChainingPF(v: int): bool =
    consumeHead("expectNextChainingPF", v, nextSignal == nextOf(v), pfFailure(nextSignal))

  // StreamTestKitSpec.scala:132-150
  action expectNextWithTimeoutPF(v: int): bool =
    if (queue.length() == 0) timeOut("expectNextWithTimeoutPF", v)
    else consumeHead("expectNextWithTimeoutPF", v, nextSignal == nextOf(v), pfFailure(nextSignal))

  // StreamTestKitSpec.scala:176-193
  action expectNextChainingPFWithin(v: int): bool =
    if (queue.length() == 0) timeOut("expectNextChainingPFWithin", v)
    else consumeHead("expectNextChainingPFWithin", v, nextSignal == nextOf(v), pfFailure(nextSignal))

  // StreamTestKitSpec.scala:199-208: reads the elements in order and stops at the first mismatch.
  action expectNextElements(xs: List[int]): bool = {
    val leading = xs.indices().filter(i => xs.indices().forall(j => j <= i implies queue[j] == nextOf(xs[j]))).size()
    val taken = if (leading == xs.length()) leading else leading + 1
    all {
      verdict != "fail",
      xs.length() > 0,
      queue.length() >= xs.length(),
      queue' = queue.slice(taken, queue.length()),
      terminated' = terminated,
      expectation' = "expectNextElements",
      expected' = xs,
      consumed' = queue.slice(0, taken),
      verdict' = if (leading == xs.length()) "pass" else "fail",
      failure' = if (leading == xs.length()) "" else "mismatch",
      collected' = collected,
    }
  }

  // StreamTestKitSpec.scala:32-65: collects elements until the terminal signal.
  action toStrict: bool = all {
    verdict != "fail",
    queue.length() > 0,
    queue[queue.length() - 1].kind != "next",
    queue' = [],
    terminated' = terminated,
    expectation' = "toStrict",
    expected' = [],
    consumed' = queue,
    verdict' = if (queue[queue.length() - 1] == COMPLETE) "pass" else "fail",
    failure' = if (queue[queue.length() - 1] == COMPLETE) "" else "on-error",
    collected' = queue.slice(0, queue.length() - 1).foldl([], (acc, s) => acc.append(s.value)),
  }

  action idle: bool = all {
    verdict == "fail",
    queue' = queue,
    terminated' = terminated,
    expectation' = expectation,
    expected' = expected,
    consumed' = consumed,
    verdict' = verdict,
    failure' = failure,
    collected' = collected,
  }

  action step = {
    nondet v = VALUES.oneOf()
    any {
      emitNext(v),
      emitError,
      emitComplete,
      expectNextOrError(v),
      expectError,
      expectComplete,
      expectNextPF(v),
      expectNextChainingPF(v),
      expectNextWithTimeoutPF(v),
      expectNextChainingPFWithin(v),
      expectNextElements([1, 2]),
      toStrict,
      idle,
    }
  }

  // --- Leaf invariants ---

  val probeVerdictFollowsSignal: bool = and {
    (verdict == "fail") == (failure != ""),
    (expectation != "" and consumed.length() > 0) implies ((verdict == "pass") == accepts(expectation, expected, consumed)),
  }

  val probeTimesOutOnEmptyWindow: bool = and {
    (expectation != "" and consumed.length() == 0) implies (verdict == "fail" and failure == "timeout"),
    failure == "timeout" implies (TIMED.contains(expectation) and consumed.length() == 0),
  }

  val toStrictReportsCollectedPrefix: bool =
    expectation == "toStrict" implies and {
      collected == nextValues(consumed),
      (verdict == "fail") == (failure == "on-error"),
    }

  val invariant = and {
    probeVerdictFollowsSignal,
    probeTimesOutOnEmptyWindow,
    toStrictReportsCollectedPrefix,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugExpectCompleteAcceptsError: bool = consumeHead("expectComplete", 0, nextSignal.kind != "next", "mismatch")

  action bugExpectErrorRejectsError: bool = consumeHead("expectError", 0, false, "mismatch")

  action bugTimedPFPassesOnEmptyWindow: bool = all {
    queue.length() == 0,
    queue' = queue,
    terminated' = terminated,
    expectation' = "expectNextWithTimeoutPF",
    expected' = [1],
    consumed' = [],
    verdict' = "pass",
    failure' = "",
    collected' = collected,
  }

  action bugToStrictDropsPrefix: bool = all {
    queue.length() > 0,
    queue[queue.length() - 1] == ERROR,
    queue' = [],
    terminated' = terminated,
    expectation' = "toStrict",
    expected' = [],
    consumed' = queue,
    verdict' = "fail",
    failure' = "on-error",
    collected' = [],
  }

  // Mutant step for Apalache negative-control verification
  action mutantStep: bool = any { step, bugExpectCompleteAcceptsError }

  // --- Positive witness runs ---

  run expectNextElementsThenCompleteTest =
    init
      .then(emitNext(1))
      .then(emitNext(2))
      .then(expectNextElements([1, 2]))
      .then(emitComplete)
      .then(expectComplete)
      .expect(invariant and verdict == "pass" and queue == [])

  run expectNextOrErrorAcceptsErrorTest =
    init
      .then(emitError)
      .then(expectNextOrError(1))
      .expect(invariant and verdict == "pass")

  run expectErrorAcceptsErrorTest =
    init
      .then(emitError)
      .then(expectError)
      .expect(invariant and verdict == "pass")

  run expectNextOrErrorRejectsWrongElementTest =
    init
      .then(emitNext(1))
      .then(expectNextOrError(2))
      .expect(invariant and verdict == "fail" and failure == "mismatch")

  run expectErrorRejectsNextTest =
    init
      .then(emitNext(1))
      .then(expectError)
      .expect(invariant and verdict == "fail" and failure == "mismatch")

  run expectCompleteRejectsErrorTest =
    init
      .then(emitError)
      .then(expectComplete)
      .expect(invariant and verdict == "fail" and failure == "mismatch")

  run expectCompleteRejectsNextTest =
    init
      .then(emitNext(1))
      .then(expectComplete)
      .expect(invariant and verdict == "fail" and failure == "mismatch")

  run expectNextPFRejectsUnmatchedTest =
    init
      .then(emitNext(1))
      .then(expectNextPF(2))
      .expect(invariant and verdict == "fail" and failure == "no-match")

  run expectNextChainingPFRejectsUnmatchedTest =
    init
      .then(emitNext(1))
      .then(expectNextChainingPF(2))
      .expect(invariant and verdict == "fail" and failure == "no-match")

  run expectNextWithTimeoutPFTimesOutTest =
    init
      .then(expectNextWithTimeoutPF(1))
      .expect(invariant and verdict == "fail" and failure == "timeout")

  run expectNextChainingPFWithinTimesOutTest =
    init
      .then(expectNextChainingPFWithin(1))
      .expect(invariant and verdict == "fail" and failure == "timeout")

  run toStrictFailsOnErrorWithPrefixTest =
    init
      .then(emitNext(1))
      .then(emitNext(2))
      .then(emitError)
      .then(toStrict)
      .expect(invariant and verdict == "fail" and failure == "on-error" and collected == [1, 2])

  // --- Negative-control runs ---

  run bugExpectCompleteAcceptsErrorTest =
    init
      .then(emitError)
      .then(bugExpectCompleteAcceptsError)
      .expect(not(probeVerdictFollowsSignal) and not(invariant))

  run bugExpectErrorRejectsErrorTest =
    init
      .then(emitError)
      .then(bugExpectErrorRejectsError)
      .expect(not(probeVerdictFollowsSignal) and not(invariant))

  run bugTimedPFPassesOnEmptyWindowTest =
    init
      .then(bugTimedPFPassesOnEmptyWindow)
      .expect(not(probeTimesOutOnEmptyWindow) and not(invariant))

  run bugToStrictDropsPrefixTest =
    init
      .then(emitNext(1))
      .then(emitError)
      .then(bugToStrictDropsPrefix)
      .expect(not(toStrictReportsCollectedPrefix) and not(invariant))
}
