// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of StreamRef pairing concerns:
// single-use materialization claim, StreamRefResolver round trip, and the
// concurrent cancel (SourceRef side) versus completion (SinkRef side) race
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// The pairing replay reads snkSt from SinkRefState and srcSt from SourceRefState.
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/SourceRefImpl.scala:33-42,139-142
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/SinkRefImpl.scala:34-43,80-83
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/StreamRefResolverImpl.scala:28-44
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/SourceRefImpl.scala:298-302,323-331,404-411,462-481
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/SinkRefImpl.scala:166-192,209-217,291-297
//
// Rust-specific abnormal transitions (owner-approved 2026-12-10 checklist):
//   (1) in-flight: the cancel and the completion cross on the wire; each side
//       ignores the other's final signal while it waits for its own exchange.
//   (2) queued then dropped: messages to a side that already stopped are dropped,
//       and only timers or Terminated move the waiting side forward.
//   (3) re-entry: the materialization claim is one compare-and-set, never a
//       read followed by a separate write that another caller can interleave.
module stream_ref_pairing {
  pure val ATTEMPTS = 3
  pure val DEFAULT_ADDRESS = 1
  pure val LOCAL = 0

  // SourceRefImpl.scala:36-37, SinkRefImpl.scala:37-38 — compareAndSet(false, true)
  pure def tryClaim(claimed: bool): bool = not(claimed)

  // StreamRefResolverImpl.scala:28-38 — toSerializationFormatWithAddress fills in the default address
  pure def canonicalAddress(addr: int): int = if (addr == LOCAL) DEFAULT_ADDRESS else addr
  pure def toSerializationFormat(path: int, addr: int): int = path * 10 + canonicalAddress(addr)
  // StreamRefResolverImpl.scala:40-44 — resolveActorRef
  pure def resolvedPath(serialized: int): int = serialized / 10
  pure def resolvedAddress(serialized: int): int = serialized % 10

  // source side: 0 running, 1 waiting for cancel ack, 2 stopped
  pure val SRC_RUNNING = 0
  pure val SRC_WAITING_ACK = 1
  pure val SRC_STOPPED = 2
  // sink side: 0 running, 1 awaiting partner termination, 2 waiting final-signal deadline, 3 stopped
  pure val SNK_RUNNING = 0
  pure val SNK_AWAITING_TERMINATION = 1
  pure val SNK_WAITING_DEADLINE = 2
  pure val SNK_STOPPED = 3
  // in-flight slots: 0 none, 1 RemoteStreamCompleted, 2 Ack
  pure val NO_MSG = 0
  pure val COMPLETED_MSG = 1
  pure val ACK_MSG = 2

  type Pairing = {
    attemptsLeft: int,
    successes: int,
    failures: int,
    claimed: bool,
    staleReads: int,
    refKind: int,
    refPath: int,
    refAddr: int,
    resolvedKind: int,
    resolvedPath: int,
    resolvedAddr: int,
    srcSt: int,
    snkSt: int,
    toSnk: int,
    toSrc: int,
    srcCancelTimer: bool,
    snkDeadlineTimer: bool,
    srcTermPending: bool,
    snkTermPending: bool,
  }

  var p: Pairing

  pure val initial: Pairing = {
    attemptsLeft: ATTEMPTS,
    successes: 0,
    failures: 0,
    claimed: false,
    staleReads: 0,
    refKind: 0,
    refPath: 0,
    refAddr: 0,
    resolvedKind: 0,
    resolvedPath: 0,
    resolvedAddr: 0,
    srcSt: SRC_RUNNING,
    snkSt: SNK_RUNNING,
    toSnk: NO_MSG,
    toSrc: NO_MSG,
    srcCancelTimer: false,
    snkDeadlineTimer: false,
    srcTermPending: false,
    snkTermPending: false,
  }

  action init: bool = p' = initial

  // SourceRefImpl.scala:139-142, SinkRefImpl.scala:80-83 — one atomic claim per materialization
  action materialize: bool = all {
    p.attemptsLeft > 0,
    p' = if (tryClaim(p.claimed))
           { ...p, attemptsLeft: p.attemptsLeft - 1, successes: p.successes + 1, claimed: true }
         else
           { ...p, attemptsLeft: p.attemptsLeft - 1, failures: p.failures + 1 },
  }

  // StreamRefResolverImpl.scala:28-44 — kind 1 SourceRef, kind 2 SinkRef
  action resolveRef(kind: int, path: int, addr: int): bool = all {
    p.refKind == 0,
    val serialized = toSerializationFormat(path, addr)
    p' = { ...p,
      refKind: kind, refPath: path, refAddr: addr,
      resolvedKind: kind, resolvedPath: resolvedPath(serialized), resolvedAddr: resolvedAddress(serialized),
    },
  }

  // SourceRefImpl.scala:462-481 — downstream cancel sends RemoteStreamCompleted and arms the cancellation deadline
  action srcDownstreamCancel: bool = all {
    p.srcSt == SRC_RUNNING,
    p' = { ...p, srcSt: SRC_WAITING_ACK, toSnk: COMPLETED_MSG, srcCancelTimer: true },
  }

  // SinkRefImpl.scala:291-297 — upstream completion sends RemoteStreamCompleted and awaits partner termination
  action snkUpstreamComplete: bool = all {
    p.snkSt == SNK_RUNNING,
    p.toSrc == NO_MSG,
    p' = { ...p, snkSt: SNK_AWAITING_TERMINATION, toSrc: COMPLETED_MSG },
  }

  // SinkRefImpl.scala:209-217 — partner cancel: cancel and Ack unless already awaiting termination
  action deliverToSnk: bool = all {
    p.toSnk != NO_MSG,
    p' = if (p.snkSt == SNK_RUNNING or p.snkSt == SNK_WAITING_DEADLINE)
           { ...p, toSnk: NO_MSG, snkSt: SNK_STOPPED, toSrc: ACK_MSG, snkTermPending: true, snkDeadlineTimer: false }
         else
           { ...p, toSnk: NO_MSG },
  }

  // SourceRefImpl.scala:284-302,323-331 — completion while running stops after draining (empty buffer);
  // completion while waiting for the ack is ignored; the Ack stops the source
  action deliverToSrc: bool = all {
    p.toSrc != NO_MSG,
    p' = if (p.toSrc == COMPLETED_MSG and p.srcSt == SRC_RUNNING)
           { ...p, toSrc: NO_MSG, srcSt: SRC_STOPPED, srcTermPending: true }
         else if (p.toSrc == ACK_MSG and p.srcSt == SRC_WAITING_ACK)
           { ...p, toSrc: NO_MSG, srcSt: SRC_STOPPED, srcCancelTimer: false, srcTermPending: true }
         else
           { ...p, toSrc: NO_MSG },
  }

  // SourceRefImpl.scala:404-411
  action srcCancelTimerFires: bool = all {
    p.srcSt == SRC_WAITING_ACK,
    p.srcCancelTimer,
    p' = { ...p, srcSt: SRC_STOPPED, srcCancelTimer: false, srcTermPending: true },
  }

  // SinkRefImpl.scala:166-192 — Terminated(source)
  action deliverSrcTerminated: bool = all {
    p.srcTermPending,
    p' = if (p.snkSt == SNK_AWAITING_TERMINATION)
           { ...p, srcTermPending: false, snkSt: SNK_STOPPED, snkTermPending: true }
         else if (p.snkSt == SNK_RUNNING)
           { ...p, srcTermPending: false, snkSt: SNK_WAITING_DEADLINE, snkDeadlineTimer: true }
         else
           { ...p, srcTermPending: false },
  }

  // SinkRefImpl.scala:255-264
  action snkDeadlineFires: bool = all {
    p.snkSt == SNK_WAITING_DEADLINE,
    p.snkDeadlineTimer,
    p' = { ...p, snkSt: SNK_STOPPED, snkDeadlineTimer: false, snkTermPending: true },
  }

  // SourceRefImpl.scala:333-348,385-395 — Terminated(sink) reaches a watching source, which fails after its deadline
  // (the deadline itself is modelled in stream_ref_source_stage); after the cancel the source has unwatched the sink
  action deliverSnkTerminated: bool = all {
    p.snkTermPending,
    p' = if (p.srcSt == SRC_RUNNING)
           { ...p, snkTermPending: false, srcSt: SRC_STOPPED, srcTermPending: true }
         else
           { ...p, snkTermPending: false },
  }

  action idle: bool = p' = p

  action step: bool = any {
    materialize,
    {
      nondet kind = Set(1, 2).oneOf()
      nondet path = Set(1, 2).oneOf()
      nondet addr = Set(LOCAL, 1, 2).oneOf()
      resolveRef(kind, path, addr)
    },
    srcDownstreamCancel,
    snkUpstreamComplete,
    deliverToSnk,
    deliverToSrc,
    srcCancelTimerFires,
    deliverSrcTerminated,
    snkDeadlineFires,
    deliverSnkTerminated,
    idle,
  }

  // --- Invariants ---
  val singleMaterialization = and {
    p.successes <= 1,
    p.claimed iff (p.successes == 1),
    p.successes + p.failures + p.attemptsLeft == ATTEMPTS,
  }
  val resolverRoundTrip = (p.refKind != 0) implies and {
    p.resolvedKind == p.refKind,
    p.resolvedPath == p.refPath,
    p.resolvedAddr == canonicalAddress(p.refAddr),
  }
  val progressPossible = or {
    p.srcSt == SRC_RUNNING,
    p.snkSt == SNK_RUNNING,
    p.toSnk != NO_MSG,
    p.toSrc != NO_MSG,
    p.srcTermPending,
    p.snkTermPending,
    p.srcSt == SRC_WAITING_ACK and p.srcCancelTimer,
    p.snkSt == SNK_WAITING_DEADLINE and p.snkDeadlineTimer,
  }
  val pairNeverHangs = (p.srcSt == SRC_STOPPED and p.snkSt == SNK_STOPPED) or progressPossible

  val invariant = and {
    singleMaterialization,
    resolverRoundTrip,
    pairNeverHangs,
  }

  // --- Negative-control bug actions ---
  action bugRematerialize: bool = all {
    p.attemptsLeft > 0,
    p.claimed,
    p' = { ...p, attemptsLeft: p.attemptsLeft - 1, successes: p.successes + 1 },
  }

  action bugCheckThenSetRead: bool = all {
    p.attemptsLeft > 0,
    not(p.claimed),
    p' = { ...p, attemptsLeft: p.attemptsLeft - 1, staleReads: p.staleReads + 1 },
  }

  action bugCheckThenSetWrite: bool = all {
    p.staleReads > 0,
    p' = { ...p, staleReads: p.staleReads - 1, successes: p.successes + 1, claimed: true },
  }

  action bugResolveWithoutAddress(kind: int, path: int, addr: int): bool = all {
    p.refKind == 0,
    p' = { ...p,
      refKind: kind, refPath: path, refAddr: addr,
      resolvedKind: kind, resolvedPath: path, resolvedAddr: DEFAULT_ADDRESS,
    },
  }

  action bugCancelWithoutDeadline: bool = all {
    p.srcSt == SRC_RUNNING,
    p' = { ...p, srcSt: SRC_WAITING_ACK, toSnk: COMPLETED_MSG, srcCancelTimer: false },
  }

  action bugStayRunningAfterCompletion: bool = all {
    p.snkSt == SNK_RUNNING,
    p.toSrc == NO_MSG,
    p' = { ...p, toSrc: COMPLETED_MSG },
  }

  action mutantStep: bool = any { step, bugCancelWithoutDeadline }

  // --- Positive witness runs ---
  run singleUseClaimTest =
    init
      .then(materialize)
      .then(materialize)
      .then(materialize)
      .expect(and {
        invariant,
        p.successes == 1,
        p.failures == 2,
        tryClaim(false),
        not(tryClaim(true)),
      })

  run resolverRoundTripTest =
    init
      .then(resolveRef(1, 2, LOCAL))
      .expect(and {
        invariant,
        p.resolvedAddr == DEFAULT_ADDRESS,
        toSerializationFormat(2, 2) == 22,
        resolvedPath(toSerializationFormat(1, 2)) == 1,
        resolvedAddress(toSerializationFormat(1, LOCAL)) == DEFAULT_ADDRESS,
      })

  run sinkRefResolverRoundTripTest =
    init
      .then(resolveRef(2, 1, 2))
      .expect(and { invariant, p.resolvedKind == 2, p.resolvedAddr == 2 })

  run concurrentCancelAndCompleteTest =
    init
      .then(srcDownstreamCancel)
      .then(snkUpstreamComplete)
      .then(deliverToSnk)
      .then(deliverToSrc)
      .then(srcCancelTimerFires)
      .then(deliverSrcTerminated)
      .then(idle)
      .expect(and { invariant, p.srcSt == SRC_STOPPED, p.snkSt == SNK_STOPPED })

  run cancelAckedBeforeCompletionTest =
    init
      .then(srcDownstreamCancel)
      .then(deliverToSnk)
      .then(deliverToSrc)
      .then(deliverSnkTerminated)
      .then(deliverSrcTerminated)
      .expect(and { invariant, p.srcSt == SRC_STOPPED, p.snkSt == SNK_STOPPED })

  run completionBeforeCancelTest =
    init
      .then(snkUpstreamComplete)
      .then(deliverToSrc)
      .then(deliverSrcTerminated)
      .then(deliverSnkTerminated)
      .expect(and { invariant, p.srcSt == SRC_STOPPED, p.snkSt == SNK_STOPPED })

  run sourceDiesBeforeFinalSignalTest =
    init
      .then(srcDownstreamCancel)
      .then(srcCancelTimerFires)
      .then(deliverSrcTerminated)
      .then(deliverToSnk)
      .expect(and { invariant, p.snkSt == SNK_STOPPED, not(p.snkDeadlineTimer) })

  run sinkDeadlineAfterSourceDiedTest =
    init
      .then(srcDownstreamCancel)
      .then(srcCancelTimerFires)
      .then(deliverSrcTerminated)
      .then(snkDeadlineFires)
      .then(deliverToSnk)
      .then(deliverSnkTerminated)
      .expect(and { invariant, p.srcSt == SRC_STOPPED, p.snkSt == SNK_STOPPED })

  // --- Negative-control runs ---
  run bugStayRunningAfterCompletionTest =
    init
      .then(bugStayRunningAfterCompletion)
      .expect(p.snkSt == SNK_RUNNING and p.toSrc == COMPLETED_MSG)

  run bugRematerializeTest =
    init
      .then(materialize)
      .then(bugRematerialize)
      .expect(not(singleMaterialization) and not(invariant))

  run bugCheckThenSetTest =
    init
      .then(bugCheckThenSetRead)
      .then(bugCheckThenSetRead)
      .then(bugCheckThenSetWrite)
      .then(bugCheckThenSetWrite)
      .expect(not(singleMaterialization) and not(invariant))

  run bugResolveWithoutAddressTest =
    init
      .then(bugResolveWithoutAddress(1, 1, 2))
      .expect(not(resolverRoundTrip) and not(invariant))

  run bugCancelWithoutDeadlineTest =
    init
      .then(snkUpstreamComplete)
      .then(bugCancelWithoutDeadline)
      .then(deliverToSnk)
      .then(deliverToSrc)
      .expect(not(pairNeverHangs) and not(invariant))
}
