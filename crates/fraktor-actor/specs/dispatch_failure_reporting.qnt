// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The guard of a dispatch failure report (#1386, #1855;
// crates/fraktor-actor-kernel/src/kernel/dispatch/dispatch_failure_reporting.rs),
// read from Pekko v2.0.0 `DispatchFailureReporting`
// (`dispatch/AbstractDispatcher.scala`) and `DispatchFailureReportingSpec.scala`.
//
// A report publishes to the event stream, and a subscriber can report again
// on the same execution context before the publish returns — including on a
// different event stream or through a rejecting executor. The guard holds the
// contexts that are publishing: a report from a context that is not in it
// publishes and enters it, and a report from one that is goes to the standard
// output instead. The publish leaves the guard when it returns and also when
// a subscriber panics. Contexts do not share the guard's mark. Once a
// rejecting executor recovers, subsequent dispatches succeed normally.
//
// `log` is what an observer sees, in order: each publish, each report sent
// to the standard output, each end of a publish (returned or unwound),
// executor rejection/recovery transitions, and successful dispatches.
// `before` and `wasRejecting` capture the guard and executor state as the
// last step found them, and `last` is the entry that step added, so the
// invariant judges each step on its own.
module dispatch_failure_reporting {
  pure val CONTEXTS = Set("A", "B")
  pure val STREAMS = Set("S1", "S2")

  // Quint has no string concatenation, so each entry of `log` is spelled out.
  pure val PUBLISH = Map("A" -> "publish:A", "B" -> "publish:B")
  pure val PUBLISH_S2 = Map("A" -> "publish:A:S2", "B" -> "publish:B:S2")
  pure val STDOUT = Map("A" -> "stdout:A", "B" -> "stdout:B")
  pure val STDOUT_S2 = Map("A" -> "stdout:A:S2", "B" -> "stdout:B:S2")
  pure val END = Map("A" -> "end:A", "B" -> "end:B")
  pure val UNWIND = Map("A" -> "unwind:A", "B" -> "unwind:B")
  pure val DISPATCH_OK = Map("A" -> "dispatch_ok:A", "B" -> "dispatch_ok:B")
  pure val EXECUTOR_REJECT = "executor:reject"
  pure val EXECUTOR_RECOVER = "executor:recover"

  var reporting: Set[str]
  var before: Set[str]
  var executorRejecting: bool
  var wasRejecting: bool
  var last: str
  var log: List[str]

  action init = all {
    reporting' = Set(),
    before' = Set(),
    executorRejecting' = false,
    wasRejecting' = false,
    last' = "",
    log' = [],
  }

  action record(entry: str): bool = all {
    before' = reporting,
    wasRejecting' = executorRejecting,
    last' = entry,
    log' = log.append(entry),
  }

  // DispatchFailureReportingSpec.scala:186-213: the guard is per context and
  // shared across event streams, so a nested report on another stream still
  // diverts to stdout.
  action reportOn(c: str, s: str): bool = all {
    CONTEXTS.contains(c),
    STREAMS.contains(s),
    executorRejecting' = executorRejecting,
    if (reporting.contains(c)) all {
      reporting' = reporting,
      record(if (s == "S1") STDOUT.get(c) else STDOUT_S2.get(c)),
    } else all {
      reporting' = reporting.union(Set(c)),
      record(if (s == "S1") PUBLISH.get(c) else PUBLISH_S2.get(c)),
    },
  }

  action report(c: str): bool = reportOn(c, "S1")

  action finish(c: str): bool = all {
    reporting.contains(c),
    reporting' = reporting.exclude(Set(c)),
    executorRejecting' = executorRejecting,
    record(END.get(c)),
  }

  // A subscriber panics: the publish unwinds and leaves the guard.
  action unwind(c: str): bool = all {
    reporting.contains(c),
    reporting' = reporting.filter(o => o != c),
    executorRejecting' = executorRejecting,
    record(UNWIND.get(c)),
  }

  // DispatchFailureReportingSpec.scala:146,169: the executor begins rejecting
  // task submissions.
  action rejectExecutor: bool = all {
    not(executorRejecting),
    reporting' = reporting,
    executorRejecting' = true,
    record(EXECUTOR_REJECT),
  }

  // DispatchFailureReportingSpec.scala:156,171: the executor accepts task
  // submissions again.
  action recoverExecutor: bool = all {
    executorRejecting,
    reporting' = reporting,
    executorRejecting' = false,
    record(EXECUTOR_RECOVER),
  }

  // DispatchFailureReportingSpec.scala:131-181: dispatching while the executor
  // rejects enters failure reporting (diverting nested rejections to stdout);
  // once the executor recovers, dispatch succeeds normally.
  action dispatch(c: str): bool = all {
    CONTEXTS.contains(c),
    if (executorRejecting) reportOn(c, "S1")
    else all {
      reporting' = reporting,
      executorRejecting' = executorRejecting,
      record(DISPATCH_OK.get(c)),
    },
  }

  action step = any {
    {
      nondet c = CONTEXTS.oneOf()
      nondet s = STREAMS.oneOf()
      reportOn(c, s)
    },
    {
      nondet c = CONTEXTS.oneOf()
      any { finish(c), unwind(c), dispatch(c) }
    },
    rejectExecutor,
    recoverExecutor,
  }

  // Broken transitions for negative control tests (not connected to `step`).
  // m13_ctrl_no_guard: re-entry guard disabled, so a nested report publishes again.
  action reportNoGuard(c: str): bool = all {
    CONTEXTS.contains(c),
    reporting' = reporting.union(Set(c)),
    executorRejecting' = executorRejecting,
    record(PUBLISH.get(c)),
  }

  // m13_ctrl_unwind_keeps: panic unwind forgets to release the context from the guard.
  action unwindKeepsGuard(c: str): bool = all {
    reporting.contains(c),
    reporting' = reporting,
    executorRejecting' = executorRejecting,
    record(UNWIND.get(c)),
  }

  // Broken per-stream guard: a nested report on another EventStream publishes
  // instead of diverting to stdout.
  action reportCrossStreamWithoutSharedGuard(c: str): bool = all {
    CONTEXTS.contains(c),
    reporting' = reporting.union(Set(c)),
    executorRejecting' = executorRejecting,
    record(PUBLISH_S2.get(c)),
  }

  // Broken executor recovery: recovery fails to clear the rejecting state.
  action recoverExecutorMissing: bool = all {
    executorRejecting,
    reporting' = reporting,
    executorRejecting' = true,
    record(EXECUTOR_RECOVER),
  }

  // Broken shared guard: another context's in-flight report diverts this
  // context to stdout.
  action reportSharedGuard(c: str): bool = all {
    CONTEXTS.contains(c),
    reporting.size() > 0,
    reporting' = reporting,
    executorRejecting' = executorRejecting,
    record(STDOUT.get(c)),
  }

  // A publish on any event stream starts only on a context outside the guard
  // and enters it, a report goes to the standard output only from a context
  // inside it, an end (returned or unwound) leaves the guard, executor
  // transitions flip the rejecting state, and a normal dispatch succeeds only
  // while the executor accepts.
  val invariant = all {
    CONTEXTS.forall(c => all {
      (last == PUBLISH.get(c) or last == PUBLISH_S2.get(c)) implies
        (not(before.contains(c)) and reporting.contains(c)),
      (last == STDOUT.get(c) or last == STDOUT_S2.get(c)) implies
        (before.contains(c) and reporting.contains(c)),
      (last == END.get(c) or last == UNWIND.get(c)) implies
        not(reporting.contains(c)),
      last == DISPATCH_OK.get(c) implies
        (not(wasRejecting) and not(executorRejecting)),
    }),
    last == EXECUTOR_REJECT implies (not(wasRejecting) and executorRejecting),
    last == EXECUTOR_RECOVER implies (wasRejecting and not(executorRejecting)),
  }

  run nestedReportGoesToStandardOutTest = init.then(report("A")).then(report("A")).then(finish("A"))
    .then(report("A")).then(finish("A"))
    .expect(log == ["publish:A", "stdout:A", "end:A", "publish:A", "end:A"] and invariant)

  run panicReleasesTheGuardTest = init.then(report("A")).then(unwind("A")).then(report("A")).then(finish("A"))
    .expect(log == ["publish:A", "unwind:A", "publish:A", "end:A"] and invariant)

  run concurrentReportsKeepTheirOwnGuardTest = init.then(report("A")).then(report("B")).then(report("A"))
    .then(report("B")).then(finish("A")).then(finish("B"))
    .expect(log == ["publish:A", "publish:B", "stdout:A", "stdout:B", "end:A", "end:B"] and invariant)

  run crossEventStreamNestedReportGoesToStandardOutTest =
    init
      .then(reportOn("A", "S1"))
      .then(reportOn("A", "S2"))
      .then(finish("A"))
      .then(reportOn("A", "S1"))
      .then(finish("A"))
      .expect(log == ["publish:A", "stdout:A:S2", "end:A", "publish:A", "end:A"] and invariant)

  run executorRejectionDivertsNestedAndRecoversTest =
    init
      .then(rejectExecutor)
      .then(dispatch("A"))
      .then(dispatch("A"))
      .then(finish("A"))
      .then(recoverExecutor)
      .then(dispatch("B"))
      .expect(
        log == [
          "executor:reject",
          "publish:A",
          "stdout:A",
          "end:A",
          "executor:recover",
          "dispatch_ok:B",
        ] and invariant
      )

  run m13CtrlNoGuardViolatesInvariantTest =
    init
      .then(report("A")).expect(invariant)
      .then(reportNoGuard("A")).expect(last == "publish:A" and before.contains("A") and not(invariant))

  run m13CtrlUnwindKeepsGuardViolatesInvariantTest =
    init
      .then(report("A")).expect(invariant)
      .then(unwindKeepsGuard("A")).expect(last == "unwind:A" and reporting.contains("A") and not(invariant))

  run crossStreamPerStreamGuardViolatesInvariantTest =
    init
      .then(reportOn("A", "S1")).expect(invariant)
      .then(reportCrossStreamWithoutSharedGuard("A"))
      .expect(last == "publish:A:S2" and before.contains("A") and not(invariant))

  run executorRecoveryMissingViolatesInvariantTest =
    init
      .then(rejectExecutor).expect(invariant)
      .then(dispatch("A")).expect(invariant)
      .then(finish("A")).expect(invariant)
      .then(recoverExecutorMissing).expect(last == "executor:recover" and executorRejecting and not(invariant))

  run sharedGuardAcrossContextsViolatesInvariantTest =
    init
      .then(report("A")).expect(invariant)
      .then(reportSharedGuard("B")).expect(last == "stdout:B" and not(before.contains("B")) and not(invariant))
}
