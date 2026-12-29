// spec-kind: interface
// Pekko v2.0.0 testkit/metrics/MetricsKit.scala:88,96-110,154-174,
// MetricsKitOps.scala (averageGauge), and reporter/PekkoConsoleReporter.scala
// (report). PrintStream records write/flush errors and returns, so a
// reportAndClearMetrics still reaches clearMetrics (#530).
//
// One synchronous console report can look up one averaging gauge during its
// first write. Keep both readings after adding a sample through the returned
// handle: a preexisting handle for that key must see the addition too (#531).
// The registry is cleared on return, including a key added by the writer
// (#339). Each registration starts with one sample, and a failed write or
// flush is the only fault in its report. See console_reporter.qnt for
// scheduled reports and output locking.
module metrics_registry {
  pure val Names = Set("original", "late")
  pure val CallbackSample = 33

  type Operation =
    | Init
    | RegisterGauge({ key: str, sample: int })
    | ReportAndClear({ key: str })
    | WriteFailure
    | FlushFailure
    | Report
    | Clear

  type Registry = str -> int
  type State = {
    registered: Registry,
    // (Original handle, acquired handle). -1 means there was no handle.
    duringReport: (int, int),
    // Keys printed by an ordinary report.
    printed: Set[str],
  }

  pure val Empty: State = { registered: Map(), duringReport: (-1, -1), printed: Set() }
  var state: State
  var operation: Operation

  action record(op: Operation, updated: State): bool = all {
    operation' = op,
    state' = updated,
  }

  action init = record(Init, Empty)

  action registerGauge(key: str, sample: int): bool = all {
    not(state.registered.keys().contains(key)),
    record(RegisterGauge({ key: key, sample: sample }), {
      ...Empty, registered: state.registered.put(key, sample),
    }),
  }

  pure def addDuringReport(registered: Registry, key: str): (int, int) =
    if (registered.keys().contains(key)) {
      val average = (registered.get(key) + CallbackSample) / 2
      (average, average)
    } else (-1, CallbackSample)

  action reportAndClear(key: str): bool =
    record(ReportAndClear({ key: key }), {
      ...Empty, duringReport: addDuringReport(state.registered, key),
    })

  action writeFailure = record(WriteFailure, Empty)
  action flushFailure = record(FlushFailure, Empty)

  action reportMetrics = record(Report, {
    ...Empty, registered: state.registered, printed: state.registered.keys(),
  })

  action clearMetrics = record(Clear, Empty)

  action step = {
    nondet key = Names.oneOf()
    nondet sample = Set(11, 17).oneOf()
    any {
      registerGauge(key, sample),
      reportAndClear(key),
      writeFailure,
      flushFailure,
      reportMetrics,
      clearMetrics,
    }
  }

  val clearedAfterReport = match operation {
    | ReportAndClear(_) => state.registered == Map()
    | WriteFailure => state.registered == Map()
    | FlushFailure => state.registered == Map()
    | _ => true
  }
  val sharedGauge = state.duringReport._1 == -1 or state.duringReport._1 == state.duringReport._2
  val invariant = clearedAfterReport and sharedGauge

  run clearsLateGaugeTest =
    init.then(registerGauge("original", 11)).then(reportAndClear("late"))
      .expect(state.registered == Map() and state.duringReport == (-1, 33))

  run sharesGaugeDuringReportTest =
    init.then(registerGauge("original", 11)).then(reportAndClear("original"))
      .expect(state.duringReport == (22, 22) and state.registered == Map())

  run clearsAfterWriteErrorTest =
    init.then(registerGauge("original", 11)).then(writeFailure).then(reportMetrics)
      .expect(state.registered == Map() and state.printed == Set())

  run clearsAfterFlushErrorTest =
    init.then(registerGauge("original", 11)).then(flushFailure).then(reportMetrics)
      .expect(state.registered == Map() and state.printed == Set())

  run reportsUntilClearedTest =
    init.then(registerGauge("original", 11)).then(reportMetrics)
      .then(all { assert(state.printed == Set("original")), clearMetrics })
      .expect(state.registered == Map())
}
