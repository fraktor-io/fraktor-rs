// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// When the evidence audit counts `fast-gates`, whose other half is `fast-gates-aislop`.
//
// The two jobs share the checks that one job ran before. So a passed `fast-gates` proves nothing
// without a passed `fast-gates-aislop` of the same head, run and attempt. GitHub reports either half
// as a job, which always states its run and attempt, or as a check run, which can lack them. The
// other obligations of the audit are in `selection.qnt`, whose runs always have both halves.
//
// Pekko: no counterpart.
module fast_gates_halves_rules {
  // fraktor-added: what reports a half.
  type Source = Job | CheckRun

  // fraktor-added: how a half ended.
  type Conclusion = Success | Skipped | Failure

  // fraktor-added: a run or an attempt against the audited one, `Absent` when the report lacks it.
  type Relation = Same | Other | Absent

  // fraktor-added: what `fast-gates-aislop` reports.
  type Report = {
    source: Source, conclusion: Conclusion, sameHead: bool, ofRun: Relation, ofAttempt: Relation,
  }

  // fraktor-added: the evidence of `fast-gates-aislop`.
  type Companion = NoCompanion | Reported(Report)

  // fraktor-added: what the audit says of `fast-gates`.
  type Verdict = NotAudited | Passed | Failed

  // fraktor-added: one audited capture, whose `fast-gates` itself succeeded.
  type Contract = { fastGates: Source, companion: Companion, verdict: Verdict }

  // fraktor-added: what makes the report of `fast-gates-aislop` worthless.
  pure def hasDefect(report: Report): bool = or {
    report.conclusion != Success,
    not(report.sameHead),
    report.ofRun != Same,
    report.ofAttempt != Same,
  }

  // fraktor-added: the audit passes exactly when there is a report without a defect, whichever of
  // the two sources reports either half.
  pure def contractHolds(c: Contract): bool =
    match c.companion {
      | NoCompanion => c.verdict != Passed
      | Reported(report) => and {
        c.verdict == Passed implies not(hasDefect(report)),
        c.verdict == Failed implies hasDefect(report),
      }
    }
}

module fast_gates_halves_boundary {
  import fast_gates_halves_rules.*

  // fraktor-added: one record, whose contract holds the evidence and the verdict.
  type State = { seen: Contract }

  // fraktor-added: the capture that a replay audits.
  type Action =
    | Init
    | AuditAlone({ fastGates: Source })
    | AuditPair({
        fastGates: Source, source: Source, conclusion: Conclusion, sameHead: bool, ofRun: Relation,
        ofAttempt: Relation,
      })
    | MutantLoneHalfPasses
    | MutantUnverifiedHalfPasses

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the capture for the replay.
  var lastAction: Action

  // fraktor-added: before an audit.
  pure val initial: State = {
    seen: { fastGates: Job, companion: NoCompanion, verdict: NotAudited },
  }

  // fraktor-added: a successful half of the audited head, run and attempt.
  pure def whole(source: Source): Report =
    { source: source, conclusion: Success, sameHead: true, ofRun: Same, ofAttempt: Same }

  // fraktor-added: `is_fast_gates_companion` and `fast_gates_passed`.
  pure def verdictOf(companion: Companion): Verdict =
    match companion {
      | NoCompanion => Failed
      | Reported(report) =>
        if (report.conclusion == Success and report.sameHead and report.ofRun == Same
          and report.ofAttempt == Same) Passed
        else Failed
    }

  // fraktor-added: a job always states its run and its attempt.
  pure def canExist(report: Report): bool =
    report.source == Job implies (report.ofRun != Absent and report.ofAttempt != Absent)

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: a capture without `fast-gates-aislop`.
  action auditAlone(fastGates: Source): bool = all {
    state' = {
      seen: { fastGates: fastGates, companion: NoCompanion, verdict: verdictOf(NoCompanion) },
    },
    lastAction' = AuditAlone({ fastGates: fastGates }),
  }

  // fraktor-added: a capture with a report of `fast-gates-aislop`.
  action auditPair(fastGates: Source, report: Report): bool = all {
    canExist(report),
    state' = {
      seen: {
        fastGates: fastGates, companion: Reported(report), verdict: verdictOf(Reported(report)),
      },
    },
    lastAction' = AuditPair({
      fastGates: fastGates, source: report.source, conclusion: report.conclusion,
      sameHead: report.sameHead, ofRun: report.ofRun, ofAttempt: report.ofAttempt,
    }),
  }

  // fraktor-added: every capture that there can be.
  action step: bool = {
    nondet fastGates = Set(Job, CheckRun).oneOf()
    nondet source = Set(Job, CheckRun).oneOf()
    nondet conclusion = Set(Success, Skipped, Failure).oneOf()
    nondet sameHead = Bool.oneOf()
    nondet ofRun = Set(Same, Other, Absent).oneOf()
    nondet ofAttempt = Set(Same, Other, Absent).oneOf()
    any {
      auditAlone(fastGates),
      auditPair(fastGates, {
        source: source, conclusion: conclusion, sameHead: sameHead, ofRun: ofRun, ofAttempt: ofAttempt,
      }),
    }
  }

  // fraktor-added: negative control, an audit that reads `fast-gates` alone.
  action mutantLoneHalfPasses: bool = all {
    state' = { seen: { fastGates: Job, companion: NoCompanion, verdict: Passed } },
    lastAction' = MutantLoneHalfPasses,
  }

  // fraktor-added: negative control, an audit that takes a check run without its attempt.
  action mutantUnverifiedHalfPasses: bool = all {
    state' = {
      seen: {
        fastGates: CheckRun,
        companion: Reported({
          source: CheckRun, conclusion: Success, sameHead: true, ofRun: Same, ofAttempt: Absent,
        }),
        verdict: Passed,
      },
    },
    lastAction' = MutantUnverifiedHalfPasses,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: every way in which the other half can be lost, stale or unverified, beside each
  // source of `fast-gates`.
  run everyCaptureTest = init
    .then(auditPair(Job, whole(Job))).expect(state.seen.verdict == Passed and invariant)
    .then(auditAlone(Job)).expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(Job, { ...whole(Job), conclusion: Skipped }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(Job, { ...whole(Job), conclusion: Failure }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(Job, { ...whole(Job), sameHead: false }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(Job, { ...whole(Job), ofRun: Other }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(Job, { ...whole(Job), ofAttempt: Other }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, whole(CheckRun))).expect(state.seen.verdict == Passed and invariant)
    .then(auditAlone(CheckRun)).expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, { ...whole(CheckRun), conclusion: Skipped }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, { ...whole(CheckRun), conclusion: Failure }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, { ...whole(CheckRun), sameHead: false }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, { ...whole(CheckRun), ofRun: Other }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, { ...whole(CheckRun), ofAttempt: Other }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, { ...whole(CheckRun), ofRun: Absent }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, { ...whole(CheckRun), ofAttempt: Absent }))
    .expect(state.seen.verdict == Failed and invariant)
    .then(auditPair(CheckRun, whole(Job))).expect(state.seen.verdict == Passed and invariant)
    .then(auditPair(Job, whole(CheckRun))).expect(state.seen.verdict == Passed and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantLoneHalfPassesTest = init.then(mutantLoneHalfPasses).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantUnverifiedHalfPassesTest = init.then(mutantUnverifiedHalfPasses).expect(not(invariant))
}
