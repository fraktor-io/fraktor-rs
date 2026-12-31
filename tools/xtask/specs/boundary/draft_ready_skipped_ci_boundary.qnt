// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How `draft-ready` reads a Draft head whose heavy workflows took no runner.
//
// Main PR CI, Lean Verify and Docs CI skip every job of a Draft pull request, and `Bug PR MBT` runs
// on a Draft too. `draft-ready` promotes a Draft when each of the three workflows either skipped the
// Draft as a whole or passed as a whole, and `Bug PR MBT` passed. The gate and the first job of a
// workflow stand for the whole. A gate that was skipped beside a first job that ran shows a run that
// somebody stopped, so it is no evidence. GitHub lists the caller `Run CI` of a skipped Main PR CI
// and none of the jobs of `ci.yml`; a run that started lists those jobs and no `Run CI`.
//
// The model holds the newest run of each check. The other rules for a promotion (labels, conflicts,
// reviewers, admission) hold all the time here. They are in `draft_ready.qnt`.
//
// Pekko: no counterpart.
module draft_ready_skipped_ci_rules {
  // fraktor-added: the checks that say how the required workflows ended. `CodeJobs` stands for
  // `fast-gates`, `windows` and `id-allocator` of `ci.yml`.
  type Check =
    | MainGate
    | RunCi
    | PrCiJobs
    | CodeJobs
    | LeanGate
    | LeanChanges
    | DocsGate
    | DocChanges
    | BugEvidence

  // fraktor-added: how the newest run of a check ended. `SkippedElsewhere` is a skipped check of the
  // same name from another workflow.
  type End = Absent | Running | Passed | Skipped | Failed | SkippedElsewhere

  // fraktor-added: what `draft-ready` answers. `Unasked` stands for not asked since the last change.
  type Answer = Unasked | Promoted | Held

  // fraktor-added: the checks of the head, and the answer for them.
  type Contract = { checks: Check -> End, answer: Answer }

  // fraktor-added: every check of the model.
  pure val CHECKS: Set[Check] = Set(
    MainGate, RunCi, PrCiJobs, CodeJobs, LeanGate, LeanChanges, DocsGate, DocChanges, BugEvidence
  )

  // fraktor-added: every way in which a check ends.
  pure val ENDS: Set[End] = Set(Absent, Running, Passed, Skipped, Failed, SkippedElsewhere)

  // fraktor-added: the head of a Draft whose three workflows skipped every job.
  pure val IDLE: Check -> End = Map(
    MainGate -> Skipped, RunCi -> Skipped, PrCiJobs -> Absent, CodeJobs -> Absent,
    LeanGate -> Skipped, LeanChanges -> Skipped, DocsGate -> Skipped, DocChanges -> Skipped,
    BugEvidence -> Passed
  )

  // fraktor-added: the head of a Draft whose three workflows ran, as before they skipped a Draft.
  pure val RAN: Check -> End = Map(
    MainGate -> Passed, RunCi -> Absent, PrCiJobs -> Passed, CodeJobs -> Passed,
    LeanGate -> Passed, LeanChanges -> Passed, DocsGate -> Passed, DocChanges -> Passed,
    BugEvidence -> Passed
  )

  // fraktor-added: a promotion rests on whole workflows and on `Bug PR MBT`, and the two heads above
  // are promoted.
  pure def contractHolds(c: Contract): bool = and {
    c.answer == Promoted implies and {
      CHECKS.forall(check => not(Set(Running, Failed, SkippedElsewhere).contains(c.checks.get(check)))),
      c.checks.get(BugEvidence) == Passed,
      c.checks.get(LeanGate) != Absent and c.checks.get(LeanGate) == c.checks.get(LeanChanges),
      c.checks.get(DocsGate) != Absent and c.checks.get(DocsGate) == c.checks.get(DocChanges),
      c.checks.get(MainGate) == Skipped implies c.checks.get(RunCi) == Skipped,
      c.checks.get(MainGate) != Skipped implies
        Set(MainGate, PrCiJobs, CodeJobs).forall(check => c.checks.get(check) == Passed),
    },
    c.answer == Held implies c.checks != IDLE and c.checks != RAN,
  }
}

module draft_ready_skipped_ci_boundary {
  import draft_ready_skipped_ci_rules.*

  // fraktor-added: one record, whose contract holds the checks and the answer.
  type State = { seen: Contract }

  // fraktor-added: the call that a replay makes, with its arguments.
  type Action =
    | Init
    | Report({ check: Check, end: End })
    | Ask
    | MutantSkipIsNoEvidence
    | MutantGateAlone
    | MutantOriginUnseen
    | MutantBugSkipped

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: how a workflow ended, by its gate and its first job.
  pure def workflowEnd(gate: End, firstJob: End): End =
    if (gate == firstJob and Set(Passed, Skipped).contains(gate)) gate else Absent

  // fraktor-added: Main PR CI, whose first check is `Run CI` when it skipped the Draft.
  pure def mainEnd(checks: Check -> End): End = {
    val gate = checks.get(MainGate)
    val end = workflowEnd(gate, if (gate == Skipped) checks.get(RunCi) else checks.get(PrCiJobs))
    if (end == Passed and checks.get(CodeJobs) != Passed) Absent else end
  }

  // fraktor-added: a check that ended badly holds the Draft, whether a workflow needs it or not. A
  // code job is skipped only beside `docs-check`, which this model leaves out.
  pure def nothingBad(checks: Check -> End): bool = and {
    CHECKS.forall(check => not(Set(Running, Failed, SkippedElsewhere).contains(checks.get(check)))),
    checks.get(CodeJobs) != Skipped,
  }

  // fraktor-added: `draft_evidence_allows` on the checks of the head.
  pure def answerFor(checks: Check -> End): Answer =
    if (and {
      nothingBad(checks),
      mainEnd(checks) != Absent,
      workflowEnd(checks.get(LeanGate), checks.get(LeanChanges)) != Absent,
      workflowEnd(checks.get(DocsGate), checks.get(DocChanges)) != Absent,
      checks.get(BugEvidence) == Passed,
    }) Promoted else Held

  // fraktor-added: starts with a Draft that took no runner.
  action init: bool = all {
    state' = { seen: { checks: IDLE, answer: Unasked } },
    lastAction' = Init,
  }

  // fraktor-added: GitHub reports a newer run of a check.
  action report(check: Check, end: End): bool = all {
    state' = { seen: { checks: state.seen.checks.set(check, end), answer: Unasked } },
    lastAction' = Report({ check: check, end: end }),
  }

  // fraktor-added: `draft-ready` reads the head.
  action ask: bool = all {
    state' = { seen: { ...state.seen, answer: answerFor(state.seen.checks) } },
    lastAction' = Ask,
  }

  // fraktor-added: any check changes at any time.
  action step: bool = {
    nondet check = CHECKS.oneOf()
    nondet end = ENDS.oneOf()
    any { report(check, end), ask }
  }

  // fraktor-added: negative control, the rule that needs a passed gate on a Draft too.
  action mutantSkipIsNoEvidence: bool = all {
    state.seen.checks.get(MainGate) == Skipped,
    state' = { seen: { ...state.seen, answer: Held } },
    lastAction' = MutantSkipIsNoEvidence,
  }

  // fraktor-added: negative control, a rule that reads the gate and not the first job.
  action mutantGateAlone: bool = all {
    Set(MainGate, LeanGate, DocsGate).forall(gate => state.seen.checks.get(gate) == Skipped),
    state' = { seen: { ...state.seen, answer: Promoted } },
    lastAction' = MutantGateAlone,
  }

  // fraktor-added: negative control, a rule that reads the name of a check and not its workflow.
  action mutantOriginUnseen: bool = all {
    state.seen.checks.get(LeanGate) == SkippedElsewhere,
    state' = { seen: { ...state.seen, answer: Promoted } },
    lastAction' = MutantOriginUnseen,
  }

  // fraktor-added: negative control, a rule that takes the skip of `Bug PR MBT` for a pass.
  action mutantBugSkipped: bool = all {
    state.seen.checks.get(BugEvidence) == Skipped,
    state' = { seen: { ...state.seen, answer: Promoted } },
    lastAction' = MutantBugSkipped,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: a Draft that took no runner is promoted.
  run idleDraftTest = init
    .then(ask).expect(state.seen.answer == Promoted and invariant)

  // fraktor-added: a Draft whose workflows still ran is promoted once every one of them passed.
  run startedDraftTest = init
    .then(report(RunCi, Absent))
    .then(report(MainGate, Passed))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(PrCiJobs, Passed))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(CodeJobs, Passed))
    .then(ask).expect(state.seen.answer == Promoted and invariant)
    .then(report(LeanGate, Passed))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(LeanChanges, Passed))
    .then(report(DocsGate, Passed))
    .then(report(DocChanges, Passed))
    .then(ask).expect(state.seen.checks == RAN and state.seen.answer == Promoted and invariant)

  // fraktor-added: a gate that was skipped beside a first job that ran is a stopped run.
  run stoppedRunTest = init
    .then(report(LeanChanges, Passed))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(LeanChanges, Skipped))
    .then(report(DocChanges, Passed))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(DocChanges, Skipped))
    .then(report(RunCi, Absent))
    .then(report(PrCiJobs, Passed))
    .then(ask).expect(state.seen.answer == Held and invariant)

  // fraktor-added: a skipped check of another workflow is no evidence.
  run otherWorkflowTest = init
    .then(report(LeanGate, SkippedElsewhere))
    .then(ask).expect(state.seen.answer == Held and invariant)

  // fraktor-added: a check that is absent, runs or failed holds the Draft.
  run unsettledCheckTest = init
    .then(report(MainGate, Absent))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(MainGate, Skipped))
    .then(report(DocsGate, Running))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(DocsGate, Failed))
    .then(ask).expect(state.seen.answer == Held and invariant)

  // fraktor-added: `Bug PR MBT` runs on a Draft, so it has to pass.
  run bugEvidenceTest = init
    .then(report(BugEvidence, Skipped))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(BugEvidence, Absent))
    .then(ask).expect(state.seen.answer == Held and invariant)
    .then(report(BugEvidence, Passed))
    .then(ask).expect(state.seen.answer == Promoted and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantSkipIsNoEvidenceTest = init
    .then(mutantSkipIsNoEvidence).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantGateAloneTest = init
    .then(report(LeanChanges, Passed))
    .then(mutantGateAlone).expect(not(invariant))

  // fraktor-added: the third negative control breaks the contract.
  run mutantOriginUnseenTest = init
    .then(report(LeanGate, SkippedElsewhere))
    .then(mutantOriginUnseen).expect(not(invariant))

  // fraktor-added: the fourth negative control breaks the contract.
  run mutantBugSkippedTest = init
    .then(report(BugEvidence, Skipped))
    .then(mutantBugSkipped).expect(not(invariant))
}
