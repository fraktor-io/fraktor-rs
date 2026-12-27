// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// When Quint Net opens, closes and leaves the issue of one failed job of `main` (#2235).
//
// The model follows the issue for one job and one reason. Two workflows run that job: GitHub announces
// the end of the runs of one, and the net has to poll the other. After each event the hourly sweep
// compares the open issue with the runs that GitHub lists. `merge_group_gate.qnt` states which jobs of
// a failed run are a cause of their own.
//
// Pekko: no counterpart.
module quint_net_recovery_rules {
  // fraktor-added: `fuzz.yml` stands for the announced workflows, `lean-verify.yml` is polled.
  type Workflow = Announced | Polled

  // fraktor-added: the two reasons for an issue. Each has an issue of its own.
  type Reason = Failure | Timeout

  // fraktor-added: how the job ended in a run. A matrix gives it two parts.
  type Ending =
    | Failed
    | TimedOut
    | CancelledRun
    | Passed
    | PassedInPart
    | SkippedJob
    | BrokenPart
    | PassedInFork

  // fraktor-added: one attempt. A rerun keeps `created`, which names the run within its workflow.
  type Attempt = { workflow: Workflow, created: int, started: int, ending: Ending }

  // fraktor-added: the issue. GitHub keeps its reports while it is closed.
  type Issue = NoIssue | OpenIssue | ClosedIssue

  // fraktor-added: what happened last.
  type Event = Idle | Ended(Attempt) | Reopening

  // fraktor-added: what the net sees and what it did. `listed` has the latest attempt of each run,
  // `reported` the attempts that the issue names, and `opened` counts the issues.
  type Contract = {
    reason: Reason, now: int, event: Event, listed: Set[Attempt], reported: Set[Attempt],
    reopened: int, issue: Issue, opened: int, closed: bool,
  }

  // fraktor-added: a cancelled run tells nothing, whatever its jobs did before.
  pure def isReportable(reason: Reason, ending: Ending): bool =
    if (reason == Failure) ending == Failed else ending == TimedOut

  // fraktor-added: every part that ran passed, one ran, and the run belongs to this repository.
  pure def isRepaired(ending: Ending): bool = ending == Passed or ending == PassedInPart

  // fraktor-added: a repaired run of the workflow that started later than the failure, whose commit is
  // no older than the one that failed, and that nobody has rejected by reopening the issue.
  pure def hasNewerRepair(c: Contract, failed: Attempt): bool = c.listed.exists(attempt => and {
    isRepaired(attempt.ending), attempt.workflow == failed.workflow,
    attempt.started > failed.started, attempt.created >= failed.created,
    attempt.started > c.reopened,
  })

  // fraktor-added: the promises to the reader of an issue.
  pure def contractHolds(c: Contract): bool = and {
    // One issue at a time, and one for every failure.
    (c.issue == NoIssue) iff (c.opened == 0),
    (c.issue == NoIssue) iff (c.reported == Set()),
    c.reported.forall(attempt => isReportable(c.reason, attempt.ending)),
    match c.event {
      | Ended(attempt) => isReportable(c.reason, attempt.ending) implies c.reported.contains(attempt)
      | _ => true
    },
    // An issue closes only when newer repairs stand against every failure and the last reopening.
    c.closed implies (c.issue == ClosedIssue and c.reported.forall(attempt => hasNewerRepair(c, attempt))),
    // A reopened issue stays open until something else happens.
    c.event == Reopening implies c.issue == OpenIssue,
    // A new run that passed closes the issue when no other workflow is broken.
    match c.event {
      | Ended(attempt) =>
        (isRepaired(attempt.ending) and attempt.created == c.now
          and c.reported.forall(failed => failed.workflow == attempt.workflow)) implies c.issue != OpenIssue
      | _ => true
    },
  }
}

module quint_net_recovery_boundary {
  import quint_net_recovery_rules.*

  // fraktor-added: the events of one walk. The clock moves by one with each.
  pure val MAX_TIME = 5

  // fraktor-added: one record for the contract.
  type State = { seen: Contract }

  // fraktor-added: the event that a replay plays, with its arguments.
  type Action =
    | Init({ reason: Reason })
    | Finish(Attempt)
    | Reopen
    | MutantCloseAgain

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the event for the replay.
  var lastAction: Action

  // fraktor-added: a job that never failed.
  pure def initialFor(reason: Reason): State = {
    seen: {
      reason: reason, now: 0, event: Idle, listed: Set(), reported: Set(),
      reopened: 0, issue: NoIssue, opened: 0, closed: false,
    },
  }

  // fraktor-added: a new run of a workflow that starts and ends at `time`.
  pure def fresh(workflow: Workflow, time: int, ending: Ending): Attempt =
    { workflow: workflow, created: time, started: time, ending: ending }

  // fraktor-added: whether two attempts belong to one run.
  pure def isSameRun(one: Attempt, other: Attempt): bool =
    one.workflow == other.workflow and one.created == other.created

  // fraktor-added: `runs_after` of the net. A rerun repeats the commit of its run, so the start of a
  // rerun of another run proves nothing.
  pure def runsAfter(green: Attempt, failed: Attempt): bool =
    if (isSameRun(green, failed)) green.started > failed.started else green.created > failed.started

  // fraktor-added: one listed run repairs every failure that this workflow reported.
  pure def isRecovered(c: Contract, workflow: Workflow): bool = {
    val failures = c.reported.filter(attempt => attempt.workflow == workflow)
    failures == Set() or c.listed.exists(green => and {
      green.workflow == workflow, isRepaired(green.ending), green.started > c.reopened,
      failures.forall(failed => runsAfter(green, failed)),
    })
  }

  // fraktor-added: the sweep closes an open issue once every workflow has recovered.
  pure def swept(c: Contract): Contract =
    if (c.issue == OpenIssue and isRecovered(c, Announced) and isRecovered(c, Polled))
      { ...c, issue: ClosedIssue, closed: true }
    else { ...c, closed: false }

  // fraktor-added: a failure goes to the open issue, or opens a new one that nobody has reopened.
  pure def withReport(c: Contract, attempt: Attempt): Contract =
    if (not(isReportable(c.reason, attempt.ending))) c
    else if (c.issue == OpenIssue) { ...c, reported: c.reported.union(Set(attempt)) }
    else { ...c, issue: OpenIssue, opened: c.opened + 1, reported: Set(attempt), reopened: 0 }

  // fraktor-added: GitHub lists the latest attempt of each run.
  pure def withRun(c: Contract, attempt: Attempt): Contract = {
    ...c, now: c.now + 1, event: Ended(attempt),
    listed: c.listed.filter(other => not(isSameRun(other, attempt))).union(Set(attempt)),
  }

  // fraktor-added: follows the issue for one reason.
  action initFor(reason: Reason): bool =
    all { state' = initialFor(reason), lastAction' = Init({ reason: reason }) }

  // fraktor-added: nothing has happened yet.
  action init: bool = {
    nondet reason = Set(Failure, Timeout).oneOf()
    initFor(reason)
  }

  // fraktor-added: a run ends, long after it was created perhaps, and the net reports and sweeps.
  action finish(attempt: Attempt): bool = all {
    state.seen.now < MAX_TIME,
    attempt.created <= attempt.started,
    attempt.started <= state.seen.now + 1,
    state.seen.listed.union(state.seen.reported).forall(other =>
      isSameRun(other, attempt) implies other.started < attempt.started),
    state' = { seen: swept(withReport(withRun(state.seen, attempt), attempt)) },
    lastAction' = Finish(attempt),
  }

  // fraktor-added: a person rejects the green run that closed the issue, and the sweep runs again.
  action reopen: bool = all {
    state.seen.now < MAX_TIME,
    state.seen.issue == ClosedIssue,
    state' = {
      seen: swept({
        ...state.seen, now: state.seen.now + 1, event: Reopening, reopened: state.seen.now + 1, issue: OpenIssue,
      }),
    },
    lastAction' = Reopen,
  }

  // fraktor-added: every ending of a run of either workflow, late ones and reruns included.
  action step: bool = {
    nondet workflow = Set(Announced, Polled).oneOf()
    nondet created = 1.to(MAX_TIME).oneOf()
    nondet started = 1.to(MAX_TIME).oneOf()
    nondet ending = Set(
      Failed, TimedOut, CancelledRun, Passed, PassedInPart, SkippedJob, BrokenPart, PassedInFork
    ).oneOf()
    any {
      finish({ workflow: workflow, created: created, started: started, ending: ending }),
      reopen,
    }
  }

  // fraktor-added: negative control, a sweep that closes a reopened issue for the same green run.
  action mutantCloseAgain: bool = all {
    state.seen.issue == ClosedIssue,
    state' = {
      seen: { ...state.seen, now: state.seen.now + 1, event: Reopening, reopened: state.seen.now + 1, closed: true },
    },
    lastAction' = MutantCloseAgain,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)


  // fraktor-added: a person rejects the green run, and only a later one closes the issue again.
  run reopenedTest = initFor(Failure)
    .then(finish(fresh(Announced, 1, Failed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 2, Passed))).expect(state.seen.closed and invariant)
    .then(reopen).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 4, CancelledRun))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 5, Passed))).expect(state.seen.closed and invariant)

  // fraktor-added: the net finds a timeout of the polled workflow, and a failure is another cause.
  run timeoutTest = initFor(Timeout)
    .then(finish(fresh(Polled, 1, TimedOut))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Polled, 2, CancelledRun))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Polled, 3, Failed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Polled, 4, PassedInPart))).expect(state.seen.closed and invariant)
    .then(finish(fresh(Polled, 5, TimedOut))).expect(state.seen.opened == 2 and invariant)

  // fraktor-added: a green run that ends late and a rerun of an old commit prove nothing.
  run staleTest = initFor(Failure)
    .then(finish(fresh(Polled, 1, SkippedJob))).expect(state.seen.issue == NoIssue and invariant)
    .then(finish(fresh(Announced, 2, Failed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish({ workflow: Announced, created: 1, started: 1, ending: Passed })).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish({ workflow: Announced, created: 1, started: 4, ending: Passed })).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish({ workflow: Announced, created: 2, started: 5, ending: Passed })).expect(state.seen.closed and invariant)

  // fraktor-added: a green run from between two failed attempts proves nothing.
  run failedRerunTest = initFor(Failure)
    .then(finish(fresh(Announced, 1, Failed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Polled, 2, Passed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish({ workflow: Announced, created: 1, started: 3, ending: Failed })).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish({ workflow: Announced, created: 2, started: 2, ending: Passed })).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 5, Passed))).expect(state.seen.closed and invariant)

  // fraktor-added: the issue waits for each workflow that reported to it.
  run twoWorkflowsTest = initFor(Failure)
    .then(finish(fresh(Announced, 1, Failed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Polled, 2, Failed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 3, Passed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Polled, 4, Passed))).expect(state.seen.closed and invariant)

  // fraktor-added: a green run that did not repeat the job proves nothing.
  run notRepairedTest = initFor(Failure)
    .then(finish(fresh(Announced, 1, Failed))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 2, SkippedJob))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 3, BrokenPart))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 4, PassedInFork))).expect(state.seen.issue == OpenIssue and invariant)
    .then(finish(fresh(Announced, 5, PassedInPart))).expect(state.seen.closed and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantCloseAgainTest = initFor(Failure)
    .then(finish(fresh(Announced, 1, Failed))).then(finish(fresh(Announced, 2, Passed)))
    .then(mutantCloseAgain).expect(not(invariant))
}
