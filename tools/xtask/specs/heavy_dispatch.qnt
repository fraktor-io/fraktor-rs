// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Which hourly workflow of main one round of heavy-dispatch.yml starts (#1349, #1558).
//
// A round is decide, dispatch and settle. It reads the newest run of each workflow whose heavy jobs
// ran, and the pull request and merge group runs that wait or run. It starts at most one workflow,
// because CI, Lean Verify and Quint Verify take the same runners as pull requests.
// tools/xtask/workflows-domain/src/heavy/ is the decision, and `xtask heavy-due` reads GitHub for
// it; tools/xtask/xtask/tests/heavy_dispatch_mbt.rs replays this model on that command.
module heavy_dispatch {
  type Outcome = NoRun | Running | Succeeded | Failed
  // The newest run of a workflow whose heavy jobs ran. `minutes` have passed since it started.
  type Last = { outcome: Outcome, sameHead: bool, minutes: int }
  type Load = { queuedPr: int, queuedMq: int, runningPr: int, runningMq: int }
  type Phase = Idle | Decided | Sent
  type State = {
    last: str -> Last,
    // Workflows with a newer cron run whose heavy jobs the gate deferred. It checked nothing.
    deferred: Set[str],
    // The last run of ci.yml came from its daily cron, which also runs the platform jobs.
    daily: bool,
    load: Load,
    phase: Phase,
    // What the round decided to start.
    starts: Set[str],
    // Runs that GitHub accepted and does not list yet.
    unlisted: Set[str],
    // Runs that rounds started since the last observation, listed or not.
    inFlight: int,
    // A round stopped waiting for its run, so the next one may start a second run.
    gaveUp: bool,
  }
  type Action = Init
    | Observe({ ci: Last, lean: Last, quint: Last, deferred: Set[str], daily: bool, load: Load })
    | Decide | Dispatch({ ok: bool }) | Listed | Settle | GiveUp | EndRound

  pure val WORKFLOWS: Set[str] = Set("ci", "lean", "quint")
  pure val INTERVAL: int = 175
  // 12 hours.
  pure val OVERDUE: int = 720
  pure val BUSY: int = 1
  pure val NEVER: Last = { outcome: NoRun, sameHead: false, minutes: 0 }
  // One minute before each limit and at it.
  pure val CASES: Set[Last] = Set(NEVER).union(
    tuples(Set(Running, Succeeded, Failed), Bool, Set(174, 175, 719, 720))
      .map(((outcome, sameHead, minutes)) => { outcome: outcome, sameHead: sameHead, minutes: minutes })
  )
  pure val LOADS: Set[Load] = tuples(0.to(1), 0.to(1), 0.to(3), 0.to(3))
    .map(((queuedPr, queuedMq, runningPr, runningMq)) =>
      { queuedPr: queuedPr, queuedMq: queuedMq, runningPr: runningPr, runningMq: runningMq })
  pure val QUIET: Load = { queuedPr: 0, queuedMq: 0, runningPr: 0, runningMq: 0 }

  pure def isBusy(load: Load): bool =
    load.queuedPr > 0 or load.queuedMq > 0 or load.runningPr + load.runningMq >= BUSY

  // Main moved, the last run failed, or there was none.
  pure def needsCheck(last: Last): bool = and {
    last.outcome != Running,
    not(last.outcome == Succeeded and last.sameHead),
  }

  pure def waited(last: Last, minutes: int): bool = last.outcome == NoRun or last.minutes >= minutes

  pure def mayStart(last: Last, busy: bool): bool =
    needsCheck(last) and waited(last, if (busy) OVERDUE else INTERVAL)

  pure def isBefore(a: Last, b: Last): bool =
    a.outcome == NoRun or (b.outcome != NoRun and a.minutes >= b.minutes)

  pure def decision(last: str -> Last, load: Load): Set[str] = {
    val busy = isBusy(load)
    val ready = WORKFLOWS.filter(w => mayStart(last.get(w), busy))
    val first = ready.filter(w => ready.forall(other => isBefore(last.get(w), last.get(other))))
    if (WORKFLOWS.exists(w => last.get(w).outcome == Running)) Set()
    else if (first.contains("ci")) Set("ci")
    else if (first.contains("lean")) Set("lean")
    else first
  }

  var state: State
  var lastAction: Action

  // The promises about one decision, none of them in the words of `decision`.
  def atMostOneStarts: bool = state.starts.size() <= 1
  def noneBesideARunningOne: bool = state.phase == Decided and state.starts != Set() implies
    WORKFLOWS.forall(w => state.last.get(w).outcome != Running)
  def onlyWhatNeedsACheck: bool = state.phase == Decided implies
    state.starts.forall(w => needsCheck(state.last.get(w)) and waited(state.last.get(w), INTERVAL))
  def pullRequestsGoFirst: bool = state.phase == Decided and isBusy(state.load) implies
    state.starts.forall(w => waited(state.last.get(w), OVERDUE))
  // No load of pull requests holds main back for longer than OVERDUE.
  def overdueStarts: bool = and {
    state.phase == Decided,
    WORKFLOWS.forall(w => state.last.get(w).outcome != Running),
    WORKFLOWS.exists(w => needsCheck(state.last.get(w)) and waited(state.last.get(w), OVERDUE)),
  } implies state.starts != Set()
  def quietStarts: bool = and {
    state.phase == Decided,
    not(isBusy(state.load)),
    WORKFLOWS.forall(w => state.last.get(w).outcome != Running),
    WORKFLOWS.exists(w => needsCheck(state.last.get(w)) and waited(state.last.get(w), INTERVAL)),
  } implies state.starts != Set()
  def longestWaitGoesFirst: bool = state.phase == Decided implies state.starts.forall(w =>
    WORKFLOWS.forall(other => needsCheck(state.last.get(other)) implies or {
      state.last.get(w).outcome == NoRun,
      state.last.get(other).outcome != NoRun and state.last.get(w).minutes >= state.last.get(other).minutes,
    }))
  // Two rounds never have a run each, unless one gave up on a run that GitHub did not list.
  def oneRunAtATime: bool = state.inFlight <= 1 or state.gaveUp

  val safe = and {
    atMostOneStarts, noneBesideARunningOne, onlyWhatNeedsACheck, pullRequestsGoFirst, overdueStarts,
    quietStarts, longestWaitGoesFirst, oneRunAtATime,
  }

  action init = all {
    state' = {
      last: WORKFLOWS.mapBy(_ => NEVER), deferred: Set(), daily: false, load: QUIET, phase: Idle,
      starts: Set(), unlisted: Set(), inFlight: 0, gaveUp: false,
    },
    lastAction' = Init,
  }

  // Time passes between two rounds: runs end, crons fire, main moves, and pull requests come and go.
  action observe(ci: Last, lean: Last, quint: Last, deferred: Set[str], daily: bool, load: Load): bool = all {
    state.phase == Idle,
    state.unlisted == Set(),
    state' = {
      ...state, last: Map("ci" -> ci, "lean" -> lean, "quint" -> quint), deferred: deferred,
      daily: daily, load: load, inFlight: 0, gaveUp: false,
    },
    lastAction' = Observe({ ci: ci, lean: lean, quint: quint, deferred: deferred, daily: daily, load: load }),
  }

  action decideAs(starts: Set[str]): bool = all {
    state' = { ...state, phase: Decided, starts: starts },
    lastAction' = Decide,
  }
  action decide = all { state.phase == Idle, decideAs(decision(state.last, state.load)) }

  // `gh workflow run` can fail. Then no run starts, and the round waits in vain.
  action dispatch(ok: bool): bool = all {
    state.phase == Decided,
    state.starts != Set(),
    state' = {
      ...state, phase: Sent, unlisted: if (ok) state.unlisted.union(state.starts) else state.unlisted,
      inFlight: if (ok) state.inFlight + state.starts.size() else state.inFlight,
    },
    lastAction' = Dispatch({ ok: ok }),
  }

  action list = all {
    state.unlisted != Set(),
    state.phase != Decided,
    state' = {
      ...state, unlisted: Set(),
      last: state.last.keys().mapBy(w =>
        if (w.in(state.unlisted)) { outcome: Running, sameHead: true, minutes: 0 } else state.last.get(w)),
    },
    lastAction' = Listed,
  }

  action endRound(name: Action): bool = all {
    state' = { ...state, phase: Idle, starts: Set() },
    lastAction' = name,
  }
  action settle = all {
    state.phase == Sent,
    state.starts.forall(w => state.last.get(w).outcome == Running),
    endRound(Settle),
  }
  action giveUp = all {
    state.phase == Sent,
    state.starts.exists(w => state.last.get(w).outcome != Running),
    state' = { ...state, phase: Idle, starts: Set(), gaveUp: true },
    lastAction' = GiveUp,
  }
  action finish = all { state.phase == Decided, state.starts == Set(), endRound(EndRound) }

  action step = {
    nondet ci = CASES.oneOf()
    nondet lean = CASES.oneOf()
    nondet quint = CASES.oneOf()
    nondet deferred = WORKFLOWS.powerset().oneOf()
    nondet daily = Bool.oneOf()
    nondet load = LOADS.oneOf()
    nondet ok = Bool.oneOf()
    any {
      observe(ci, lean, quint, deferred, daily, load),
      decide, dispatch(ok), list, settle, giveUp, finish,
    }
  }

  // Random walks that decide on every second step, for the replay.
  action judge = {
    nondet ci = CASES.oneOf()
    nondet lean = CASES.oneOf()
    nondet quint = CASES.oneOf()
    nondet deferred = WORKFLOWS.powerset().oneOf()
    nondet daily = Bool.oneOf()
    nondet load = Set(QUIET, { ...QUIET, runningMq: 1 }, { ...QUIET, queuedMq: 1 }).oneOf()
    if (state.phase == Idle and lastAction != Init and lastAction != EndRound and lastAction != Settle) decide
    else if (state.phase == Idle) observe(ci, lean, quint, deferred, daily, load)
    else if (state.phase == Decided and state.starts == Set()) finish
    else if (state.phase == Decided) dispatch(true)
    else if (state.unlisted != Set()) list
    else settle
  }

  pure def ended(outcome: Outcome, sameHead: bool, minutes: int): Last =
    { outcome: outcome, sameHead: sameHead, minutes: minutes }
  pure val CHECKED: Last = ended(Succeeded, true, 175)
  // Every run is checked but that of ci.yml.
  action onlyCi(ci: Last, deferred: Set[str], daily: bool, load: Load): bool =
    observe(ci, CHECKED, CHECKED, deferred, daily, load)

  // ---- What one round starts ----

  run aFailedHeadRunsAgainTest = init.then(onlyCi(ended(Failed, true, 175), Set(), false, QUIET))
    .then(decide).expect(state.starts == Set("ci") and safe)

  run nothingStartsBeforeTheIntervalTest = init.then(onlyCi(ended(Succeeded, false, 174), Set(), false, QUIET))
    .then(decide).expect(state.starts == Set() and safe)

  run nothingStartsBesideARunningOneTest = init
    .then(observe(ended(Failed, false, 176), ended(Running, false, 180), ended(Succeeded, false, 190), Set(), false, QUIET))
    .then(decide).expect(state.starts == Set() and safe)

  // CI and Quint Verify were both due on 2027-01-01 at 10:35 UTC, and one round started both.
  run theLongestWaitStartsAloneTest = init
    .then(observe(ended(Failed, false, 176), CHECKED, ended(Succeeded, false, 190), Set(), false, QUIET))
    .then(decide).expect(state.starts == Set("quint") and safe)

  // One merge group run in progress is enough to hold main back.
  run mergeGroupsCountTest = init
    .then(onlyCi(ended(Failed, true, 200), Set(), false, { ...QUIET, runningMq: 1 }))
    .then(decide).expect(state.starts == Set() and safe)

  // So is one pull request run.
  run onePullRequestRunCountsTest = init
    .then(onlyCi(ended(Failed, true, 200), Set(), false, { ...QUIET, runningPr: 1 }))
    .then(decide).expect(state.starts == Set() and safe)

  run overdueStartsUnderLoadTest = init
    .then(onlyCi(ended(Failed, false, 719), Set(), false, { ...QUIET, queuedPr: 1, runningPr: 3 }))
    .then(decide).expect(state.starts == Set() and safe)
    .then(finish)
    .then(onlyCi(ended(Failed, false, 720), Set(), false, { ...QUIET, queuedPr: 1, runningPr: 3 }))
    .then(decide).expect(state.starts == Set("ci") and safe)

  // A deferred run ends green on the head of main and has checked nothing.
  run aDeferredRunChecksNothingTest = init
    .then(onlyCi(ended(Succeeded, false, 720), WORKFLOWS, false, { ...QUIET, queuedPr: 1 }))
    .then(decide).expect(state.starts == Set("ci") and safe)

  // On 2026-12-31 the daily run and an hourly run checked the same commit within two minutes.
  run theDailyRunCoversTheSlotTest = init.then(onlyCi(ended(Succeeded, true, 175), Set(), true, QUIET))
    .then(decide).expect(state.starts == Set() and safe)

  // ---- Two rounds ----

  run theNextRoundSeesTheRunTest = init.then(decide).expect(state.starts == Set("ci"))
    .then(dispatch(true)).then(list).then(settle).then(decide).expect(state.starts == Set() and safe)

  // A dispatch of ci.yml that always fails keeps Lean Verify and Quint Verify waiting: ci.yml stays
  // the one that has waited longest. Every such round fails, and their crons do not need it.
  run aFailedDispatchIsTriedAgainTest = init.then(decide).then(dispatch(false)).then(giveUp)
    .then(decide).expect(state.starts == Set("ci") and safe)

  run aLateListingAllowsASecondRunTest = init.then(decide).then(dispatch(true)).then(giveUp)
    .then(decide).then(dispatch(true)).expect(state.inFlight == 2 and state.gaveUp and safe)

  // ---- Broken copies ----

  // Each workflow is decided alone, as before.
  action decideEachAlone = all {
    state.phase == Idle,
    decideAs(WORKFLOWS.filter(w => mayStart(state.last.get(w), isBusy(state.load)))),
  }
  run decidingEachAloneStartsThreeTest = init.then(decideEachAlone).expect(not(atMostOneStarts))

  // Without the shared group a second round decides while the first one waits for its run.
  action decideInsideARound = all { state.phase == Sent, decideAs(decision(state.last, state.load)) }
  run perRunGroupStartsTwoRunsTest = init.then(decide).then(dispatch(true)).then(decideInsideARound)
    .then(dispatch(true)).expect(not(oneRunAtATime))

  action settleUnlisted = all { state.phase == Sent, endRound(Settle) }
  run roundEndsBeforeTheRunIsListedTest = init.then(decide).then(dispatch(true)).then(settleUnlisted)
    .then(decide).then(dispatch(true)).expect(not(oneRunAtATime))
}
