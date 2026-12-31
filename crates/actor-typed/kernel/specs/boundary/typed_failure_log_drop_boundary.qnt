// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a typed failure that is logged, the logger, and the drop of what the behavior
// panicked with (#3944). A supervisor logs the failure and then stops, resumes or restarts the
// behavior. A behavior may also log a failure of its own.
//
// Two things may go wrong beside the failure itself:
// - The logger panics, as a logging filter of the user can. Pekko calls the logger without a
//   `try`, so its exception takes the place of the failure and leaves the supervisor.
// - The value that the behavior panicked with panics as it is dropped. Pekko leaves the exception
//   to the garbage collector, so this must never be seen. The contract below therefore does not
//   even know `drops`.
//
// A supervisor that lets go of the failure while the panic of the logger unwinds would end the
// process with the second panic. So it keeps a handle behind the one that the logger gets, and
// drops that one last, where the panic stays inside. An actor that stops hands its failure
// to the actor that watches it, which lets go of it in the same way after `ChildFailed`.
//
// A failure may be an error with a cause, which has a cause as well, and each of them is a value of
// the user (`EachCausePanics`). The drop of the error as a whole takes them all along: the second
// one would panic while the panic of the first one unwinds. So whoever is the last one to hold such
// a failure lets go of its values one by one, the outer one first. The supervisor has to do it even
// if it logs nothing (`Disabled`), as it is the only one to hold the failure then.
//
// A behavior may also log a failure that it was told of, such as the one of a Classic actor whose
// restart has failed twice (`EachRestartPanics`). Such a failure keeps the ones that led to it
// (`PostRestartException.originalCause`) beside its own cause. So the logger, as the last one to
// hold it, lets go of these one by one as well.
//
// The logger may be done with the failure after all of them. The standard output logger prints the
// `Error` event where it is published. The default logger is an actor: it prints the event when its
// turn comes, and then nobody but the event holds the failure (#3927). So the event lets go of the
// failure itself, where the panic stays inside. The contract knows of `logger` only
// whether it hears of the failure.
//
// Rust-specific abnormal transitions checked for this model (#2254):
// - in-flight: the default logger still has the event when the supervisor is done (`DefaultActor`).
//   A restart that fails at `setup` or at `PreRestart` has the failure before it still at hand, so
//   up to three failures are let go in one unwind (`raisedAt`), each of up to three values.
// - un-run `Drop`: every failure is dropped once (`everyFailureGoesOnce`), also behind a panic.
// - re-entry: the logger gets no way back into the supervisor.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:100-121, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:166-182, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:298-361, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-423, actor/src/main/scala/org/apache/pekko/event/Logging.scala:1155-1160, actor/src/main/scala/org/apache/pekko/actor/Actor.scala:247-252
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:399-408, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:518-532, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:785-835, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:840-853
// Differences: a failure may panic as it is dropped, which the garbage collector never does.
module typed_failure_log_drop_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:166-182
  // Where the failure is logged:
  // - `Resumes`, `Stops`: `ResumeSupervisor` and `StopSupervisor`.
  // - `Restarts`: a restart after a message (`:353,357-361`).
  // - `GivesUp`: a backoff that may restart no more (`:342-344`).
  // - `FirstStart`: the first `setup` fails (`:298-315`).
  // - `LaterStart`: the `setup` after a restart fails (`:418`).
  // - `PreRestart`: the behavior fails at the signal (`:348-351`).
  // - `PreRestartOfStart`: the same for a `setup` that fails in an unstash (`:418-422`).
  // - `LogsItself`: the behavior logs a failure, and no supervisor takes part.
  type Site =
    | Resumes
    | Stops
    | Restarts
    | GivesUp
    | FirstStart
    | LaterStart
    | PreRestart
    | PreRestartOfStart
    | LogsItself

  // fraktor-added: the life of the actor as the actor that watches it sees it.
  type Life = NotStarted | Running | Stopped

  // fraktor-added: what is seen outside. `isHeard` tells whether the logger hears of the failure at
  // `site`, and `values` counts the values of each failure. `starts` counts the runs of `setup`,
  // `raised` and `dropped` the values of all failures, `logged` the failures at `site` that reached
  // the log, and `loggerFailures` the errors that tell of the panic of the logger.
  type Contract = {
    site: Site,
    isHeard: bool,
    loggerPanics: bool,
    values: int,
    hasFailed: bool,
    life: Life,
    starts: int,
    raised: int,
    dropped: int,
    logged: int,
    loggerFailures: int,
    othersRun: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-423
  pure def startsBefore(site: Site): int = if (Set(LaterStart, PreRestartOfStart).contains(site)) 2 else 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:357-394
  pure def startsAgain(site: Site): bool =
    Set(Restarts, FirstStart, LaterStart, PreRestart, PreRestartOfStart).contains(site)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-182
  pure def goesOn(site: Site): bool = startsAgain(site) or Set(Resumes, LogsItself).contains(site)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-355
  // The failure at `site` and the ones that led to it.
  pure def raisedAt(site: Site): int =
    if (site == PreRestartOfStart) 3 else if (Set(LaterStart, PreRestart).contains(site)) 2 else 1

  // fraktor-added: every value of every failure is dropped once, whatever its drop does.
  pure def everyFailureGoesOnce(c: Contract): bool = and {
    c.dropped == c.raised,
    c.raised == (if (c.hasFailed) raisedAt(c.site) * c.values else 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:103-121
  // The logger panics as it hears of the failure.
  pure def loggerFails(c: Contract): bool = c.isHeard and c.loggerPanics

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:103-121
  // No `try` surrounds the logger, so its panic fails the actor.
  pure def loggerPanicFailsActor(c: Contract): bool = and {
    c.logged == (if (c.hasFailed and c.isHeard and not(c.loggerPanics)) 1 else 0),
    c.loggerFailures == (if (c.hasFailed and loggerFails(c)) 1 else 0),
    (c.hasFailed and loggerFails(c)) implies c.life == Stopped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:166-182
  pure def supervisorDecides(c: Contract): bool = and {
    (c.hasFailed and not(loggerFails(c))) implies c.life == (if (goesOn(c.site)) Running else Stopped),
    c.hasFailed implies
      c.starts == startsBefore(c.site) + (if (startsAgain(c.site) and not(loggerFails(c))) 1 else 0),
  }

  // fraktor-added: no failure of one actor ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyFailureGoesOnce(c),
    loggerPanicFailsActor(c),
    supervisorDecides(c),
    systemGoesOn(c),
  }
}

module typed_failure_log_drop_boundary {
  import typed_failure_log_drop_rules.*

  // fraktor-added: every place where a failure is logged.
  pure val SITES: Set[Site] =
    Set(Resumes, Stops, Restarts, GivesUp, FirstStart, LaterStart, PreRestart, PreRestartOfStart, LogsItself)

  // fraktor-added: the places where a message makes the behavior fail.
  pure val SITES_OF_MESSAGES: Set[Site] = SITES.exclude(Set(FirstStart))

  // fraktor-added: every logger.
  pure val LOGGERS: Set[Logger] = Set(StandardOut, DefaultActor, Disabled)

  // fraktor-added: the loggers that hear of every failure.
  pure val LOGGERS_THAT_HEAR: Set[Logger] = Set(StandardOut, DefaultActor)

  // fraktor-added: everything that the drop of a failure does.
  pure val DROPS: Set[Drops] = Set(Quiet, Panics, EachCausePanics, EachRestartPanics)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1155-1160
  // The logger of the system: the standard output one, or the default one, which is an actor. With
  // `Disabled` it is the standard output one, and the strategy of the supervisor has logging
  // disabled (`Supervision.scala:104`).
  type Logger = StandardOut | DefaultActor | Disabled

  // fraktor-added: what the drop of a failure does: nothing, or it panics, or the failure is made of
  // three values and the drop of each panics. `EachCausePanics` is an error with a cause that has a
  // cause as well. `EachRestartPanics` is the failure of a Classic actor that failed, and then failed
  // at each of its next two restarts.
  type Drops = Quiet | Panics | EachCausePanics | EachRestartPanics

  // fraktor-added: the actor with what goes wrong beside its failure, and what is seen of it.
  type State = {
    site: Site,
    logger: Logger,
    loggerPanics: bool,
    drops: Drops,
    hasFailed: bool,
    life: Life,
    starts: int,
    raised: int,
    dropped: int,
    logged: int,
    loggerFailures: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: a system without the actor. `site` and `logger` stand for nothing until it starts.
  pure val initial: State = {
    site: Resumes,
    logger: StandardOut,
    loggerPanics: false,
    drops: Quiet,
    hasFailed: false,
    life: NotStarted,
    starts: 0,
    raised: 0,
    dropped: 0,
    logged: 0,
    loggerFailures: 0,
    othersRun: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:103-121
  // The strategy has no say in a failure at `PreRestart` (`:348-351`), nor in one that the behavior
  // logs.
  pure def hears(logger: Logger, site: Site): bool =
    logger != Disabled or Set(PreRestart, PreRestartOfStart, LogsItself).contains(site)

  // fraktor-added: the values that a failure is made of.
  pure def valuesOf(drops: Drops): int = if (Set(EachCausePanics, EachRestartPanics).contains(drops)) 3 else 1

  // fraktor-added: the ones of `sites` where a failure may be of the kind `drops`. A typed behavior
  // fails with an error, which is no failed restart. It may log one all the same.
  pure def sitesOf(drops: Drops, sites: Set[Site]): Set[Site] =
    if (drops == EachRestartPanics) sites.intersect(Set(LogsItself)) else sites

  // fraktor-added: projects the state into the boundary contract, without `logger` and `drops`.
  pure def view(s: State): Contract = {
    site: s.site,
    isHeard: hears(s.logger, s.site),
    loggerPanics: s.loggerPanics,
    values: valuesOf(s.drops),
    hasFailed: s.hasFailed,
    life: s.life,
    starts: s.starts,
    raised: s.raised,
    dropped: s.dropped,
    logged: s.logged,
    loggerFailures: s.loggerFailures,
    othersRun: s.othersRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:103-121
  // The logger panics: nothing behind the call runs, and the failures at hand are let go.
  pure def loggerFailed(s: State): State = {
    ...s,
    hasFailed: true,
    life: Stopped,
    starts: startsBefore(s.site),
    raised: raisedAt(s.site) * valuesOf(s.drops),
    dropped: raisedAt(s.site) * valuesOf(s.drops),
    loggerFailures: 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:357-394
  // The failure is logged if the logger hears of it, and the supervisor does what it is for.
  pure def handled(s: State): State = {
    ...s,
    hasFailed: true,
    life: if (goesOn(s.site)) Running else Stopped,
    starts: startsBefore(s.site) + (if (startsAgain(s.site)) 1 else 0),
    raised: raisedAt(s.site) * valuesOf(s.drops),
    dropped: raisedAt(s.site) * valuesOf(s.drops),
    logged: if (hears(s.logger, s.site)) 1 else 0,
  }

  // fraktor-added: the failure at the site of the actor.
  pure def failed(s: State): State =
    if (s.loggerPanics and hears(s.logger, s.site)) loggerFailed(s) else handled(s)

  // fraktor-added: the running actor has not failed yet, and a message makes it fail.
  pure def awaitsMessage(s: State): bool = s.life == Running and not(s.hasFailed)

  // fraktor-added: no actor has started.
  action init: bool = state' = initial

  // fraktor-added: the actor starts in a system with `systemLogger`, and fails at once when its
  // first `setup` is the site.
  action spawnAs(actorSite: Site, systemLogger: Logger, withLoggerPanic: bool, withDrops: Drops): bool = {
    val started = {
      ...initial,
      site: actorSite,
      logger: systemLogger,
      loggerPanics: withLoggerPanic,
      drops: withDrops,
      life: Running,
      starts: 1,
    }
    all {
      state.life == NotStarted,
      state' = if (actorSite == FirstStart) failed(started) else started,
    }
  }

  // fraktor-added: an actor of one of `sites` starts, with one of `loggers` and of the given faults.
  action spawnWith(sites: Set[Site], loggers: Set[Logger], panics: Set[bool], kinds: Set[Drops]): bool = {
    nondet drops = kinds.oneOf()
    nondet site = sitesOf(drops, sites).oneOf()
    nondet logger = loggers.oneOf()
    nondet loggerPanics = panics.oneOf()
    spawnAs(site, logger, loggerPanics, drops)
  }

  // fraktor-added: any actor starts, with any logger and any fault.
  action spawn: bool = spawnWith(SITES, LOGGERS, Set(false, true), DROPS)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-355
  action failAtMessage: bool = all {
    awaitsMessage(state),
    state' = failed(state),
  }

  // fraktor-added: stutters once the actor has failed.
  action rest: bool = all {
    state.hasFailed,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { spawn, failAtMessage, rest }

  // fraktor-added: negative control, the failure panics while the panic of the logger unwinds, and
  // the process ends (#3944).
  action mutantBothPanicsAbort: bool = all {
    awaitsMessage(state),
    state.loggerPanics and hears(state.logger, state.site) and state.drops != Quiet,
    state' = { ...failed(state), othersRun: false },
  }

  // fraktor-added: negative control, the drop of one failure unwinds past another one, and the
  // process ends although the logger works.
  action mutantTwoFailuresAbort: bool = all {
    awaitsMessage(state),
    state.drops != Quiet and not(state.loggerPanics),
    raisedAt(state.site) > 1,
    state' = { ...failed(state), othersRun: false },
  }

  // fraktor-added: negative control, the drop of a failure that was handled fails the actor.
  action mutantDropFailsActor: bool = all {
    awaitsMessage(state),
    state.drops != Quiet and not(state.loggerPanics),
    goesOn(state.site),
    state' = { ...failed(state), life: Stopped },
  }

  // fraktor-added: negative control, the panic of the logger is swallowed and the actor goes on.
  action mutantLoggerPanicIsSwallowed: bool = all {
    awaitsMessage(state),
    state.loggerPanics and hears(state.logger, state.site),
    goesOn(state.site),
    state' = { ...failed(state), life: Running, loggerFailures: 0 },
  }

  // fraktor-added: negative control, a value whose drop panics is leaked instead.
  action mutantFailureLeaks: bool = all {
    awaitsMessage(state),
    state.drops != Quiet,
    state' = { ...failed(state), dropped: failed(state).dropped - 1 },
  }

  // fraktor-added: negative control, the default logger drops the last handle of the failure with
  // the event it has printed, and that panic ends the system (#3927).
  action mutantLoggerActorEndsSystem: bool = all {
    awaitsMessage(state),
    state.logger == DefaultActor,
    state.drops != Quiet and not(state.loggerPanics),
    state' = { ...failed(state), othersRun: false },
  }

  // fraktor-added: negative control, the last owner of an error with causes drops it as a whole, so
  // the drop of one value unwinds past the next one, and the process ends.
  action mutantFailureGoesAsAWhole: bool = all {
    awaitsMessage(state),
    state.drops == EachCausePanics,
    state' = { ...failed(state), othersRun: false },
  }

  // fraktor-added: negative control, the last owner of the failure of a failed restart drops the
  // chain of the restarts as a whole, and the process ends in the same way.
  action mutantRestartsGoAsAWhole: bool = all {
    awaitsMessage(state),
    state.drops == EachRestartPanics,
    state' = { ...failed(state), othersRun: false },
  }

  // fraktor-added: walks with both faults that take `mutantBothPanicsAbort`.
  action mutantStepBothPanicsAbort: bool =
    any { spawnWith(SITES_OF_MESSAGES, LOGGERS_THAT_HEAR, Set(true), Set(Panics)), mutantBothPanicsAbort, rest }

  // fraktor-added: walks with more than one failure that take `mutantTwoFailuresAbort`.
  action mutantStepTwoFailuresAbort: bool =
    any { spawnWith(Set(LaterStart, PreRestart, PreRestartOfStart), LOGGERS, Set(false), Set(Panics)), mutantTwoFailuresAbort, rest }

  // fraktor-added: walks of an actor that goes on that take `mutantDropFailsActor`.
  action mutantStepDropFailsActor: bool =
    any { spawnWith(Set(Resumes, Restarts, LogsItself), LOGGERS, Set(false), Set(Panics)), mutantDropFailsActor, rest }

  // fraktor-added: walks with a logger that panics that take `mutantLoggerPanicIsSwallowed`.
  action mutantStepLoggerPanicIsSwallowed: bool =
    any { spawnWith(Set(Resumes, Restarts, LogsItself), LOGGERS_THAT_HEAR, Set(true), Set(Panics)), mutantLoggerPanicIsSwallowed, rest }

  // fraktor-added: walks of any actor that take `mutantFailureLeaks`.
  action mutantStepFailureLeaks: bool =
    any { spawnWith(SITES_OF_MESSAGES, LOGGERS, Set(false, true), Set(Panics)), mutantFailureLeaks, rest }

  // fraktor-added: walks with the default logger that take `mutantLoggerActorEndsSystem`.
  action mutantStepLoggerActorEndsSystem: bool =
    any { spawnWith(SITES_OF_MESSAGES, Set(DefaultActor), Set(false), Set(Panics)), mutantLoggerActorEndsSystem, rest }

  // fraktor-added: walks of an error with causes that take `mutantFailureGoesAsAWhole`.
  action mutantStepFailureGoesAsAWhole: bool =
    any { spawnWith(SITES_OF_MESSAGES, LOGGERS, Set(false, true), Set(EachCausePanics)), mutantFailureGoesAsAWhole, rest }

  // fraktor-added: walks of the failure of a failed restart that take `mutantRestartsGoAsAWhole`.
  action mutantStepRestartsGoAsAWhole: bool =
    any { spawnWith(Set(LogsItself), LOGGERS, Set(false, true), Set(EachRestartPanics)), mutantRestartsGoAsAWhole, rest }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    (state.life == NotStarted) implies state == initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:840-853
  run resumedActorGoesOnTest = init
    .then(spawnAs(Resumes, StandardOut, false, Panics))
    .then(failAtMessage)
    .expect(state.life == Running and state.starts == 1 and state.logged == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:399-408
  run stoppedActorIsLoggedTest = init
    .then(spawnAs(Stops, StandardOut, false, Panics))
    .then(failAtMessage)
    .expect(state.life == Stopped and state.logged == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:518-532
  run restartedActorStartsAgainTest = init
    .then(spawnAs(Restarts, StandardOut, false, Panics))
    .then(failAtMessage)
    .expect(state.life == Running and state.starts == 2 and state.logged == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:785-835
  run laterStartDropsBothFailuresTest = init
    .then(spawnAs(LaterStart, StandardOut, false, Panics))
    .then(failAtMessage)
    .expect(state.life == Running and state.starts == 3 and state.dropped == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:103-121
  // The drop of the failure changes nothing about the end that the panic of the logger brings.
  run loggerPanicStopsActorTest = init
    .then(spawnAs(PreRestartOfStart, StandardOut, true, Panics))
    .then(failAtMessage)
    .expect(state.life == Stopped and state.starts == 2 and state.dropped == 3)
    .expect(state.loggerFailures == 1 and state.logged == 0 and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:298-315
  run firstStartFailsAtOnceTest = init
    .then(spawnAs(FirstStart, StandardOut, false, Panics))
    .expect(state.hasFailed and state.life == Running and state.starts == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1155-1160
  // The actor goes on, and the default logger drops the failure once it has printed it.
  run defaultLoggerDropsTheFailureTest = init
    .then(spawnAs(Resumes, DefaultActor, false, Panics))
    .then(failAtMessage)
    .expect(state.life == Running and state.logged == 1 and state.dropped == 1)
    .expect(state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:103-121
  // The strategy has logging disabled, so the supervisor alone lets go of every value.
  run silentSupervisorDropsEachCauseTest = init
    .then(spawnAs(Resumes, Disabled, true, EachCausePanics))
    .then(failAtMessage)
    .expect(state.life == Running and state.logged == 0 and state.loggerFailures == 0)
    .expect(state.raised == 3 and state.dropped == 3 and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:348-351
  // A failure at `PreRestart` is logged although the strategy has logging disabled.
  run preRestartIsLoggedAnywayTest = init
    .then(spawnAs(PreRestart, Disabled, false, EachCausePanics))
    .then(failAtMessage)
    .expect(state.life == Running and state.logged == 1 and state.dropped == 6 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:247-252
  // The behavior logs the failure of a failed restart, with the values of the ones that led to it.
  run loggedRestartsGoOneByOneTest = init
    .then(spawnAs(LogsItself, StandardOut, false, EachRestartPanics))
    .then(failAtMessage)
    .expect(state.life == Running and state.logged == 1 and state.raised == 3 and state.dropped == 3)
    .expect(state.othersRun and invariant)

  // fraktor-added: negative control breaks `systemGoesOn`.
  run mutantBothPanicsAbortTest = init
    .then(spawnAs(Resumes, StandardOut, true, Panics))
    .then(mutantBothPanicsAbort)
    .expect(not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` with a logger that works.
  run mutantTwoFailuresAbortTest = init
    .then(spawnAs(PreRestart, StandardOut, false, Panics))
    .then(mutantTwoFailuresAbort)
    .expect(not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` with the default logger.
  run mutantLoggerActorEndsSystemTest = init
    .then(spawnAs(Resumes, DefaultActor, false, Panics))
    .then(mutantLoggerActorEndsSystem)
    .expect(not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` with an error that has causes.
  run mutantFailureGoesAsAWholeTest = init
    .then(spawnAs(Resumes, Disabled, false, EachCausePanics))
    .then(mutantFailureGoesAsAWhole)
    .expect(not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` with a failed restart.
  run mutantRestartsGoAsAWholeTest = init
    .then(spawnAs(LogsItself, StandardOut, false, EachRestartPanics))
    .then(mutantRestartsGoAsAWhole)
    .expect(not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `supervisorDecides`.
  run mutantDropFailsActorTest = init
    .then(spawnAs(Restarts, StandardOut, false, Panics))
    .then(mutantDropFailsActor)
    .expect(not(supervisorDecides(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `loggerPanicFailsActor`.
  run mutantLoggerPanicIsSwallowedTest = init
    .then(spawnAs(Resumes, StandardOut, true, Panics))
    .then(mutantLoggerPanicIsSwallowed)
    .expect(not(loggerPanicFailsActor(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyFailureGoesOnce`.
  run mutantFailureLeaksTest = init
    .then(spawnAs(Stops, StandardOut, false, Panics))
    .then(mutantFailureLeaks)
    .expect(not(everyFailureGoesOnce(view(state))) and not(invariant))
}
