// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Models the observable debug.lifecycle logging of one live watcher/watchee
// pair and of one parent that starts children.
// Watch and unwatch drive a system to idle. Their log delta belongs to
// the watchee, as in Pekko dungeon/DeathWatch.scala:184–209 and
// SharedTables::{add_watcher,rem_watcher,register_target_side_now,remove_target_side_now}.
// System-message dispatch, stopped cells, and cross-system routing are in
// death_watch.qnt.
// A child's init puts Create on its own queue and Supervise on its parent's
// (Pekko dungeon/Dispatch.scala init). The parent logs `started` at the end of
// its Create (ActorCell.scala:661-675) and `now supervising` when it handles
// the Supervise, unless it has begun to stop (ActorCell.scala:712-719).

module death_watch_debug {
  type DebugEvent = Quiet | Registered | Removed
  type Mode = Complete | MissingLogs

  type Registration = {
    debug: bool,
    wasWatching: bool,
    watching: bool,
    emitted: DebugEvent,
    mode: Mode,
  }

  var registration: Registration

  type ParentLine = Started | NowSupervising | Restarting | Restarted | Stopping | Stopped
  type SupervisionMode = Supervised | NoSupervise | LogWhileStopping | MissingLifecycleLog

  type Supervision = {
    debug: bool,
    mode: SupervisionMode,
    parentStarted: bool,
    parentStopping: bool,
    parentStopped: bool,
    hasChild: bool,
    startedInStep: bool,
    supervisedInStep: bool,
    restartedInStep: bool,
    stoppedInStep: bool,
    stoppedWithChildInStep: bool,
    // Supervise messages on the parent's system queue (each step queues at most one).
    queued: int,
    // The parent's lines of the step, in order.
    emitted: List[ParentLine],
  }

  var supervision: Supervision

  pure def initially(debug: bool, mode: Mode): Registration = {
    debug: debug,
    wasWatching: false,
    watching: false,
    emitted: Quiet,
    mode: mode,
  }

  pure def unsupervised(debug: bool, mode: SupervisionMode): Supervision = {
    debug: debug,
    mode: mode,
    parentStarted: false,
    parentStopping: false,
    parentStopped: false,
    hasChild: false,
    startedInStep: false,
    supervisedInStep: false,
    restartedInStep: false,
    stoppedInStep: false,
    stoppedWithChildInStep: false,
    queued: 0,
    emitted: [],
  }

  action initWith(debug: bool, mode: Mode): bool = all {
    registration' = initially(debug, mode),
    supervision' = unsupervised(debug, Supervised),
  }
  action initEnabled = initWith(true, Complete)
  action initDisabled = initWith(false, Complete)
  action initMissingLogs = initWith(true, MissingLogs)

  action initSupervisionWith(debug: bool, mode: SupervisionMode): bool = all {
    registration' = initially(debug, Complete),
    supervision' = unsupervised(debug, mode),
  }
  action initSupervision = initSupervisionWith(true, Supervised)
  action initSupervisionDisabled = initSupervisionWith(false, Supervised)
  action initNoSupervise = initSupervisionWith(true, NoSupervise)
  action initLogWhileStopping = initSupervisionWith(true, LogWhileStopping)
  action initMissingLifecycleLog = initSupervisionWith(true, MissingLifecycleLog)

  action init = any { initEnabled, initDisabled }

  pure def change(state: Registration, watching: bool): Registration = {
    val emitted =
      if (not(state.debug) or state.mode == MissingLogs or state.watching == watching) Quiet
      else if (watching) Registered
      else Removed
    { ...state, wasWatching: state.watching, watching: watching, emitted: emitted }
  }

  pure def clearStepFlags(state: Supervision): Supervision = {
    ...state,
    startedInStep: false,
    supervisedInStep: false,
    restartedInStep: false,
    stoppedInStep: false,
    stoppedWithChildInStep: false,
    emitted: [],
  }

  action addWatch = all { registration' = change(registration, true), supervision' = clearStepFlags(supervision) }
  action removeWatch = all { registration' = change(registration, false), supervision' = clearStepFlags(supervision) }

  // The parent handles its queued Supervise messages, one line each.
  pure def supervise(state: Supervision): List[ParentLine] =
    if (not(state.debug) or state.mode == NoSupervise) []
    else if (state.parentStopping and state.mode != LogWhileStopping) []
    else if (state.queued > 0) [NowSupervising]
    else []

  // The parent's Create runs preStart, which starts one child, and the system
  // drives to idle: `started` comes first, then the parent's Supervise turn.
  action startParentWithChild = all {
    not(supervision.parentStarted),
    val base = clearStepFlags(supervision)
    val created = { ...base, parentStarted: true, hasChild: true, startedInStep: true, supervisedInStep: true, queued: 1 }
    val started = if (supervision.debug and supervision.mode != MissingLifecycleLog) [Started] else []
    supervision' = { ...created, queued: 0, emitted: started.concat(supervise(created)) },
    registration' = registration,
  }

  // The running parent starts a child from a message, and the system drives to idle.
  action spawnFromMessage = all {
    supervision.parentStarted,
    not(supervision.parentStopping),
    not(supervision.parentStopped),
    val base = clearStepFlags(supervision)
    val spawned = { ...base, hasChild: true, supervisedInStep: true, queued: 1 }
    supervision' = { ...spawned, queued: 0, emitted: supervise(spawned) },
    registration' = registration,
  }

  // The running parent stops itself and then starts a child in the same
  // message: Terminate is ahead of the Supervise on its system queue, and the
  // newly created child makes the parent wait for children before finishing
  // its stop (`stopping` then `stopped`), without logging `now supervising`.
  action stopThenSpawn = all {
    supervision.parentStarted,
    not(supervision.parentStopping),
    not(supervision.parentStopped),
    val base = clearStepFlags(supervision)
    val stopLines = if (supervision.debug and supervision.mode != MissingLifecycleLog) [Stopping, Stopped] else []
    val spawned = {
      ...base,
      parentStopping: true,
      parentStopped: true,
      hasChild: false,
      stoppedInStep: true,
      stoppedWithChildInStep: true,
      queued: 1,
    }
    supervision' = { ...spawned, queued: 0, emitted: stopLines.concat(supervise(spawned)) },
    registration' = registration,
  }

  // FaultHandling.scala:99,290: debug.lifecycle logs restarting then restarted on restart;
  // default preRestart stops existing children.
  action restartParent = all {
    supervision.parentStarted,
    not(supervision.parentStopping),
    not(supervision.parentStopped),
    val base = clearStepFlags(supervision)
    val lines = if (supervision.debug and supervision.mode != MissingLifecycleLog) [Restarting, Restarted] else []
    supervision' = { ...base, hasChild: false, restartedInStep: true, emitted: lines },
    registration' = registration,
  }

  // FaultHandling.scala:200-211,270-271: debug.lifecycle logs stopping then stopped when
  // waiting for children, or only stopped when no child is alive.
  action finishStopParent = all {
    supervision.parentStarted,
    not(supervision.parentStopped),
    val base = clearStepFlags(supervision)
    val withChild = supervision.hasChild
    val expected = if (withChild) [Stopping, Stopped] else [Stopped]
    val lines = if (supervision.debug and supervision.mode != MissingLifecycleLog) expected else []
    supervision' = {
      ...base,
      parentStopping: true,
      parentStopped: true,
      hasChild: false,
      stoppedInStep: true,
      stoppedWithChildInStep: withChild,
      emitted: lines,
    },
    registration' = registration,
  }

  action step = any {
    addWatch, removeWatch, startParentWithChild, spawnFromMessage, stopThenSpawn,
    restartParent, finishStopParent,
  }

  // A parent logs taking a child iff lifecycle logging is on and it supervised
  // while live, only after its own `started`, and never once it has begun to stop.
  // Restart and stop transitions emit their lifecycle lines iff lifecycle logging is on.
  val supervisionInvariant = all {
    (supervision.debug and supervision.supervisedInStep) ==
      supervision.emitted.indices().exists(i => supervision.emitted[i] == NowSupervising),
    (supervision.debug and supervision.startedInStep) ==
      supervision.emitted.indices().exists(i => supervision.emitted[i] == Started),
    (supervision.debug and supervision.restartedInStep) ==
      (supervision.emitted == [Restarting, Restarted]),
    (supervision.debug and supervision.stoppedInStep) ==
      (supervision.emitted == (if (supervision.stoppedWithChildInStep) [Stopping, Stopped] else [Stopped])),
    supervision.emitted.indices().forall(i =>
      supervision.emitted[i] == NowSupervising implies all {
        supervision.debug,
        supervision.parentStarted,
        not(supervision.parentStopping),
        supervision.emitted.indices().forall(j => supervision.emitted[j] == Started implies j < i),
      }
    ),
  }

  val invariant = all {
    (registration.emitted == Registered) ==
      (registration.debug and not(registration.wasWatching) and registration.watching),
    (registration.emitted == Removed) ==
      (registration.debug and registration.wasWatching and not(registration.watching)),
    supervisionInvariant,
  }

  val addWatchWitness = registration.emitted == Registered
  val removeWatchWitness = registration.emitted == Removed
  val superviseWitness = supervision.emitted.indices().exists(i => supervision.emitted[i] == NowSupervising)

  run registrationChangesTest =
    initEnabled
      .then(addWatch).expect(registration.emitted == Registered)
      .then(addWatch).expect(registration.emitted == Quiet)
      .then(removeWatch).expect(registration.emitted == Removed)
      .then(removeWatch).expect(registration.emitted == Quiet)
      .then(addWatch).expect(registration.emitted == Registered)

  run lifecycleDisabledTest =
    initDisabled
      .then(addWatch).expect(registration.watching and registration.emitted == Quiet)
      .then(removeWatch).expect(not(registration.watching) and registration.emitted == Quiet)

  run missingLogsTest =
    initMissingLogs
      .then(addWatch).expect(not(invariant))
      .then(removeWatch).expect(not(invariant))

  run supervisionOrderTest =
    initSupervision
      .then(startParentWithChild).expect(supervision.emitted == [Started, NowSupervising])
      .then(spawnFromMessage).expect(supervision.emitted == [NowSupervising])
      .then(stopThenSpawn).expect(supervision.emitted == [Stopping, Stopped] and invariant)

  run supervisionDisabledTest =
    initSupervisionDisabled
      .then(startParentWithChild).expect(supervision.emitted == [])
      .then(spawnFromMessage).expect(supervision.emitted == [])

  run noSuperviseTest =
    initNoSupervise
      .then(startParentWithChild).expect(not(superviseWitness) and not(supervisionInvariant) and not(invariant))
      .then(spawnFromMessage).expect(not(superviseWitness) and not(supervisionInvariant) and not(invariant))

  run logWhileStoppingTest =
    initLogWhileStopping
      .then(startParentWithChild).expect(supervisionInvariant and invariant)
      .then(stopThenSpawn).expect(not(supervisionInvariant) and not(invariant))

  run lifecycleRestartAndStopTest =
    initSupervision
      .then(startParentWithChild).expect(supervision.emitted == [Started, NowSupervising] and invariant)
      .then(restartParent).expect(supervision.emitted == [Restarting, Restarted] and invariant)
      .then(spawnFromMessage).expect(supervision.emitted == [NowSupervising] and invariant)
      .then(finishStopParent).expect(supervision.emitted == [Stopping, Stopped] and invariant)

  run lifecycleStopWithoutChildTest =
    initSupervision
      .then(startParentWithChild).expect(supervision.emitted == [Started, NowSupervising] and invariant)
      .then(restartParent).expect(supervision.emitted == [Restarting, Restarted] and invariant)
      .then(finishStopParent).expect(supervision.emitted == [Stopped] and invariant)

  run missingLifecycleLogTest =
    initMissingLifecycleLog
      .then(startParentWithChild).expect(not(supervisionInvariant) and not(invariant))
      .then(restartParent).expect(supervision.emitted == [] and not(supervisionInvariant) and not(invariant))
      .then(finishStopParent).expect(supervision.emitted == [] and not(supervisionInvariant) and not(invariant))
}
