// spec-kind: interface
module listener_lifecycle {
  type Lifecycle = {
    unlimited: bool,
    starts: int,
    replacementRunning: bool,
    pendingStop: int,
    limitLogs: int,
    subscriberStopped: bool,
    infoSubscribed: bool,
    sawInfo: bool,
    cycleDetected: bool,
  }
  type LifecycleAction = Dormant | StartUnlimited | StartCounted | StopSubscriber | SubscribeInfo
    | SendToStoppedSubscriber | ReachLimit | ReplaceListener | DrainStop

  var lifecycle: Lifecycle
  var lifecycleAction: LifecycleAction

  action updateLifecycle(state: Lifecycle, label: LifecycleAction): bool = all {
    lifecycle' = state,
    lifecycleAction' = label,
  }

  pure val dormant = {
    unlimited: false, starts: 0, replacementRunning: false, pendingStop: 0, limitLogs: 0,
    subscriberStopped: false, infoSubscribed: false, sawInfo: false, cycleDetected: false,
  }

  action initDormant = updateLifecycle(dormant, Dormant)
  action keepLifecycle = updateLifecycle(lifecycle, lifecycleAction)

  action startLifecycle(unlimited: bool, label: LifecycleAction): bool =
    updateLifecycle({ ...dormant, unlimited: unlimited, starts: 1 }, label)

  action startUnlimited = startLifecycle(true, StartUnlimited)
  action startCounted = startLifecycle(false, StartCounted)

  action stopSubscriber = all {
    lifecycle.unlimited,
    not(lifecycle.subscriberStopped),
    updateLifecycle({ ...lifecycle, subscriberStopped: true }, StopSubscriber),
  }

  action subscribeInfo = all {
    lifecycle.unlimited,
    lifecycle.subscriberStopped,
    not(lifecycle.infoSubscribed),
    not(lifecycle.sawInfo),
    updateLifecycle({ ...lifecycle, infoSubscribed: true }, SubscribeInfo),
  }

  // A failed Info delivery can feed the listener again until the unsubscriber runs.
  pure def afterSend(s: Lifecycle, unsubscriberRuns: bool): Lifecycle = {
    ...s, sawInfo: true, infoSubscribed: not(unsubscriberRuns), cycleDetected: not(unsubscriberRuns),
  }

  action sendToStoppedSubscriber = all {
    lifecycle.unlimited and lifecycle.subscriberStopped and lifecycle.infoSubscribed,
    updateLifecycle(afterSend(lifecycle, true), SendToStoppedSubscriber),
  }

  // Negative control (#457): unsubscriber fails to remove the stopped Info subscriber.
  action sendToStoppedSubscriberBugCycle = all {
    lifecycle.unlimited and lifecycle.subscriberStopped and lifecycle.infoSubscribed,
    updateLifecycle(afterSend(lifecycle, false), SendToStoppedSubscriber),
  }

  action reachLimit = all {
    not(lifecycle.unlimited) and lifecycle.starts == 1 and lifecycle.pendingStop == 0 and lifecycle.limitLogs == 0,
    updateLifecycle({ ...lifecycle, pendingStop: 1, limitLogs: 1, sawInfo: true }, ReachLimit),
  }

  action replaceListener = all {
    lifecycle.starts == 1 and lifecycle.pendingStop == 1,
    updateLifecycle({ ...lifecycle, starts: 2, replacementRunning: true }, ReplaceListener),
  }

  action drainStop = all {
    lifecycle.pendingStop > 0,
    val stopsCurrent = lifecycle.pendingStop == lifecycle.starts
    updateLifecycle({ ...lifecycle, replacementRunning: lifecycle.replacementRunning and not(stopsCurrent), pendingStop: 0 }, DrainStop),
  }

  // Negative control (#240/#496): stale stop envelope stops the replacement listener.
  action drainStopBugKillsReplacement = all {
    lifecycle.pendingStop > 0,
    updateLifecycle({ ...lifecycle, replacementRunning: false, pendingStop: 0 }, DrainStop),
  }

  val unlimitedConverges = lifecycle.sawInfo and not(lifecycle.infoSubscribed) and not(lifecycle.cycleDetected)
  val replacementSurvives = lifecycle.starts == 2 and lifecycle.replacementRunning and lifecycle.limitLogs == 1
  val noLifecycleCycle = not(lifecycle.cycleDetected)
  val replacementNotKilledByStaleStop = lifecycle.starts == 2 implies lifecycle.replacementRunning
  val lifecycleInvariant = noLifecycleCycle and replacementNotKilledByStaleStop
}

// Shutdown dead-letter suppression (Pekko v2.0.0 DeadLetterListener.scala:43,53,169-193,
// DeadLetterListenerShutdownSpec.scala:106-183).
//
// When `pekko.log-dead-letters-during-shutdown = off`, dead letters are suppressed only
// while a terminating CoordinatedShutdown is in progress. A non-terminating run
// (`terminate-actor-system = off`, globally or via `reason-overrides`) leaves a shutdown
// reason set on a still-running system and must keep logging dead letters.
module shutdown_suppression {
  type ShutdownPhase =
    | Running
    | TerminatingShutdown
    | NonTerminatingShutdown
    | ReasonOverrideNonTerminatingShutdown

  type ShutdownOutcome =
    | Idle
    | Logged
    | SuppressedByShutdown

  type ShutdownState = {
    logDuringShutdown: bool,
    phase: ShutdownPhase,
    suppressed: int,
    lastOutcome: ShutdownOutcome,
  }

  var shutdown: ShutdownState

  pure def terminatingShutdownInProgress(phase: ShutdownPhase): bool =
    phase == TerminatingShutdown

  pure def suppressedDuringShutdown(logSetting: bool, phase: ShutdownPhase): bool =
    not(logSetting) and terminatingShutdownInProgress(phase)

  action initShutdownWith(logSetting: bool): bool =
    shutdown' = {
      logDuringShutdown: logSetting,
      phase: Running,
      suppressed: 0,
      lastOutcome: Idle,
    }

  action keepShutdown =
    shutdown' = shutdown

  action beginTerminatingShutdown = all {
    shutdown.phase == Running,
    shutdown' = { ...shutdown, phase: TerminatingShutdown, lastOutcome: Idle },
  }

  action beginNonTerminatingShutdown = all {
    shutdown.phase == Running,
    shutdown' = { ...shutdown, phase: NonTerminatingShutdown, lastOutcome: Idle },
  }

  action beginReasonOverrideNonTerminatingShutdown = all {
    shutdown.phase == Running,
    shutdown' = { ...shutdown, phase: ReasonOverrideNonTerminatingShutdown, lastOutcome: Idle },
  }
}

// DeadLetterListener (crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs).
//
// The counting state machine that logs dead letters up to a limit, then
// suspends logging for a duration, then resumes on the first event after
// the deadline and resets its counter. Time is a step counter; the limit
// and the suspend duration are state variables set by initWith, because a
// `const` left uninitialized makes the CI check fail with QNT500. The
// limit -1 stands for Unlimited. Suppressed events (a SuppressedDeadLetter,
// or a payload the system registered) never reach the counting actions:
// receiveSuppressed models their arrival and changes nothing but the
// ghost of what arrived last.
module dead_letter_listener {
  import listener_lifecycle.*
  import shutdown_suppression.*

  type Mode = Logging | Suspended
  type Kind = DeadLetterKind | DroppedKind | UnhandledKind | SuppressedKind

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var limit: int
  var duration: int
  // Ghosts the invariants read: unsuppressed events received since the
  // last reset, log lines emitted, the count the last log line carried,
  // the log total at the moment of suspension, and the last resume.
  var received: int
  var base: int
  var logged: int
  var lastLogCount: int
  var loggedAtSuspend: int
  var lastKind: Kind
  var lastNotLogged: int
  var resumeNow: int
  var resumeDeadline: int
  var justResumed: bool
  var loggedAtTerminatingShutdown: int

  action initWithShutdown(l: int, d: int, logOnShutdown: bool): bool = all {
    initDormant,
    initShutdownWith(logOnShutdown),
    limit' = l,
    duration' = d,
    mode' = Logging,
    count' = 0,
    now' = 0,
    deadline' = 0,
    received' = 0,
    base' = 0,
    logged' = 0,
    lastLogCount' = -1,
    loggedAtSuspend' = -1,
    lastKind' = SuppressedKind,
    lastNotLogged' = -1,
    resumeNow' = -2,
    resumeDeadline' = -2,
    justResumed' = false,
    loggedAtTerminatingShutdown' = -1,
  }

  action initWith(l: int, d: int): bool = initWithShutdown(l, d, false)

  action init = {
    nondet l = Set(-1, 1, 2, 4).oneOf()
    nondet d = Set(0, 2, 5).oneOf()
    nondet logOnShutdown = Set(false, true).oneOf()
    initWithShutdown(l, d, logOnShutdown)
  }

  action keepCounting = all {
    mode' = mode, count' = count, now' = now, deadline' = deadline,
    limit' = limit, duration' = duration,
    received' = received, base' = base, logged' = logged,
    lastLogCount' = lastLogCount, loggedAtSuspend' = loggedAtSuspend,
    lastKind' = lastKind, lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    justResumed' = justResumed,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
  }

  // One unsuppressed dead letter of the given kind arrives. The three
  // counted kinds share the counting, so one action serves them; the kind
  // is kept only as a ghost. Pekko DeadLetterListener.scala:169-175 checks
  // suppressedDuringShutdown in isSuppressed(d) before counting or logging.
  action receiveCounted(kind: Kind): bool = all {
    keepLifecycle,
    lastKind' = kind,
    limit' = limit,
    duration' = duration,
    now' = now,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
    if (suppressedDuringShutdown(shutdown.logDuringShutdown, shutdown.phase)) all {
      mode' = mode,
      count' = count,
      deadline' = deadline,
      received' = received,
      base' = base,
      logged' = logged,
      lastLogCount' = lastLogCount,
      loggedAtSuspend' = loggedAtSuspend,
      lastNotLogged' = lastNotLogged,
      resumeNow' = resumeNow,
      resumeDeadline' = resumeDeadline,
      justResumed' = false,
      shutdown' = { ...shutdown, suppressed: shutdown.suppressed + 1, lastOutcome: SuppressedByShutdown },
    } else if (mode == Logging) all {
      received' = received + 1,
      logged' = logged + 1,
      lastLogCount' = count + 1,
      justResumed' = false,
      shutdown' = { ...shutdown, lastOutcome: Logged },
      if (limit >= 1 and count + 1 == limit) all {
        mode' = Suspended,
        count' = count + 1,
        deadline' = now + duration,
        loggedAtSuspend' = logged + 1,
        base' = base,
        lastNotLogged' = lastNotLogged,
        resumeNow' = resumeNow,
        resumeDeadline' = resumeDeadline,
      } else all {
        mode' = Logging,
        count' = count + 1,
        deadline' = deadline,
        loggedAtSuspend' = loggedAtSuspend,
        base' = base,
        lastNotLogged' = lastNotLogged,
        resumeNow' = resumeNow,
        resumeDeadline' = resumeDeadline,
      },
    } else if (now > deadline) all {
      // Resume: this event is logged with the pre-reset count, then the
      // counter resets.
      received' = received + 1,
      logged' = logged + 1,
      lastLogCount' = count + 1,
      mode' = Logging,
      count' = 0,
      deadline' = deadline,
      loggedAtSuspend' = loggedAtSuspend,
      resumeNow' = now,
      resumeDeadline' = deadline,
      justResumed' = true,
      lastNotLogged' = count - limit,
      base' = received + 1,
      shutdown' = { ...shutdown, lastOutcome: Logged },
    } else all {
      received' = received + 1,
      logged' = logged,
      lastLogCount' = lastLogCount,
      mode' = Suspended,
      count' = count + 1,
      deadline' = deadline,
      loggedAtSuspend' = loggedAtSuspend,
      lastNotLogged' = lastNotLogged,
      resumeNow' = resumeNow,
      resumeDeadline' = resumeDeadline,
      justResumed' = false,
      base' = base,
      shutdown' = { ...shutdown, lastOutcome: Idle },
    },
  }

  // Negative control (#1801): receiveCounted ignores suppressedDuringShutdown and keeps
  // shutdown unchanged, logging into `logged` even while terminating with off.
  action receiveDeadLetterBugLogsWhileTerminating = all {
    keepLifecycle,
    keepShutdown,
    lastKind' = DeadLetterKind,
    limit' = limit,
    duration' = duration,
    now' = now,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
    received' = received + 1,
    logged' = logged + 1,
    lastLogCount' = count + 1,
    mode' = mode,
    count' = count + 1,
    deadline' = deadline,
    loggedAtSuspend' = loggedAtSuspend,
    base' = base,
    lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow,
    resumeDeadline' = resumeDeadline,
    justResumed' = false,
  }

  // Negative control (#1801 / Pekko #3256): suppresses whenever any shutdown reason is
  // present (`phase != Running`), ignoring non-terminating terminate-actor-system / overrides.
  action receiveDeadLetterBugSuppressesNonTerminating = all {
    keepLifecycle,
    lastKind' = DeadLetterKind,
    limit' = limit,
    duration' = duration,
    now' = now,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
    if (not(shutdown.logDuringShutdown) and shutdown.phase != Running) all {
      mode' = mode,
      count' = count,
      deadline' = deadline,
      received' = received,
      base' = base,
      logged' = logged,
      lastLogCount' = lastLogCount,
      loggedAtSuspend' = loggedAtSuspend,
      lastNotLogged' = lastNotLogged,
      resumeNow' = resumeNow,
      resumeDeadline' = resumeDeadline,
      justResumed' = false,
      shutdown' = { ...shutdown, suppressed: shutdown.suppressed + 1, lastOutcome: SuppressedByShutdown },
    } else all {
      received' = received + 1,
      logged' = logged + 1,
      lastLogCount' = count + 1,
      mode' = mode,
      count' = count + 1,
      deadline' = deadline,
      loggedAtSuspend' = loggedAtSuspend,
      base' = base,
      lastNotLogged' = lastNotLogged,
      resumeNow' = resumeNow,
      resumeDeadline' = resumeDeadline,
      justResumed' = false,
      shutdown' = { ...shutdown, lastOutcome: Logged },
    },
  }

  action receiveDeadLetter = receiveCounted(DeadLetterKind)
  action receiveDropped = receiveCounted(DroppedKind)
  action receiveUnhandled = receiveCounted(UnhandledKind)

  // A suppressed event arrives: it is neither counted nor logged.
  action receiveSuppressed = all {
    keepLifecycle,
    keepShutdown,
    lastKind' = SuppressedKind,
    mode' = mode, count' = count, now' = now, deadline' = deadline,
    limit' = limit, duration' = duration,
    received' = received, logged' = logged, lastLogCount' = lastLogCount,
    loggedAtSuspend' = loggedAtSuspend,
    lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    justResumed' = false,
    base' = base,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
  }

  // Negative control (GAP-ES-013 / L1): suppressed event increments count without incrementing received.
  action receiveSuppressedBugCounts = all {
    keepLifecycle,
    keepShutdown,
    lastKind' = SuppressedKind,
    mode' = mode, count' = count + 1, now' = now, deadline' = deadline,
    limit' = limit, duration' = duration,
    received' = received, logged' = logged, lastLogCount' = lastLogCount,
    loggedAtSuspend' = loggedAtSuspend,
    lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    justResumed' = false,
    base' = base,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
  }

  // Negative control (GAP-ES-013 / L2): emits a log line while suspended before the deadline.
  action receiveDeadLetterBugLogsWhileSuspended = all {
    mode == Suspended,
    now <= deadline,
    keepLifecycle,
    keepShutdown,
    lastKind' = DeadLetterKind,
    limit' = limit,
    duration' = duration,
    now' = now,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
    received' = received + 1,
    logged' = logged + 1,
    lastLogCount' = count + 1,
    mode' = Suspended,
    count' = count + 1,
    deadline' = deadline,
    loggedAtSuspend' = loggedAtSuspend,
    base' = base,
    lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow,
    resumeDeadline' = resumeDeadline,
    justResumed' = false,
  }

  // Negative control (GAP-ES-013 / L3): enters Suspended before reaching the configured limit.
  action receiveDeadLetterBugSuspendsBeforeLimit = all {
    mode == Logging,
    limit >= 2,
    count + 1 < limit,
    keepLifecycle,
    lastKind' = DeadLetterKind,
    limit' = limit,
    duration' = duration,
    now' = now,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
    received' = received + 1,
    logged' = logged + 1,
    lastLogCount' = count + 1,
    mode' = Suspended,
    count' = count + 1,
    deadline' = now + duration,
    loggedAtSuspend' = logged + 1,
    base' = base,
    lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow,
    resumeDeadline' = resumeDeadline,
    justResumed' = false,
    shutdown' = { ...shutdown, lastOutcome: Logged },
  }

  // Negative control (GAP-ES-013 / L4): resumes after the deadline without resetting count to 0.
  action receiveDeadLetterBugResumeNoReset = all {
    mode == Suspended,
    now > deadline,
    keepLifecycle,
    lastKind' = DeadLetterKind,
    limit' = limit,
    duration' = duration,
    now' = now,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
    received' = received + 1,
    logged' = logged + 1,
    lastLogCount' = count + 1,
    mode' = Logging,
    count' = count + 1,
    deadline' = deadline,
    loggedAtSuspend' = loggedAtSuspend,
    resumeNow' = now,
    resumeDeadline' = deadline,
    justResumed' = true,
    lastNotLogged' = count - limit,
    base' = received + 1,
    shutdown' = { ...shutdown, lastOutcome: Logged },
  }

  // Negative control (GAP-ES-013 / L5): resumes at now == deadline instead of strictly after.
  action receiveDeadLetterBugResumeAtDeadline = all {
    mode == Suspended,
    now == deadline,
    keepLifecycle,
    lastKind' = DeadLetterKind,
    limit' = limit,
    duration' = duration,
    now' = now,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
    received' = received + 1,
    logged' = logged + 1,
    lastLogCount' = count + 1,
    mode' = Logging,
    count' = 0,
    deadline' = deadline,
    loggedAtSuspend' = loggedAtSuspend,
    resumeNow' = now,
    resumeDeadline' = deadline,
    justResumed' = true,
    lastNotLogged' = count - limit,
    base' = received + 1,
    shutdown' = { ...shutdown, lastOutcome: Logged },
  }

  // Negative control (GAP-ES-013 / L6): reports off-by-one not-logged count on resume.
  action receiveDeadLetterBugResumeOffByOneNotLogged = all {
    mode == Suspended,
    now > deadline,
    keepLifecycle,
    lastKind' = DeadLetterKind,
    limit' = limit,
    duration' = duration,
    now' = now,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
    received' = received + 1,
    logged' = logged + 1,
    lastLogCount' = count + 1,
    mode' = Logging,
    count' = 0,
    deadline' = deadline,
    loggedAtSuspend' = loggedAtSuspend,
    resumeNow' = now,
    resumeDeadline' = deadline,
    justResumed' = true,
    lastNotLogged' = count - limit + 1,
    base' = received + 1,
    shutdown' = { ...shutdown, lastOutcome: Logged },
  }

  action tick = all {
    keepLifecycle,
    keepShutdown,
    now < 12,
    now' = now + 1,
    mode' = mode, count' = count, deadline' = deadline,
    limit' = limit, duration' = duration,
    received' = received, logged' = logged, lastLogCount' = lastLogCount,
    loggedAtSuspend' = loggedAtSuspend, lastKind' = lastKind,
    lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    justResumed' = false,
    base' = base,
    loggedAtTerminatingShutdown' = loggedAtTerminatingShutdown,
  }

  action lifecycleStartUnlimited = all { lifecycle.starts == 0, startUnlimited, keepCounting, keepShutdown }
  action lifecycleStartCounted = all { lifecycle.starts == 0, startCounted, keepCounting, keepShutdown }
  action lifecycleStopSubscriber = all { lifecycle.starts >= 1, stopSubscriber, keepCounting, keepShutdown }
  action lifecycleSubscribeInfo = all { lifecycle.starts >= 1, subscribeInfo, keepCounting, keepShutdown }
  action lifecycleSendToStoppedSubscriber = all { lifecycle.starts >= 1, sendToStoppedSubscriber, keepCounting, keepShutdown }
  action lifecycleSendToStoppedSubscriberBugCycle = all { lifecycle.starts >= 1, sendToStoppedSubscriberBugCycle, keepCounting, keepShutdown }
  action lifecycleReachLimit = all { lifecycle.starts >= 1, reachLimit, keepCounting, keepShutdown }
  action lifecycleReplaceListener = all { lifecycle.starts >= 1, replaceListener, keepCounting, keepShutdown }
  action lifecycleDrainStop = all { lifecycle.starts >= 1, drainStop, keepCounting, keepShutdown }
  action lifecycleDrainStopBugKillsReplacement = all { lifecycle.starts >= 1, drainStopBugKillsReplacement, keepCounting, keepShutdown }

  action shutdownBeginTerminating = all {
    beginTerminatingShutdown,
    keepLifecycle,
    mode' = mode, count' = count, now' = now, deadline' = deadline,
    limit' = limit, duration' = duration,
    received' = received, base' = base, logged' = logged,
    lastLogCount' = lastLogCount, loggedAtSuspend' = loggedAtSuspend,
    lastKind' = lastKind, lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    justResumed' = justResumed,
    loggedAtTerminatingShutdown' = logged,
  }
  action shutdownBeginNonTerminating = all { beginNonTerminatingShutdown, keepCounting, keepLifecycle }
  action shutdownBeginReasonOverrideNonTerminating = all { beginReasonOverrideNonTerminatingShutdown, keepCounting, keepLifecycle }

  action step = any {
    receiveDeadLetter, receiveDropped, receiveUnhandled, receiveSuppressed, tick,
    lifecycleStartUnlimited, lifecycleStartCounted,
    lifecycleStopSubscriber, lifecycleSubscribeInfo, lifecycleSendToStoppedSubscriber,
    lifecycleReachLimit, lifecycleReplaceListener, lifecycleDrainStop,
    shutdownBeginTerminating, shutdownBeginNonTerminating,
    shutdownBeginReasonOverrideNonTerminating,
  }

  // L1: the count is exactly the unsuppressed events received since the
  // last reset; `base` is the received total at the last reset, and a
  // suppressed event moves neither side.
  val countIsUnsuppressedSeen = count == received - base
  // L2: while suspended, no log line is emitted after the suspending one.
  val noLogWhileSuspended = mode == Suspended implies logged == loggedAtSuspend
  // L3: suspension is entered exactly at the limit, with that count logged.
  val suspendAtLimit = mode == Suspended implies (limit >= 1 and lastLogCount == limit)
  // L4: a resume leaves the counter at zero in Logging mode.
  val resumeResetsCount = justResumed implies (count == 0 and mode == Logging)
  // L5: a resume happens only strictly after the deadline.
  val deadlineIsStrict = resumeNow == -2 or resumeNow > resumeDeadline
  // L6: the resume line's not-logged count is the pre-reset count minus
  // the limit minus the resume event itself.
  val resumeNotLoggedIsExact = justResumed implies lastNotLogged == lastLogCount - limit - 1
  // L7: when log-dead-letters-during-shutdown = off and a terminating shutdown is
  // in progress, the receive path emits no new log line (`logged` does not grow).
  val noLogWhenShutdownSuppressed =
    suppressedDuringShutdown(shutdown.logDuringShutdown, shutdown.phase)
      implies (logged == loggedAtTerminatingShutdown and shutdown.lastOutcome != Logged)
  // L8: when shutdown logging is on or CoordinatedShutdown is non-terminating,
  // dead letters are not suppressed by shutdown.
  val activeShutdownLogsDeadLetters =
    not(suppressedDuringShutdown(shutdown.logDuringShutdown, shutdown.phase))
      implies shutdown.lastOutcome != SuppressedByShutdown
  val shutdownInvariant = noLogWhenShutdownSuppressed and activeShutdownLogsDeadLetters

  val invariant = countIsUnsuppressedSeen and noLogWhileSuspended and suspendAtLimit
    and resumeResetsCount and deadlineIsStrict and resumeNotLoggedIsExact
    and lifecycleInvariant and shutdownInvariant

  // The original settings: limit 4, suspend duration 2. The event at the
  // deadline itself does not resume; the first one after it does, with
  // 6 - 4 - 1 = 1 event not logged.
  run limit4Test =
    initWith(4, 2)
      .then(receiveDeadLetter)
      .then(receiveDropped)
      .then(receiveUnhandled)
      .then(all { assert(mode == Logging and count == 3 and logged == 3), receiveDeadLetter })
      .then(all {
        assert(mode == Suspended and count == 4 and logged == 4 and deadline == 2),
        tick,
      })
      .then(tick)
      .then(all { assert(now == 2 and mode == Suspended), receiveDeadLetter })
      .then(all { assert(mode == Suspended and count == 5 and logged == 4), tick })
      .then(receiveDeadLetter)
      .expect(mode == Logging and count == 0 and logged == 5 and lastLogCount == 6 and lastNotLogged == 1)

  // Limit 1: the first event already suspends.
  run limit1Test =
    initWith(1, 2)
      .then(receiveDeadLetter)
      .expect(mode == Suspended and count == 1 and logged == 1 and lastLogCount == 1)

  // Limit 2, duration 0: the deadline is the current step, so events at
  // the same step never resume; one tick later the first event resumes,
  // with 4 - 2 - 1 = 1 event not logged.
  run limit2shortTest =
    initWith(2, 0)
      .then(receiveDeadLetter)
      .then(receiveDeadLetter)
      .then(all { assert(mode == Suspended and deadline == 0), receiveDeadLetter })
      .then(all { assert(mode == Suspended and count == 3 and logged == 2), tick })
      .then(receiveDeadLetter)
      .expect(mode == Logging and count == 0 and logged == 3 and lastLogCount == 4 and lastNotLogged == 1)

  // Unlimited: logging never suspends.
  run unlimitedTest =
    initWith(-1, 2)
      .then(receiveDeadLetter)
      .then(receiveDropped)
      .then(receiveSuppressed)
      .then(receiveUnhandled)
      .then(receiveDeadLetter)
      .expect(mode == Logging and count == 4 and logged == 4)

  run unlimitedStoppedSubscriberTest =
    startUnlimited
      .then(stopSubscriber)
      .then(subscribeInfo)
      .then(sendToStoppedSubscriber)
      .expect(unlimitedConverges)

  run staleListenerStopTest =
    startCounted
      .then(reachLimit)
      .then(replaceListener)
      .then(drainStop)
      .expect(replacementSurvives)

  // Pekko DeadLetterListenerShutdownSpec.scala:106-122:
  // log-dead-letters-during-shutdown = off logs while running and suppresses while terminating.
  run shutdownOffSuppressesDuringTerminateTest =
    initWithShutdown(4, 2, false)
      .then(receiveDeadLetter)
      .then(all { assert(logged == 1 and count == 1 and shutdown.suppressed == 0 and invariant), shutdownBeginTerminating })
      .then(receiveDeadLetter)
      .then(receiveDropped)
      .then(receiveUnhandled)
      .expect(logged == 1 and count == 1 and shutdown.suppressed == 3 and shutdown.lastOutcome == SuppressedByShutdown and invariant)

  // Pekko DeadLetterListenerShutdownSpec.scala:124-135:
  // log-dead-letters-during-shutdown = on keeps logging while terminating.
  run shutdownOnLogsDuringTerminateTest =
    initWithShutdown(4, 2, true)
      .then(shutdownBeginTerminating)
      .then(receiveDeadLetter)
      .expect(logged == 1 and count == 1 and shutdown.suppressed == 0 and shutdown.lastOutcome == Logged and invariant)

  // Pekko DeadLetterListenerShutdownSpec.scala:137-157:
  // Non-terminating CoordinatedShutdown keeps logging even when log-dead-letters-during-shutdown = off.
  run shutdownOffLogsDuringNonTerminatingTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginNonTerminating)
      .then(receiveDeadLetter)
      .expect(logged == 1 and count == 1 and shutdown.suppressed == 0 and shutdown.lastOutcome == Logged and invariant)

  // Pekko DeadLetterListenerShutdownSpec.scala:159-182:
  // Per-reason terminate-actor-system = off override keeps logging during and after the run.
  run shutdownOffLogsDuringReasonOverrideTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginReasonOverrideNonTerminating)
      .then(receiveDeadLetter)
      .then(receiveDeadLetter)
      .expect(logged == 2 and count == 2 and shutdown.suppressed == 0 and shutdown.lastOutcome == Logged and invariant)

  // Negative control (#1800 / #457): stopped Info subscriber cycle breaks invariant.
  run bugUnlimitedStoppedSubscriberCycleTest =
    initWith(-1, 2)
      .then(lifecycleStartUnlimited)
      .then(lifecycleStopSubscriber)
      .then(lifecycleSubscribeInfo)
      .then(lifecycleSendToStoppedSubscriberBugCycle)
      .expect(not(noLifecycleCycle) and not(invariant))

  // Negative control (#1800 / #240 / #496): stale stop killing replacement breaks invariant.
  run bugStaleStopKillsReplacementTest =
    initWith(1, 2)
      .then(lifecycleStartCounted)
      .then(lifecycleReachLimit)
      .then(lifecycleReplaceListener)
      .then(lifecycleDrainStopBugKillsReplacement)
      .expect(not(replacementNotKilledByStaleStop) and not(invariant))

  // Negative control (#1801): receiveDeadLetter logging during terminating shutdown when off
  // (even when shutdown.lastOutcome stays Idle) breaks invariant.
  run bugLogsDuringTerminatingShutdownTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginTerminating)
      .then(receiveDeadLetterBugLogsWhileTerminating)
      .expect(logged == 1 and shutdown.lastOutcome == Idle and not(noLogWhenShutdownSuppressed) and not(invariant))

  // Negative control (#1801 / Pekko #3256): suppressing during non-terminating shutdown breaks invariant.
  run bugSuppressesNonTerminatingShutdownTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginNonTerminating)
      .then(receiveDeadLetterBugSuppressesNonTerminating)
      .expect(not(activeShutdownLogsDeadLetters) and not(invariant))

  // Negative control (#1801 / Pekko #3256): suppressing under reason-override non-terminating shutdown breaks invariant.
  run bugSuppressesReasonOverrideShutdownTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginReasonOverrideNonTerminating)
      .then(receiveDeadLetterBugSuppressesNonTerminating)
      .expect(not(activeShutdownLogsDeadLetters) and not(invariant))

  // Negative control (GAP-ES-013 / L1): counting a suppressed event breaks countIsUnsuppressedSeen.
  run bugSuppressedCountsBreaksCountTest =
    initWith(2, 1)
      .then(receiveSuppressedBugCounts)
      .expect(not(countIsUnsuppressedSeen) and not(invariant))

  // Negative control (GAP-ES-013 / L2): logging while suspended breaks noLogWhileSuspended.
  run bugLogsWhileSuspendedBreaksNoLogTest =
    initWith(2, 2)
      .then(receiveDeadLetter)
      .then(receiveDeadLetter)
      .then(receiveDeadLetterBugLogsWhileSuspended)
      .expect(mode == Suspended and not(noLogWhileSuspended) and not(invariant))

  // Negative control (GAP-ES-013 / L3): suspending before limit breaks suspendAtLimit.
  run bugSuspendsBeforeLimitBreaksSuspendAtLimitTest =
    initWith(2, 2)
      .then(receiveDeadLetterBugSuspendsBeforeLimit)
      .expect(mode == Suspended and not(suspendAtLimit) and not(invariant))

  // Negative control (GAP-ES-013 / L4): resuming without resetting count breaks resumeResetsCount.
  run bugResumeNoResetBreaksResumeResetsCountTest =
    initWith(2, 1)
      .then(receiveDeadLetter)
      .then(receiveDeadLetter)
      .then(tick)
      .then(tick)
      .then(receiveDeadLetterBugResumeNoReset)
      .expect(justResumed and count > 0 and not(resumeResetsCount) and not(invariant))

  // Negative control (GAP-ES-013 / L5): resuming at now == deadline breaks deadlineIsStrict.
  run bugResumeAtDeadlineBreaksDeadlineIsStrictTest =
    initWith(2, 2)
      .then(receiveDeadLetter)
      .then(receiveDeadLetter)
      .then(tick)
      .then(tick)
      .then(receiveDeadLetterBugResumeAtDeadline)
      .expect(justResumed and resumeNow == resumeDeadline and not(deadlineIsStrict) and not(invariant))

  // Negative control (GAP-ES-013 / L6): off-by-one not-logged count breaks resumeNotLoggedIsExact.
  run bugResumeOffByOneBreaksNotLoggedIsExactTest =
    initWith(2, 1)
      .then(receiveDeadLetter)
      .then(receiveDeadLetter)
      .then(receiveDeadLetter)
      .then(tick)
      .then(tick)
      .then(receiveDeadLetterBugResumeOffByOneNotLogged)
      .expect(justResumed and not(resumeNotLoggedIsExact) and not(invariant))
}

// Negative controls and replay scenarios for dead_letter_listener.qnt.
//
// Each `bug*` module exercises one defect. The same input paths drive
// `dead_letter_listener` for replay in Rust.
// `quint test --seed=0x12345 --out-itf='trace_{test}_{seq}.itf.json'`
// exports each transition's input as `replayInput`.
//
//   quint test --main=bugNoReset --match=noResetBreaksResumeTest crates/fraktor-actor/specs/dead_letter_listener.qnt
//   quint test --main=bugCountsSuppressed --match=countsSuppressedBreaksCountTest crates/fraktor-actor/specs/dead_letter_listener.qnt
//   quint test --main=bugLogsWhileSuspended --match=logsWhileSuspendedBreaksNoLogTest crates/fraktor-actor/specs/dead_letter_listener.qnt
//   quint test --main=bugResumeAtDeadline --match=resumeAtDeadlineBreaksStrictTest crates/fraktor-actor/specs/dead_letter_listener.qnt
//   quint test --main=bugOffByOneNotLogged --match=offByOneBreaksNotLoggedTest crates/fraktor-actor/specs/dead_letter_listener.qnt

module deadLetterListenerPaths {
  type Input = Start({ l: int, d: int }) | Counted | SuppressedEvent | AdvanceClock
  pure val logLimit = 2
  pure val shortSuspension = 1
  pure val longSuspension = 2
  var replayInput: Input

  action take(apply: (Input) => bool, input: Input): bool = all {
    replayInput' = input,
    apply(input),
  }

  action fillToLimit(apply: (Input) => bool, duration: int): bool =
    take(apply, Start({ l: logLimit, d: duration }))
      .then(take(apply, Counted))
      .then(take(apply, Counted))

  action noResetPath(apply: (Input) => bool): bool =
    fillToLimit(apply, shortSuspension)
      .then(take(apply, AdvanceClock))
      .then(take(apply, AdvanceClock))
      .then(take(apply, Counted))

  action suppressedPath(apply: (Input) => bool): bool =
    take(apply, Start({ l: logLimit, d: shortSuspension }))
      .then(take(apply, SuppressedEvent))

  action whileSuspendedPath(apply: (Input) => bool): bool =
    fillToLimit(apply, longSuspension).then(take(apply, Counted))

  action atDeadlinePath(apply: (Input) => bool): bool =
    fillToLimit(apply, longSuspension)
      .then(take(apply, AdvanceClock))
      .then(take(apply, AdvanceClock))
      .then(take(apply, Counted))

  action notLoggedPath(apply: (Input) => bool): bool =
    fillToLimit(apply, shortSuspension)
      .then(take(apply, Counted))
      .then(take(apply, AdvanceClock))
      .then(take(apply, AdvanceClock))
      .then(take(apply, Counted))
}

// Defect: a resume forgets to reset the counter.
module bugNoReset {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var received: int
  var base: int
  var justResumed: bool

  action init = all {
    mode' = Logging, count' = 0, now' = 0, deadline' = 0,
    received' = 0, base' = 0, justResumed' = false,
  }

  action receive = all {
    now' = now,
    received' = received + 1,
    if (mode == Logging) all {
      justResumed' = false,
      base' = base,
      if (count + 1 == logLimit) all {
        mode' = Suspended, count' = count + 1, deadline' = now + shortSuspension,
      } else all {
        mode' = Logging, count' = count + 1, deadline' = deadline,
      },
    } else if (now > deadline) all {
      // BUG: count keeps its value instead of resetting to 0.
      mode' = Logging, count' = count + 1, deadline' = deadline,
      base' = received + 1, justResumed' = true,
    } else all {
      mode' = Suspended, count' = count + 1, deadline' = deadline,
      base' = base, justResumed' = false,
    },
  }

  action tick = all {
    now' = now + 1,
    mode' = mode, count' = count, deadline' = deadline,
    received' = received, base' = base, justResumed' = false,
  }

  val countIsUnsuppressedSeen = count == received - base
  val resumeResetsCount = justResumed implies (count == 0 and mode == Logging)
  val invariant = countIsUnsuppressedSeen and resumeResetsCount

  run noResetBreaksResumeTest =
    noResetPath(input => match input {
      | Start(_) => init
      | Counted => receive
      | AdvanceClock => tick
      | SuppressedEvent => all { false, init }
    }).expect(not(resumeResetsCount))
}

// Defect: suppressed events are counted like the others.
module bugCountsSuppressed {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var received: int
  var base: int

  action init = all {
    mode' = Logging, count' = 0, received' = 0, base' = 0,
  }

  action receiveCounted = all {
    mode' = mode, count' = count + 1, received' = received + 1, base' = base,
  }

  // BUG: a suppressed arrival goes through the counting action.
  action receiveSuppressed = all {
    mode' = mode, count' = count + 1, received' = received, base' = base,
  }

  val countIsUnsuppressedSeen = count == received - base
  val invariant = countIsUnsuppressedSeen

  run countsSuppressedBreaksCountTest =
    suppressedPath(input => match input {
      | Start(_) => init
      | SuppressedEvent => receiveSuppressed
      | _ => all { false, init }
    }).expect(not(countIsUnsuppressedSeen))
}

// Defect: events are logged while suspended, before the deadline.
module bugLogsWhileSuspended {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var logged: int
  var loggedAtSuspend: int

  action init = all {
    mode' = Logging, count' = 0, now' = 0, deadline' = 0, logged' = 0, loggedAtSuspend' = -1,
  }

  action receive = all {
    now' = now,
    if (mode == Logging) all {
      logged' = logged + 1,
      if (count + 1 == logLimit) all {
        mode' = Suspended, count' = count + 1, deadline' = now + longSuspension, loggedAtSuspend' = logged + 1,
      } else all {
        mode' = Logging, count' = count + 1, deadline' = deadline, loggedAtSuspend' = loggedAtSuspend,
      },
    } else all {
      // BUG: the suspended branch logs the event.
      mode' = Suspended, count' = count + 1, deadline' = deadline,
      logged' = logged + 1, loggedAtSuspend' = loggedAtSuspend,
    },
  }

  val noLogWhileSuspended = mode == Suspended implies logged == loggedAtSuspend
  val invariant = noLogWhileSuspended

  run logsWhileSuspendedBreaksNoLogTest =
    whileSuspendedPath(input => match input {
      | Start(_) => init
      | Counted => receive
      | _ => all { false, init }
    }).expect(not(noLogWhileSuspended))
}

// Defect: a resume happens at the deadline itself, not strictly after it.
module bugResumeAtDeadline {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var resumeNow: int
  var resumeDeadline: int

  action init = all {
    mode' = Logging, count' = 0, now' = 0, deadline' = 0, resumeNow' = -2, resumeDeadline' = -2,
  }

  action receive = all {
    now' = now,
    if (mode == Logging) all {
      resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
      if (count + 1 == logLimit) all {
        mode' = Suspended, count' = count + 1, deadline' = now + longSuspension,
      } else all {
        mode' = Logging, count' = count + 1, deadline' = deadline,
      },
      // BUG: >= instead of >.
    } else if (now >= deadline) all {
      mode' = Logging, count' = 0, deadline' = deadline,
      resumeNow' = now, resumeDeadline' = deadline,
    } else all {
      mode' = Suspended, count' = count + 1, deadline' = deadline,
      resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    },
  }

  action tick = all {
    now' = now + 1,
    mode' = mode, count' = count, deadline' = deadline,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
  }

  val deadlineIsStrict = resumeNow == -2 or resumeNow > resumeDeadline
  val invariant = deadlineIsStrict

  run resumeAtDeadlineBreaksStrictTest =
    atDeadlinePath(input => match input {
      | Start(_) => init
      | Counted => receive
      | AdvanceClock => tick
      | SuppressedEvent => all { false, init }
    }).expect(resumeNow == longSuspension and not(deadlineIsStrict))
}

// Defect: the "not logged" figure of the resume line is one too large.
module bugOffByOneNotLogged {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var lastNotLogged: int

  action init = all {
    mode' = Logging, count' = 0, now' = 0, deadline' = 0, lastNotLogged' = -1,
  }

  action receive = all {
    now' = now,
    if (mode == Logging) all {
      lastNotLogged' = lastNotLogged,
      if (count + 1 == logLimit) all {
        mode' = Suspended, count' = count + 1, deadline' = now + shortSuspension,
      } else all {
        mode' = Logging, count' = count + 1, deadline' = deadline,
      },
    } else if (now > deadline) all {
      // BUG: count - limit instead of count - limit - 1.
      mode' = Logging, lastNotLogged' = (count + 1) - logLimit, count' = 0, deadline' = deadline,
    } else all {
      mode' = Suspended, count' = count + 1, deadline' = deadline, lastNotLogged' = lastNotLogged,
    },
  }

  action tick = all {
    now' = now + 1,
    mode' = mode, count' = count, deadline' = deadline, lastNotLogged' = lastNotLogged,
  }

  // The resume line must report count - limit - 1 = 4 - 2 - 1 = 1 for the
  // trace of the run: two logged, one counted while suspended, and the
  // fourth event resumes logging.
  val notLoggedIsExact = lastNotLogged == -1 or lastNotLogged == 1
  val invariant = notLoggedIsExact

  run offByOneBreaksNotLoggedTest =
    notLoggedPath(input => match input {
      | Start(_) => init
      | Counted => receive
      | AdvanceClock => tick
      | SuppressedEvent => all { false, init }
    }).expect(not(notLoggedIsExact))
}

module dead_letter_listener_test {
  import deadLetterListenerPaths.*
  import dead_letter_listener.*

  action applyInput(input: Input): bool = match input {
    | Start(settings) => initWith(settings.l, settings.d)
    | Counted => receiveDeadLetter
    | SuppressedEvent => receiveSuppressed
    | AdvanceClock => tick
  }

  run resetAfterDeadlineTest =
    noResetPath(applyInput).expect(justResumed and now > deadline and count == 0)

  run suppressedEventTest =
    suppressedPath(applyInput).expect(count == 0 and logged == 0)

  run noLogWhileSuspendedTest =
    whileSuspendedPath(applyInput).expect(mode == Suspended and now < deadline and count == 3 and logged == 2)

  run staysSuspendedAtDeadlineTest =
    atDeadlinePath(applyInput).expect(mode == Suspended and now == deadline and count == 3 and logged == 2)

  run resumeNotLoggedCountTest =
    notLoggedPath(applyInput).expect(justResumed and lastLogCount == 4 and lastNotLogged == 1)
}
