// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Issue #219: Actor.unhandled Terminated branch (DeathPactException and default Stop).
//
// Correspondence with production code and Apache Pekko v2.0.0 (SHA 9fbd2283):
//   State / Field                 | fraktor production                                                | Pekko v2.0.0 original
//   ------------------------------+-------------------------------------------------------------------+------------------------------------------------------
//   watched                       | watched ActorCell lifecycle                                       | ActorCell / DeathWatch target
//   monitor.watchMode             | Executor::watch / watch_with (executor_value.rs)                  | DeathWatch.watch / watchWith (dungeon/DeathWatch.scala:82-92)
//   monitor.handler               | Actor::receive vs ActorContext::unhandled (actor_context.rs)      | Actor.aroundReceive / Actor.unhandled (Actor.scala:547-550, 658-663)
//   monitor.pendingFailure        | ActorContext::death_pact -> Executor::invoke (executor_value.rs)  | throw DeathPactException(dead) -> ActorCell.invoke catch (ActorCell.scala:579-581)
//   supervisor.strategy / retries | SupervisorStrategy::default_decider / decide (supervisor_strategy.rs) | SupervisorStrategy.defaultDecider / defaultStrategy (actor/FaultHandling.scala:218-232)
//   supervisor.state / escalation | Executor::handle_failed / escalate to /user (executor_value.rs)   | FaultHandling.handleFailure -> throw f.cause (dungeon/FaultHandling.scala:305-315)
//   observer.receivedTerminated   | Executor::take_pending_termination -> Terminated delivery         | DeathWatch.receivedTerminated (dungeon/DeathWatch.scala:82-92)
//
//   Action                        | fraktor production                                                | Pekko v2.0.0 original
//   ------------------------------+-------------------------------------------------------------------+------------------------------------------------------
//   watchedTerminates             | Executor::stop -> Terminated / watchWith custom message delivery  | DeathWatch.receivedTerminated (dungeon/DeathWatch.scala:82-92)
//   monitorHandlesTerminated      | Actor::receive matching Terminated                                | Actor.aroundReceive matched branch (Actor.scala:547-550)
//   monitorUnhandledTerminated    | ActorContext::unhandled(Terminated) -> DeathPactException panic   | Actor.unhandled: case Terminated(dead) => throw DeathPactException(dead) (Actor.scala:660)
//   monitorUnhandledCustom        | ActorContext::unhandled(other) -> publish UnhandledMessage        | Actor.unhandled: case _ => eventStream.publish(UnhandledMessage(...)) (Actor.scala:661)
//   supervisorDecide              | SupervisorStrategy::decide / default_decider                      | SupervisorStrategy.handleFailure / defaultDecider (actor/FaultHandling.scala:218-232, 366-385)
//   parentSupervisorStop          | /user default_strategy stops escalated supervisor and its monitor | ActorCell.handleFailure Escalate -> parent defaultStrategy Stop (dungeon/FaultHandling.scala:305-315)
//   monitorResume                 | Executor::apply_directive(Resume) -> resume_failed without budget | SupervisorStrategy.handleFailure Resume -> resumeChild (actor/FaultHandling.scala:373-376)
//   monitorRestart                | Executor::fault_recreate (restarts monitor on CustomRestart)      | FaultHandling.faultRecreate (dungeon/FaultHandling.scala)
//   monitorStop                   | Executor::stop / terminate (stops monitor on Stop directive)      | ActorCell.stop / terminate
//   notifyObserver                | Terminated(monitor) delivery to observer watching monitor         | DeathWatchSpec "fail a monitor which does not handle Terminated()" (DeathWatchSpec.scala:215-245)
//
// Bounds and what this model does NOT check:
//   - Bounded to 1 watched actor, 1 monitor actor, 1 supervisor (maxRetries in {1, 2}) under a
//     parent supervisor (/user with Default strategy), and 1 observer.
//   - Does not model 3+ level supervision chains, concurrent mailbox contention,
//     ActorSystem shutdown, or Error event string formatting ("Monitored actor [...] terminated").
//     Those properties are covered by integration tests R1-R7 in crates/fraktor-actor/tests/death_pact_spec.rs.
module death_pact_supervision {
  type WatchedState = WatchedAlive | WatchedStopped
  type MonitorState = Alive | Suspended | Stopped
  type WatchMode = Watch | WatchWithCustom
  type HandlerMode = HandlesTerminated | Unhandled
  type PendingMsg = NoMsg | PendingTerminated | PendingCustom
  type PendingDir = NoDir | DirResume | DirRestart | DirStop
  type Strategy = Default | CustomRestart | CustomStop | CustomResume | CustomEscalate
  type Mode = Fixed | CurrentBug | DefaultRestartsDeathPact

  type Monitor = {
    state: MonitorState,
    watchMode: WatchMode,
    handler: HandlerMode,
    pendingMessage: PendingMsg,
    pendingFailure: bool,
    pendingDirective: PendingDir,
    afterUnhandledRan: bool,
  }

  type Supervisor = {
    state: MonitorState,
    strategy: Strategy,
    maxRetries: int,
    retriesLeft: int,
    pendingEscalation: bool,
  }

  type Observer = {
    receivedTerminated: bool,
  }

  type World = {
    mode: Mode,
    watched: WatchedState,
    monitor: Monitor,
    supervisor: Supervisor,
    observer: Observer,
    pendingObserverNotify: bool,
    unhandledPublished: int,
    deathPactFailures: int,
    resumes: int,
    restarts: int,
    escalations: int,
    handledTerminations: int,
  }

  var w: World

  pure def initial(
    mode: Mode,
    watchMode: WatchMode,
    handler: HandlerMode,
    strategy: Strategy,
    maxRetries: int
  ): World = {
    mode: mode,
    watched: WatchedAlive,
    monitor: {
      state: Alive,
      watchMode: watchMode,
      handler: handler,
      pendingMessage: NoMsg,
      pendingFailure: false,
      pendingDirective: NoDir,
      afterUnhandledRan: false,
    },
    supervisor: {
      state: Alive,
      strategy: strategy,
      maxRetries: maxRetries,
      retriesLeft: maxRetries,
      pendingEscalation: false,
    },
    observer: {
      receivedTerminated: false,
    },
    pendingObserverNotify: false,
    unhandledPublished: 0,
    deathPactFailures: 0,
    resumes: 0,
    restarts: 0,
    escalations: 0,
    handledTerminations: 0,
  }

  action initConfig(
    mode: Mode,
    watchMode: WatchMode,
    handler: HandlerMode,
    strategy: Strategy,
    maxRetries: int
  ): bool = {
    w' = initial(mode, watchMode, handler, strategy, maxRetries)
  }

  action initMode(mode: Mode): bool = {
    nondet watchMode = oneOf(Set(Watch, WatchWithCustom))
    nondet handler = oneOf(Set(HandlesTerminated, Unhandled))
    nondet strategy = oneOf(Set(Default, CustomRestart, CustomStop, CustomResume, CustomEscalate))
    nondet maxRetries = oneOf(Set(1, 2))
    w' = initial(mode, watchMode, handler, strategy, maxRetries)
  }

  action init = initMode(Fixed)
  action initCurrentBug = initMode(CurrentBug)
  action initDefaultRestartsDeathPact = initMode(DefaultRestartsDeathPact)

  action watchedTerminates = all {
    w.watched == WatchedAlive,
    w.monitor.state == Alive,
    w.supervisor.state == Alive,
    w.monitor.pendingMessage == NoMsg,
    val delivered = if (w.monitor.watchMode == Watch) PendingTerminated else PendingCustom
    w' = {
      ...w,
      watched: WatchedStopped,
      monitor: { ...w.monitor, pendingMessage: delivered },
    },
  }

  action monitorHandlesTerminated = all {
    w.monitor.state == Alive,
    w.monitor.pendingMessage == PendingTerminated,
    w.monitor.handler == HandlesTerminated,
    w' = {
      ...w,
      monitor: { ...w.monitor, pendingMessage: NoMsg },
      handledTerminations: w.handledTerminations + 1,
    },
  }

  action monitorUnhandledTerminated = all {
    w.monitor.state == Alive,
    w.monitor.pendingMessage == PendingTerminated,
    w.monitor.handler == Unhandled,
    if (w.mode == CurrentBug) {
      w' = {
        ...w,
        monitor: {
          ...w.monitor,
          pendingMessage: NoMsg,
          afterUnhandledRan: true,
        },
        unhandledPublished: w.unhandledPublished + 1,
      }
    } else {
      w' = {
        ...w,
        monitor: {
          ...w.monitor,
          state: Suspended,
          pendingMessage: NoMsg,
          pendingFailure: true,
        },
        deathPactFailures: w.deathPactFailures + 1,
      }
    },
  }

  action monitorUnhandledCustom = all {
    w.monitor.state == Alive,
    w.monitor.pendingMessage == PendingCustom,
    w' = {
      ...w,
      monitor: { ...w.monitor, pendingMessage: NoMsg },
      unhandledPublished: w.unhandledPublished + 1,
    },
  }

  action supervisorDecide = all {
    w.supervisor.state == Alive,
    not(w.supervisor.pendingEscalation),
    w.monitor.state == Suspended,
    w.monitor.pendingFailure,
    w.monitor.pendingDirective == NoDir,
    match w.supervisor.strategy {
      | CustomEscalate =>
        w' = {
          ...w,
          monitor: {
            ...w.monitor,
            pendingFailure: false,
          },
          supervisor: {
            ...w.supervisor,
            state: Suspended,
            pendingEscalation: true,
          },
          escalations: w.escalations + 1,
        }
      | CustomResume =>
        w' = {
          ...w,
          monitor: {
            ...w.monitor,
            pendingFailure: false,
            pendingDirective: DirResume,
          },
        }
      | CustomStop =>
        w' = {
          ...w,
          monitor: {
            ...w.monitor,
            pendingFailure: false,
            pendingDirective: DirStop,
          },
        }
      | CustomRestart =>
        if (w.supervisor.retriesLeft > 0) {
          w' = {
            ...w,
            monitor: {
              ...w.monitor,
              pendingFailure: false,
              pendingDirective: DirRestart,
            },
            supervisor: {
              ...w.supervisor,
              retriesLeft: w.supervisor.retriesLeft - 1,
            },
          }
        } else {
          w' = {
            ...w,
            monitor: {
              ...w.monitor,
              pendingFailure: false,
              pendingDirective: DirStop,
            },
          }
        }
      | Default =>
        if (w.mode == DefaultRestartsDeathPact and w.supervisor.retriesLeft > 0) {
          w' = {
            ...w,
            monitor: {
              ...w.monitor,
              pendingFailure: false,
              pendingDirective: DirRestart,
            },
            supervisor: {
              ...w.supervisor,
              retriesLeft: w.supervisor.retriesLeft - 1,
            },
          }
        } else {
          w' = {
            ...w,
            monitor: {
              ...w.monitor,
              pendingFailure: false,
              pendingDirective: DirStop,
            },
          }
        }
    },
  }

  // Parent supervisor (/user guardian with Default strategy) handles the escalated DeathPactException
  // by stopping the supervisor and its child monitor (Pekko FaultHandling.scala:218-232, dungeon/FaultHandling.scala:305-315).
  action parentSupervisorStop = all {
    w.supervisor.state == Suspended,
    w.supervisor.pendingEscalation,
    w.monitor.state == Suspended,
    w' = {
      ...w,
      supervisor: {
        ...w.supervisor,
        state: Stopped,
        pendingEscalation: false,
      },
      monitor: {
        ...w.monitor,
        state: Stopped,
      },
      pendingObserverNotify: true,
    },
  }

  action monitorResume = all {
    w.monitor.state == Suspended,
    w.monitor.pendingDirective == DirResume,
    w' = {
      ...w,
      // After resume, monitor watches a fresh target so subsequent DeathPact failures can be tested.
      watched: WatchedAlive,
      monitor: {
        ...w.monitor,
        state: Alive,
        pendingDirective: NoDir,
      },
      resumes: w.resumes + 1,
    },
  }

  action monitorRestart = all {
    w.monitor.state == Suspended,
    w.monitor.pendingDirective == DirRestart,
    w' = {
      ...w,
      // After restart, monitor watches a fresh target so subsequent DeathPact failures can be tested.
      watched: WatchedAlive,
      monitor: {
        ...w.monitor,
        state: Alive,
        pendingDirective: NoDir,
      },
      restarts: w.restarts + 1,
    },
  }

  action monitorStop = all {
    w.monitor.state == Suspended,
    w.monitor.pendingDirective == DirStop,
    w' = {
      ...w,
      monitor: {
        ...w.monitor,
        state: Stopped,
        pendingDirective: NoDir,
      },
      pendingObserverNotify: true,
    },
  }

  action notifyObserver = all {
    w.monitor.state == Stopped,
    w.pendingObserverNotify,
    w' = {
      ...w,
      observer: { receivedTerminated: true },
      pendingObserverNotify: false,
    },
  }

  action idle = all {
    or {
      w.monitor.state == Stopped and not(w.pendingObserverNotify),
      w.watched == WatchedStopped and w.monitor.state == Alive and w.monitor.pendingMessage == NoMsg,
    },
    w' = w,
  }

  action step = any {
    watchedTerminates,
    monitorHandlesTerminated,
    monitorUnhandledTerminated,
    monitorUnhandledCustom,
    supervisorDecide,
    parentSupervisorStop,
    monitorResume,
    monitorRestart,
    monitorStop,
    notifyObserver,
    idle,
  }

  // --- Broken transitions for negative control tests (NOT connected to step) ---

  // Defect (#219): unhandled(Terminated) publishes UnhandledMessage instead of raising DeathPactException.
  action monitorUnhandledTerminatedBugNoDeathPact = all {
    w.monitor.state == Alive,
    w.monitor.pendingMessage == PendingTerminated,
    w.monitor.handler == Unhandled,
    w' = {
      ...w,
      monitor: {
        ...w.monitor,
        pendingMessage: NoMsg,
        afterUnhandledRan: true,
      },
      unhandledPublished: w.unhandledPublished + 1,
    },
  }

  // Defect (#1868): CustomResume erroneously consumes the supervisor's restart retry budget.
  action supervisorDecideBugResumeConsumesRetry = all {
    w.supervisor.state == Alive,
    w.supervisor.strategy == CustomResume,
    w.monitor.state == Suspended,
    w.monitor.pendingFailure,
    w.monitor.pendingDirective == NoDir,
    w' = {
      ...w,
      monitor: {
        ...w.monitor,
        pendingFailure: false,
        pendingDirective: DirResume,
      },
      supervisor: {
        ...w.supervisor,
        retriesLeft: w.supervisor.retriesLeft - 1,
      },
    },
  }

  // Defect (#1868): CustomResume erroneously stops the monitor instead of resuming it.
  action supervisorDecideBugResumeStops = all {
    w.supervisor.state == Alive,
    w.supervisor.strategy == CustomResume,
    w.monitor.state == Suspended,
    w.monitor.pendingFailure,
    w.monitor.pendingDirective == NoDir,
    w' = {
      ...w,
      monitor: {
        ...w.monitor,
        pendingFailure: false,
        pendingDirective: DirStop,
      },
    },
  }

  // Defect (#1868): CustomEscalate erroneously restarts the monitor locally instead of escalating.
  action supervisorDecideBugEscalateRestartsLocally = all {
    w.supervisor.state == Alive,
    w.supervisor.strategy == CustomEscalate,
    w.monitor.state == Suspended,
    w.monitor.pendingFailure,
    w.monitor.pendingDirective == NoDir,
    w' = {
      ...w,
      monitor: {
        ...w.monitor,
        pendingFailure: false,
        pendingDirective: DirRestart,
      },
      supervisor: {
        ...w.supervisor,
        retriesLeft: w.supervisor.retriesLeft - 1,
      },
    },
  }

  // Defect (#1868): Parent supervisor stops the supervisor without stopping its child monitor.
  action parentSupervisorStopBugLeavesMonitorAlive = all {
    w.supervisor.state == Suspended,
    w.supervisor.pendingEscalation,
    w.monitor.state == Suspended,
    w' = {
      ...w,
      supervisor: {
        ...w.supervisor,
        state: Stopped,
        pendingEscalation: false,
      },
      monitor: {
        ...w.monitor,
        state: Alive,
      },
    },
  }

  // I1 (exclusivity): unhandled(Terminated) never publishes UnhandledMessage and never runs code after unhandled.
  val invI1Exclusivity =
    (w.monitor.watchMode == Watch implies w.unhandledPublished == 0)
      and not(w.monitor.afterUnhandledRan)

  // I2 (non-destructiveness): watchWith custom messages never trigger DeathPact or stop monitor/supervisor.
  val invI2WatchWithNonDestructive =
    w.monitor.watchMode == WatchWithCustom implies
      (w.deathPactFailures == 0 and w.monitor.state == Alive and w.supervisor.state == Alive and not(w.observer.receivedTerminated))

  // I3 (default Stop): Default strategy never restarts, resumes, or escalates on DeathPact.
  val invI3DefaultStopsDeathPact =
    w.supervisor.strategy == Default implies
      (w.restarts == 0 and w.resumes == 0 and w.escalations == 0
        and w.monitor.pendingDirective != DirRestart and w.monitor.pendingDirective != DirResume
        and w.supervisor.state == Alive)

  // I4 (stop propagation): Observer receives Terminated iff monitor stops (once notification is delivered).
  val invI4StopPropagation =
    (w.observer.receivedTerminated implies w.monitor.state == Stopped)
      and (w.monitor.state == Stopped implies (w.pendingObserverNotify or w.observer.receivedTerminated))

  // I5 (CustomRestart budget): CustomRestart restarts within budget and stops only when budget is exhausted.
  val invI5CustomRestartBudget =
    w.supervisor.strategy == CustomRestart implies all {
      w.restarts <= w.supervisor.maxRetries,
      w.supervisor.retriesLeft >= 0,
      w.supervisor.retriesLeft ==
        w.supervisor.maxRetries - w.restarts - (if (w.monitor.pendingDirective == DirRestart) 1 else 0),
      w.monitor.state == Stopped implies w.supervisor.retriesLeft == 0,
      w.resumes == 0,
      w.escalations == 0,
      w.supervisor.state == Alive,
    }

  // I6 (CustomResume): CustomResume keeps monitor alive without consuming retry budget or restarting/stopping/escalating.
  val invI6CustomResumePreservesBudget =
    w.supervisor.strategy == CustomResume implies all {
      w.supervisor.retriesLeft == w.supervisor.maxRetries,
      w.restarts == 0,
      w.escalations == 0,
      w.monitor.state != Stopped,
      w.monitor.pendingDirective != DirRestart,
      w.monitor.pendingDirective != DirStop,
      w.supervisor.state == Alive,
      not(w.observer.receivedTerminated),
      w.resumes + (if (w.monitor.pendingDirective == DirResume) 1 else 0)
        + (if (w.monitor.pendingFailure) 1 else 0) == w.deathPactFailures,
    }

  // I7 (CustomEscalate): CustomEscalate forwards DeathPactException to parent supervisor without local directive or budget use,
  // and parent Default strategy stops both supervisor and child monitor.
  val invI7CustomEscalatePropagatesToParent =
    w.supervisor.strategy == CustomEscalate implies all {
      w.restarts == 0,
      w.resumes == 0,
      w.monitor.pendingDirective == NoDir,
      w.supervisor.retriesLeft == w.supervisor.maxRetries,
      w.escalations <= 1,
      w.supervisor.pendingEscalation implies (w.supervisor.state == Suspended and w.monitor.state == Suspended and w.escalations == 1),
      w.supervisor.state == Stopped implies (w.monitor.state == Stopped and not(w.supervisor.pendingEscalation) and w.escalations == 1),
      w.monitor.state == Stopped implies w.supervisor.state == Stopped,
      w.escalations == 0 implies (w.supervisor.state == Alive and not(w.supervisor.pendingEscalation)),
    }

  val invariant = all {
    invI1Exclusivity,
    invI2WatchWithNonDestructive,
    invI3DefaultStopsDeathPact,
    invI4StopPropagation,
    invI5CustomRestartBudget,
    invI6CustomResumePreservesBudget,
    invI7CustomEscalatePropagatesToParent,
  }

  // --- Positive runs (covering all actions and I1-I7) ---

  run defaultStrategyStopsUnhandledTerminatedAndNotifiesObserverTest =
    initConfig(Fixed, Watch, Unhandled, Default, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .expect(invariant and w.deathPactFailures == 1 and w.unhandledPublished == 0 and w.monitor.state == Suspended)
      .then(supervisorDecide)
      .expect(invariant and w.monitor.pendingDirective == DirStop and w.restarts == 0)
      .then(monitorStop)
      .expect(invariant and w.monitor.state == Stopped and w.pendingObserverNotify)
      .then(notifyObserver)
      .expect(invariant and w.observer.receivedTerminated and not(w.pendingObserverNotify))

  run monitorHandlingTerminatedStaysAliveTest =
    initConfig(Fixed, Watch, HandlesTerminated, Default, 2)
      .then(watchedTerminates)
      .then(monitorHandlesTerminated)
      .expect(invariant and w.handledTerminations == 1 and w.deathPactFailures == 0
        and w.unhandledPublished == 0 and w.monitor.state == Alive and not(w.observer.receivedTerminated))

  run watchWithCustomUnhandledPublishesWithoutDeathPactTest =
    initConfig(Fixed, WatchWithCustom, Unhandled, Default, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledCustom)
      .expect(invariant and w.unhandledPublished == 1 and w.deathPactFailures == 0
        and w.monitor.state == Alive and not(w.observer.receivedTerminated))

  run customRestartRestartsWithinBudgetThenStopsTest =
    initConfig(Fixed, Watch, Unhandled, CustomRestart, 1)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecide)
      .expect(invariant and w.monitor.pendingDirective == DirRestart and w.supervisor.retriesLeft == 0)
      .then(monitorRestart)
      .expect(invariant and w.restarts == 1 and w.monitor.state == Alive and not(w.observer.receivedTerminated))
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecide)
      .expect(invariant and w.monitor.pendingDirective == DirStop)
      .then(monitorStop)
      .then(notifyObserver)
      .expect(invariant and w.restarts == 1 and w.monitor.state == Stopped and w.observer.receivedTerminated)

  run customStopStopsMonitorTest =
    initConfig(Fixed, Watch, Unhandled, CustomStop, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecide)
      .then(monitorStop)
      .then(notifyObserver)
      .expect(invariant and w.restarts == 0 and w.monitor.state == Stopped and w.observer.receivedTerminated)

  run customResumeResumesMonitorWithoutConsumingBudgetTest =
    initConfig(Fixed, Watch, Unhandled, CustomResume, 1)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecide)
      .expect(invariant and w.monitor.pendingDirective == DirResume and w.supervisor.retriesLeft == 1)
      .then(monitorResume)
      .expect(invariant and w.resumes == 1 and w.restarts == 0 and w.monitor.state == Alive
        and w.supervisor.retriesLeft == 1 and not(w.observer.receivedTerminated))
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecide)
      .then(monitorResume)
      .expect(invariant and w.resumes == 2 and w.restarts == 0 and w.monitor.state == Alive
        and w.supervisor.retriesLeft == 1 and not(w.observer.receivedTerminated))

  run customEscalateStopsSupervisorAndMonitorViaParentDefaultTest =
    initConfig(Fixed, Watch, Unhandled, CustomEscalate, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecide)
      .expect(invariant and w.escalations == 1 and w.supervisor.state == Suspended
        and w.supervisor.pendingEscalation and w.monitor.pendingDirective == NoDir
        and w.supervisor.retriesLeft == 2)
      .then(parentSupervisorStop)
      .expect(invariant and w.supervisor.state == Stopped and w.monitor.state == Stopped
        and not(w.supervisor.pendingEscalation) and w.pendingObserverNotify)
      .then(notifyObserver)
      .expect(invariant and w.observer.receivedTerminated and not(w.pendingObserverNotify)
        and w.restarts == 0 and w.resumes == 0)

  // --- Negative mutation runs (proving invariants are non-vacuous) ---

  run currentBugMutationViolatesI1Test =
    initConfig(CurrentBug, Watch, Unhandled, Default, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .expect(not(invI1Exclusivity) and not(invariant)
        and w.unhandledPublished == 1 and w.deathPactFailures == 0
        and w.monitor.afterUnhandledRan and w.monitor.state == Alive)

  run defaultRestartsDeathPactMutationViolatesI3Test =
    initConfig(DefaultRestartsDeathPact, Watch, Unhandled, Default, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecide)
      .expect(not(invI3DefaultStopsDeathPact) and not(invariant)
        and w.monitor.pendingDirective == DirRestart)
      .then(monitorRestart)
      .expect(not(invI3DefaultStopsDeathPact) and w.restarts == 1 and w.monitor.state == Alive)

  run negativeUnhandledTerminatedNoDeathPactViolatesI1Test =
    initConfig(Fixed, Watch, Unhandled, Default, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminatedBugNoDeathPact)
      .expect(not(invI1Exclusivity) and not(invariant)
        and w.unhandledPublished == 1 and w.deathPactFailures == 0)

  run negativeCustomResumeConsumesRetryViolatesI6Test =
    initConfig(Fixed, Watch, Unhandled, CustomResume, 1)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecideBugResumeConsumesRetry)
      .expect(not(invI6CustomResumePreservesBudget) and not(invariant)
        and w.supervisor.retriesLeft == 0)

  run negativeCustomResumeStopsMonitorViolatesI6Test =
    initConfig(Fixed, Watch, Unhandled, CustomResume, 1)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecideBugResumeStops)
      .expect(not(invI6CustomResumePreservesBudget) and not(invariant)
        and w.monitor.pendingDirective == DirStop)

  run negativeCustomEscalateRestartsLocallyViolatesI7Test =
    initConfig(Fixed, Watch, Unhandled, CustomEscalate, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecideBugEscalateRestartsLocally)
      .expect(not(invI7CustomEscalatePropagatesToParent) and not(invariant)
        and w.monitor.pendingDirective == DirRestart and w.escalations == 0)

  run negativeParentStopLeavesMonitorAliveViolatesI7Test =
    initConfig(Fixed, Watch, Unhandled, CustomEscalate, 2)
      .then(watchedTerminates)
      .then(monitorUnhandledTerminated)
      .then(supervisorDecide)
      .then(parentSupervisorStopBugLeavesMonitorAlive)
      .expect(not(invI7CustomEscalatePropagatesToParent) and not(invariant)
        and w.supervisor.state == Stopped and w.monitor.state == Alive)
}
