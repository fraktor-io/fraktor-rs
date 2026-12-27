// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Model-based tests that replay `specs/death_pact_supervision.qnt` traces
//! against a real system via `quint-connect`.
//!
//! The system of each trace: a supervisor under `/user` whose strategy is the
//! model's, its child the monitor, a target the monitor watches with `watch`
//! or `watch_with`, and an observer that watches the monitor. The monitor
//! either handles `Terminated` or hands every notice to `unhandled`.
//!
//! The real system runs a failure from its start to its end in one go, so the
//! actions of the model run like this:
//!
//! - `init`: a new system as above, run until idle.
//! - `watchedTerminates`: `ActorSystem::stop` of the target, then `run_until_idle`. Everything that
//!   follows from the stop happens here, and the recorders count it: `UnhandledMessage` events,
//!   `Error` events whose cause is `DeathPactException`, the notices the monitor handled, the
//!   monitor's `post_restart` calls, and the observer's `Terminated`.
//! - `monitorHandlesTerminated`, `monitorUnhandledTerminated`, `monitorUnhandledCustom`,
//!   `monitorResume`, `monitorRestart`, `notifyObserver`: each takes one recorded effect of its
//!   kind, if the system recorded one more than the driver has taken. `monitorUnhandledTerminated`
//!   takes a `DeathPactException` (logged as `Error` on Stop/Restart/Escalate or `Warning` on
//!   Resume) and marks the monitor suspended, or else an `UnhandledMessage`. `monitorResume` and
//!   `monitorRestart` also give the monitor a new target to watch, as the model does.
//! - `monitorStop`: marks the monitor stopped if the system terminated it.
//! - `supervisorDecide`: records escalation when `CustomEscalate` caused `/user` to terminate the
//!   supervisor; otherwise nothing to observe.
//! - `parentSupervisorStop`: marks both supervisor and monitor stopped if `/user` terminated them.
//! - `idle`: runs until idle, then takes every recorded effect and reads whether the monitor and
//!   supervisor are terminated, so an effect the model does not have shows up in the compared state.
//!
//! The compared state is the model's counters `unhandledPublished`,
//! `deathPactFailures`, `resumes`, `restarts`, `escalations`, and `handledTerminations`,
//! the monitor's and supervisor's `state`, and the observer's `receivedTerminated`. `pendingMessage`,
//! `pendingFailure`, `pendingDirective`, `retriesLeft`, `pendingEscalation`, `afterUnhandledRan`,
//! and `pendingObserverNotify` are steps inside one run of the real system and
//! are not compared.
//!
//! The spec's two broken modes are the negative controls: traces that start
//! from `initCurrentBug` (unhandled `Terminated` published as
//! `UnhandledMessage`) and `initDefaultRestartsDeathPact` (the default strategy
//! restarts on `DeathPactException`) must not replay.

use alloc::{format, string::String};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::supervision::{Directive, FailureKind, SupervisorStrategy},
  actor::{
    logging::{Error, LogEvent, Warning},
    Actor, ActorContext, Props, Terminated, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
  sync::Arc,
  tests::{assert_all_rejected, pick_enum, pick_i64, rejected_as_named_with_start, run_mbt, ChannelBoundary},
};

use crate::kernel::actor::supervision;
use crate::kernel::actor::supervision::ActorError;
use core::result;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/death_pact_supervision_contract.qnt";
const SEED: &str = "0x219";
const SAMPLES: usize = 60;
const STEPS: usize = 14;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum WatchMode {
  Watch,
  WatchWithCustom,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum HandlerMode {
  HandlesTerminated,
  Unhandled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Default,
  CustomRestart,
  CustomStop,
  CustomResume,
  CustomEscalate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum MonitorState {
  Alive,
  Suspended,
  Stopped,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct MonitorView {
  state: MonitorState,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SupervisorView {
  state: MonitorState,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ObserverView {
  #[serde(rename = "receivedTerminated")]
  received_terminated: bool,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct WorldView {
  monitor: MonitorView,
  supervisor: SupervisorView,
  observer: ObserverView,
  #[serde(rename = "unhandledPublished")]
  unhandled_published: i64,
  #[serde(rename = "deathPactFailures")]
  death_pact_failures: i64,
  resumes: i64,
  restarts: i64,
  escalations: i64,
  #[serde(rename = "handledTerminations")]
  handled_terminations: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct DeathPactState {
  w: WorldView,
}

/// What the system did, as the recorders saw it.
#[derive(Clone, Copy, Default)]
struct Effects {
  unhandled: i64,
  death_pacts: i64,
  handled: i64,
  resumes: i64,
  restarts: i64,
  observer_terminated: i64,
}

type Recorded = Arc<Mutex<Effects>>;

/// The custom notice the monitor registers with `watch_with`.
#[derive(PartialEq)]
struct CustomNotice;

/// Asks the monitor or the observer to watch the target.
struct WatchTarget(ActorRef);

struct Monitor {
  watch_mode: WatchMode,
  handler: HandlerMode,
  recorded: Recorded,
}

impl Actor for Monitor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(WatchTarget(target)) = message.downcast_ref::<WatchTarget>() {
      match self.watch_mode {
        | WatchMode::Watch => context.watch(target)?,
        | WatchMode::WatchWithCustom => context.watch_with(target, CustomNotice)?,
      };
      return Ok(());
    }
    if self.handler == HandlerMode::HandlesTerminated && message.is::<Terminated>() {
      self.recorded.lock().handled += 1;
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> result::Result<(), ActorError> {
    Ok(())
  }

  fn post_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
  ) -> result::Result<(), ActorError> {
    self.recorded.lock().restarts += 1;
    Ok(())
  }
}

/// Starts the monitor as its child, and hands it back through `monitor`.
struct Supervisor {
  strategy: SupervisorStrategy,
  monitor_props: Props,
  monitor: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Supervisor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let monitor = context.actor_of(self.monitor_props.clone(), "monitor").expect("the supervisor starts the monitor");
    *self.monitor.lock() = Some(monitor);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct Observer {
  recorded: Recorded,
}

impl Actor for Observer {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(WatchTarget(target)) = message.downcast_ref::<WatchTarget>() {
      context.watch(target)?;
    } else if message.is::<Terminated>() {
      self.recorded.lock().observer_terminated += 1;
    };
    Ok(())
  }
}

fn strategy(strategy: Strategy, max_retries: u32) -> SupervisorStrategy {
  let on_death_pact = |directive: Directive| {
    SupervisorStrategy::one_for_one(max_retries).with_decider(move |child, cause| match cause.kind() {
      | FailureKind::DeathPact => directive,
      | _ => SupervisorStrategy::default_decider(child, cause),
    })
  };
  match strategy {
    | Strategy::Default => SupervisorStrategy::default_strategy(),
    | Strategy::CustomRestart => on_death_pact(Directive::Restart),
    | Strategy::CustomStop => on_death_pact(Directive::Stop),
    | Strategy::CustomResume => on_death_pact(Directive::Resume),
    | Strategy::CustomEscalate => on_death_pact(Directive::Escalate),
  }
}

struct World {
  system: ActorSystem,
  supervisor: ActorRef,
  monitor: ActorRef,
  target: ActorRef,
  recorded: Recorded,
}

impl World {
  fn new(watch_mode: WatchMode, handler: HandlerMode, supervisor_strategy: SupervisorStrategy) -> Self {
    let mut system = ActorSystem::new("DeathPactMbt", Arc::new(ChannelBoundary::new()));
    let recorded: Recorded = Arc::new(Mutex::new(Effects::default()));

    let sink = recorded.clone();
    let events = system.function_ref("death-pact-events", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<UnhandledMessage>() {
        sink.lock().unhandled += 1;
      } else if let Some(error) = message.downcast_ref::<Error>() {
        if error.cause_name() == Some("DeathPactException") {
          sink.lock().death_pacts += 1;
        }
      } else if let Some(warning) = message.downcast_ref::<Warning>() {
        if warning.message().is_some_and(|text| text.starts_with("Monitored actor [")) {
          let mut effects = sink.lock();
          effects.death_pacts += 1;
          effects.resumes += 1;
        }
      }
    });
    for class in [EventClass::of::<UnhandledMessage>(), EventClass::of::<Error>(), EventClass::of::<Warning>()] {
      assert!(system.event_stream().subscribe(Some(events.clone()), class));
    }

    let monitor_recorded = recorded.clone();
    let monitor_props = Props::new(move || Monitor { watch_mode, handler, recorded: monitor_recorded.clone() });
    let started = Arc::new(Mutex::new(None));
    let handed_back = started.clone();
    let supervisor = system.actor_of(Props::new(move || Supervisor {
      strategy: supervisor_strategy.clone(),
      monitor_props: monitor_props.clone(),
      monitor: handed_back.clone(),
    }));
    system.run_until_idle();
    let monitor = started.lock().clone().expect("the monitor started");

    let observer_recorded = recorded.clone();
    let observer = system.actor_of(Props::new(move || Observer { recorded: observer_recorded.clone() }));
    let dead_letters = system.dead_letters();
    observer.tell(WatchTarget(monitor.clone()), dead_letters);
    let target = system.actor_of(Props::empty());
    let mut world = Self { system, supervisor, monitor, target, recorded };
    world.watch_target();
    world
  }

  fn watch_target(&mut self) {
    self.monitor.tell(WatchTarget(self.target.clone()), self.system.dead_letters());
    self.system.run_until_idle();
  }

  fn recorded(&self) -> Effects {
    *self.recorded.lock()
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

#[derive(Default)]
struct DeathPactDriver {
  world: Option<World>,
  /// The recorded effects the replay has taken so far.
  taken: Effects,
  strategy: Option<Strategy>,
  monitor_state: Option<MonitorState>,
  supervisor_state: Option<MonitorState>,
  escalations: i64,
}

impl DeathPactDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init").into())
  }

  fn init(&mut self, step: &dyn StepView) -> Result {
    let watch_mode: WatchMode = pick_enum(step, "watchMode")?;
    let handler: HandlerMode = pick_enum(step, "handler")?;
    let strategy_kind: Strategy = pick_enum(step, "strategy")?;
    let max_retries = u32::try_from(pick_i64(step, "maxRetries")?)?;
    self.world = None;
    self.world = Some(World::new(watch_mode, handler, strategy(strategy_kind, max_retries)));
    self.taken = Effects::default();
    self.strategy = Some(strategy_kind);
    self.monitor_state = Some(MonitorState::Alive);
    self.supervisor_state = Some(MonitorState::Alive);
    self.escalations = 0;
    Ok(())
  }

  fn effects(&mut self) -> Result<Effects> {
    Ok(self.world()?.recorded())
  }
}

impl State<DeathPactDriver> for DeathPactState {
  fn from_driver(driver: &DeathPactDriver) -> Result<Self> {
    let state = driver.monitor_state.ok_or_else(|| io::Error::other("no monitor before init"))?;
    let supervisor_state = driver.supervisor_state.ok_or_else(|| io::Error::other("no supervisor before init"))?;
    let taken = driver.taken;
    Ok(Self {
      w: WorldView {
        monitor: MonitorView { state },
        supervisor: SupervisorView { state: supervisor_state },
        observer: ObserverView { received_terminated: taken.observer_terminated > 0 },
        unhandled_published: taken.unhandled,
        death_pact_failures: taken.death_pacts,
        resumes: taken.resumes,
        restarts: taken.restarts,
        escalations: driver.escalations,
        handled_terminations: taken.handled,
      },
    })
  }
}

impl ReplayDriver for DeathPactDriver {
  type State = DeathPactState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" | "initCurrentBug" | "initDefaultRestartsDeathPact" => self.init(step)?,
      | "watchedTerminates" => {
        let world = self.world()?;
        let target = world.target.clone();
        world.system.stop(&target);
        world.system.run_until_idle();
      },
      | "monitorHandlesTerminated" => {
        if self.effects()?.handled > self.taken.handled {
          self.taken.handled += 1;
        }
      },
      | "monitorUnhandledTerminated" => {
        let effects = self.effects()?;
        if effects.death_pacts > self.taken.death_pacts {
          self.taken.death_pacts += 1;
          self.monitor_state = Some(MonitorState::Suspended);
        } else if effects.unhandled > self.taken.unhandled {
          self.taken.unhandled += 1;
        }
      },
      | "monitorUnhandledCustom" => {
        if self.effects()?.unhandled > self.taken.unhandled {
          self.taken.unhandled += 1;
        }
      },
      | "supervisorDecide" => {
        if self.strategy == Some(Strategy::CustomEscalate) {
          let world = self.world()?;
          if world.system.is_actor_terminated(&world.supervisor) {
            self.supervisor_state = Some(MonitorState::Suspended);
            self.escalations += 1;
          }
        }
      },
      | "parentSupervisorStop" => {
        let world = self.world()?;
        if world.system.is_actor_terminated(&world.supervisor) && world.system.is_actor_terminated(&world.monitor) {
          self.supervisor_state = Some(MonitorState::Stopped);
          self.monitor_state = Some(MonitorState::Stopped);
        }
      },
      | "monitorResume" => {
        if self.effects()?.resumes > self.taken.resumes {
          self.taken.resumes += 1;
          self.monitor_state = Some(MonitorState::Alive);
          let world = self.world()?;
          world.target = world.system.actor_of(Props::empty());
          world.watch_target();
        }
      },
      | "monitorRestart" => {
        if self.effects()?.restarts > self.taken.restarts {
          self.taken.restarts += 1;
          self.monitor_state = Some(MonitorState::Alive);
          let world = self.world()?;
          world.target = world.system.actor_of(Props::empty());
          world.watch_target();
        }
      },
      | "monitorStop" => {
        let world = self.world()?;
        if world.system.is_actor_terminated(&world.monitor) {
          self.monitor_state = Some(MonitorState::Stopped);
        }
      },
      | "notifyObserver" => {
        if self.effects()?.observer_terminated > self.taken.observer_terminated {
          self.taken.observer_terminated += 1;
        }
      },
      | "idle" => {
        let world = self.world()?;
        world.system.run_until_idle();
        let stopped = world.system.is_actor_terminated(&world.monitor);
        let sup_stopped = world.system.is_actor_terminated(&world.supervisor);
        let recorded = world.recorded();
        self.taken = recorded;
        self.monitor_state = Some(if stopped { MonitorState::Stopped } else { MonitorState::Alive });
        self.supervisor_state = Some(if sup_stopped { MonitorState::Stopped } else { MonitorState::Alive });
      },
      | other => return Err(io::Error::other(format!("unexpected death pact action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DeathPactDriver {
  type State = DeathPactState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

// The broken mode `init` must be rejected where `differs(model, rust)` holds:
// on what the rule it breaks decides (#979).
fn assert_rust_rejects(init: &str, differs: fn(&DeathPactState, &DeathPactState) -> bool) {
  let config = Config {
    test_name: format!("death_pact_supervision_{init}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: Some(String::from(init)),
      step: None,
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named_with_start(
    init,
    DeathPactDriver::default(),
    None,
    differs,
    |step| matches!(step.action_taken(), "init" | "initCurrentBug" | "initDefaultRestartsDeathPact"),
    Some(SAMPLES),
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn death_pact_supervision_matches_quint_spec() {
  run_mbt("death_pact_supervision_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, DeathPactDriver::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_publish_an_unhandled_terminated() {
  // The real system raises DeathPactException instead.
  assert_rust_rejects("initCurrentBug", |model, rust| model.w.unhandled_published != rust.w.unhandled_published);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_where_the_default_strategy_restarts_on_death_pact() {
  // The real default strategy stops the monitor.
  assert_rust_rejects("initDefaultRestartsDeathPact", |model, rust| model.w.monitor.state != rust.w.monitor.state);
}
