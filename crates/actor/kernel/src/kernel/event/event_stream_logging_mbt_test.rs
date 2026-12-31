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

//! Model-based tests that replay `specs/event_stream_logging.qnt` traces
//! against a real [`EventStream`] via `quint-connect`.
//!
//! Each trace gets a stream made from a system, one default logger started at
//! the trace's initial level, and an observer of `Debug` events. A single
//! thread drives the two contexts of the model, so the driver names each
//! context to the stream's logging guard itself and runs the steps of
//! `set_log_level` from this module, which sits inside `event_stream`:
//!
//! - `setEnter(c, lvl)`: `logging_guard.try_enter_as(c)`, then `logging_setup()` and
//!   `level_changes(..)`. A refusal fails the replay: the model only enters when the guard is free
//!   or `c` holds it.
//! - `setApply(c)`: `change_logger_subscriptions` for the next change of the innermost call of `c`.
//! - `setStore(c)`: saves the call's level, then drops its entry.
//! - `fwdStart(f)`: `start_unhandled_message_forwarder()`.
//!
//! The compared state is read from what the stream does, not from its fields
//! alone: `level` (the saved level), `subs` (the levels whose events reach the
//! logger when one event of each level is published), `forwarders` (the
//! `Debug` events one `UnhandledMessage` turns into), and `stuck` (whether the
//! guard refused the context that holds it).
//!
//! The negative controls replay the spec's broken steps against the same
//! driver. A call the guard refuses waits, so it changes nothing; a second
//! forwarder start changes nothing; a holder that enters again is let in.

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet, VecDeque},
  format,
  string::String,
  vec::Vec,
};
use std::sync::mpsc;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::super::EventStream;
use crate::kernel::event::event_stream_logging::level_changes;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::{
    logging::{Debug, Error, Info, InitializeLogger, LogLevel, LoggerInitialized, Warning},
    UnhandledMessage,
  },
  event::{EventClass, EventLogLevel},
  message::Message,
  sync::{Arc, Entered, ReentrantCell},
  tests::{assert_all_rejected, pick_i64, rejected_as_named_with_start, run_mbt, ChannelBoundary},
};

use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/event_stream_logging_impl.qnt";
const SEED: &str = "0x1225";
const SAMPLES: usize = 80;
const STEPS: usize = 20;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct EventStreamLoggingState {
  level: i64,
  subs: BTreeSet<i64>,
  stuck: bool,
  forwarders: i64,
}

fn level_of(id: i64) -> Result<LogLevel> {
  match id {
    | 1 => Ok(LogLevel::Error),
    | 2 => Ok(LogLevel::Warning),
    | 3 => Ok(LogLevel::Info),
    | 4 => Ok(LogLevel::Debug),
    | other => Err(io::Error::other(format!("level `{other}` out of range")).into()),
  }
}

fn id_of(level: LogLevel) -> i64 {
  match level {
    | LogLevel::Off => i64::from(i32::MIN),
    | LogLevel::Error => 1,
    | LogLevel::Warning => 2,
    | LogLevel::Info => 3,
    | LogLevel::Debug => 4,
  }
}

fn context_of(c: i64) -> Result<usize> {
  usize::try_from(c).map_err(|_| io::Error::other(format!("context `{c}` out of range")).into())
}

struct World {
  _system: ActorSystem,
  stream: EventStream,
  /// The stream's logging guard, kept for as long as the replay holds entries.
  guard: &'static ReentrantCell<()>,
  logged: mpsc::Receiver<i64>,
  debugs: mpsc::Receiver<()>,
  recipient: ActorRef,
}

impl World {
  fn new(start: LogLevel) -> Self {
    let mut system = ActorSystem::new("EventStreamLoggingMbt", Arc::new(ChannelBoundary::new()));
    let stream = EventStream::new(system.downgrade(), false);
    let (logged_to, logged) = mpsc::channel();
    let logger = system.function_ref("logger", move |from: Option<&ActorRef>, message: Message| {
      if message.is::<InitializeLogger>() {
        if let Some(asker) = from {
          asker.tell(LoggerInitialized, asker.no_sender());
        }
        return;
      }
      let level = if message.is::<Error>() {
        1
      } else if message.is::<Warning>() {
        2
      } else if message.is::<Info>() {
        3
      } else if message.is::<Debug>() {
        4
      } else {
        return;
      };
      match logged_to.send(level) {
        | Ok(()) | Err(_) => {},
      }
    });
    let (debugs_to, debugs) = mpsc::channel();
    let observer = system.function_ref("debugObserver", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<Debug>() {
        match debugs_to.send(()) {
          | Ok(()) | Err(_) => {},
        }
      }
    });
    let recipient = system.function_ref("unhandledRecipient", |_: Option<&ActorRef>, _: Message| {});
    stream.subscribe(Some(observer), EventClass::of::<Debug>());
    stream.start_default_loggers(&[logger], start).expect("the loggers start");
    let guard: &'static ReentrantCell<()> = Box::leak(Box::new(stream.logging_guard.clone()));
    Self { _system: system, stream, guard, logged, debugs, recipient }
  }

  /// The levels whose events reach the logger.
  fn subs(&self) -> BTreeSet<i64> {
    while self.logged.try_recv().is_ok() {}
    let source = || String::from("EventStreamLoggingMbt");
    self.stream.publish(Error::new(source(), 0, "error"));
    self.stream.publish(Warning::new(source(), 0, "warning"));
    self.stream.publish(Info::new(source(), 0, "info"));
    self.stream.publish(Debug::new(source(), 0, "debug"));
    self.logged.try_iter().collect()
  }

  /// The forwarders that turn one unhandled message into a `Debug`.
  fn forwarders(&self) -> i64 {
    while self.debugs.try_recv().is_ok() {}
    self.stream.publish(UnhandledMessage::new("unhandled", self.recipient.clone(), self.recipient.clone()));
    i64::try_from(self.debugs.try_iter().count()).unwrap_or(i64::MAX)
  }
}

/// One `set_log_level` call in progress: its entry into the guard and the
/// changes it has left to make.
struct Call {
  _entered: Entered<'static, ()>,
  target: LogLevel,
  loggers: Vec<ActorRef>,
  changes: VecDeque<(EventLogLevel, bool)>,
}

#[derive(Default)]
struct EventStreamLoggingDriver {
  /// The calls of each context, outermost first.
  calls: BTreeMap<i64, Vec<Call>>,
  stuck: bool,
  world: Option<World>,
}

impl EventStreamLoggingDriver {
  fn world(&self) -> Result<&World> {
    self.world.as_ref().ok_or_else(|| io::Error::other("no stream before init").into())
  }

  fn init(&mut self, start: i64) -> Result {
    self.calls.clear();
    self.stuck = false;
    self.world = None;
    self.world = Some(World::new(level_of(start)?));
    Ok(())
  }

  /// Enters the guard for `c` and reads what the call changes; `None` when
  /// the guard refuses `c`.
  fn try_enter(&mut self, c: i64, lvl: i64) -> Result<bool> {
    let target = level_of(lvl)?;
    let context = context_of(c)?;
    let world = self.world()?;
    let Some(entered) = world.guard.try_enter_as(Some(context)) else {
      return Ok(false);
    };
    let (previous, loggers) = world.stream.logging_setup();
    let changes = level_changes(previous, target).into_iter().collect();
    let call = Call { _entered: entered, target, loggers, changes };
    self.calls.entry(c).or_default().push(call);
    Ok(true)
  }

  fn set_enter(&mut self, c: i64, lvl: i64) -> Result {
    if self.try_enter(c, lvl)? {
      Ok(())
    } else {
      Err(io::Error::other(format!("the guard refused context `{c}`, which the model lets in")).into())
    }
  }

  /// The innermost call of `c` makes its next change; a context with no
  /// call (one the guard made wait) changes nothing.
  fn set_apply(&mut self, c: i64) -> Result {
    let Some(call) = self.calls.get_mut(&c).and_then(|calls| calls.last_mut()) else {
      return Ok(());
    };
    let Some((level, subscribe)) = call.changes.pop_front() else {
      return Err(io::Error::other(format!("the call of context `{c}` has no change left")).into());
    };
    let loggers = call.loggers.clone();
    let world = self.world.as_ref().ok_or_else(|| io::Error::other("no stream before init"))?;
    world.stream.change_logger_subscriptions(&loggers, level, subscribe);
    Ok(())
  }

  /// The innermost call of `c` saves its level and leaves the guard; a
  /// context with no call changes nothing.
  fn set_store(&mut self, c: i64) -> Result {
    let Some(call) = self.calls.get_mut(&c).and_then(Vec::pop) else {
      return Ok(());
    };
    self.world()?.stream.store_log_level(call.target);
    drop(call);
    Ok(())
  }

  fn start_forwarder(&mut self) -> Result {
    self.world()?.stream.start_unhandled_message_forwarder();
    Ok(())
  }
}

impl State<EventStreamLoggingDriver> for EventStreamLoggingState {
  fn from_driver(driver: &EventStreamLoggingDriver) -> Result<Self> {
    let world = driver.world()?;
    let level = world.stream.log_level().map_or(0, id_of);
    Ok(Self { level, subs: world.subs(), stuck: driver.stuck, forwarders: world.forwarders() })
  }
}

impl ReplayDriver for EventStreamLoggingDriver {
  type State = EventStreamLoggingState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    // Only the initial state picks `level0`. When a trace ends in a deadlock,
    // quint names that state after the step action instead of `init`.
    if step.nondet_pick("level0").is_some() {
      return self.init(pick_i64(step, "level0")?);
    }
    match step.action_taken() {
      | "setEnter" => self.set_enter(pick_i64(step, "c")?, pick_i64(step, "lvl")?),
      | "setApply" => self.set_apply(pick_i64(step, "c")?),
      | "setStore" | "bugStore" => self.set_store(pick_i64(step, "c")?),
      | "fwdStart" | "bugFwdMark" => self.start_forwarder(),
      // The broken steps. A call the guard refuses waits and changes nothing;
      // a holder that enters again is let in, or the replay records that it
      // was made to wait for itself.
      | "bugEnter" => self.try_enter(pick_i64(step, "c")?, pick_i64(step, "lvl")?).map(|_| ()),
      | "bugEnterSelfWait" => {
        let entered = self.try_enter(pick_i64(step, "c")?, pick_i64(step, "lvl")?)?;
        self.stuck |= !entered;
        Ok(())
      },
      | "bugFwdCheck" => Ok(()),
      | other => Err(io::Error::other(format!("unexpected event stream logging action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for EventStreamLoggingDriver {
  type State = EventStreamLoggingState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

// The broken step `step` must be rejected where `differs(model, rust)` holds:
// on what the rule it breaks decides (#979).
fn assert_rust_rejects(step: &str, differs: fn(&EventStreamLoggingState, &EventStreamLoggingState) -> bool) {
  let config = Config {
    test_name: format!("event_stream_logging_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named_with_start(
    step,
    EventStreamLoggingDriver::default(),
    None,
    differs,
    |step| step.nondet_pick("level0").is_some(),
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
fn event_stream_logging_matches_quint_spec() {
  run_mbt(
    "event_stream_logging_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    EventStreamLoggingDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_change_the_level_without_the_guard() {
  // The context the guard makes wait does not change the subscriptions or
  // the saved level the model lets it change.
  assert_rust_rejects("stepBugSplitLocks", |model, rust| (model.level, &model.subs) != (rust.level, &rust.subs));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_whose_holder_waits_for_itself() {
  assert_rust_rejects("stepBugNonReentrant", |model, rust| model.stuck != rust.stuck);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_start_two_forwarders() {
  assert_rust_rejects("stepBugForwarderSplit", |model, rust| model.forwarders != rust.forwarders);
}
