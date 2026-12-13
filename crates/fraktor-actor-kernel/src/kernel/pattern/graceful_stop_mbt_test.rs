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

//! Replays the runs of `specs/graceful_stop.qnt` against a real
//! `graceful_stop` of an actor in a real actor system (#1649).
//!
//! The target is an actor that counts the stop messages it receives and does
//! not stop on them, so that `TargetStops` (a `PoisonPill`), the deadline, and
//! other messages to the temporary watcher come in the order of the run. The
//! system logs its death watch (`DebugSettings::with_lifecycle`), and the
//! target's `now watched by` and `no longer watched by` lines are the Watch
//! that added the temporary watcher and the Unwatch that removed it. Right
//! after `Start`, another reference watches the temporary watcher, so the
//! watcher's `Terminated` shows when the stop settles even after the caller
//! dropped it. The deadline is on the manual ask timer, so
//! `Expire` moves the clock past it and runs the timer's decision, with
//! nobody reading the stop. The state is read after the system has handled
//! each step, the logs and the armed deadline before the result, because
//! reading an expired stop expires it.

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::time::Duration;

use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as MbtResult, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{Debug, LogEvent};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, DebugSettings, IllegalStateException, PoisonPill, Props, Terminated};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::pattern::graceful_stop::graceful_stop_on;
use crate::kernel::pattern::{AskError, GracefulStopFuture};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  advance_manual_clock, armed_decisions, assert_rejects_run_mutants, retire_manual_decisions, run_due_decisions,
  sync_manual_clock_to_host, ChannelBoundary, RunMutant, MANUAL_ASK_TIMER,
};

const SPEC: &str = "../../crates/fraktor-actor/specs/graceful_stop.qnt";
const SEED: &str = "0x1649";
const RUNS: [&str; 7] = [
  "stopTest",
  "alreadyStoppedTest",
  "otherReplyTest",
  "foreignTerminatedTest",
  "expireTest",
  "unreadExpireTest",
  "unreadStopTest",
];
/// The stop's timeout on the manual clock.
const TIMEOUT: Duration = Duration::from_secs(1);
/// How far `Expire` moves the manual clock: past the deadline, with room for
/// the real time between syncing the clock and taking the deadline.
const EXPIRE_BY: Duration = Duration::from_secs(3600);
/// The wait limit for reading a stop that has completed. A wait reads its
/// limit on the host's clock, so a limit short of the manual clock's reading
/// would hide a stop that timed out on it.
const READ_LIMIT: Duration = Duration::from_secs(3600);

/// The stop message, which the target counts and does not stop on.
#[derive(Clone)]
struct Linger;

/// What the target has seen and whether it has stopped.
#[derive(Default)]
struct TargetLog {
  stop_messages: usize,
  stopped: bool,
}

struct Target(Arc<Mutex<TargetLog>>);

impl Actor for Target {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Linger>().is_some() {
      self.0.lock().stop_messages += 1;
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.lock().stopped = true;
    Ok(())
  }
}

/// The death watch lines the system logged about the target.
#[derive(Default)]
struct WatchLog {
  watched: Vec<String>,
  unwatched: usize,
}

struct Fixture {
  system: ActorSystem,
  target: ActorRef,
  target_log: Arc<Mutex<TargetLog>>,
  watch_log: Arc<Mutex<WatchLog>>,
  stop: Option<GracefulStopFuture>,
  dropped: bool,
  /// The `Terminated` of the temporary watcher that a watcher of it got.
  ref_ends: Arc<Mutex<usize>>,
}

impl Fixture {
  fn new() -> Self {
    retire_manual_decisions();
    sync_manual_clock_to_host();
    let setup = ActorSystemSetup::empty().and(DebugSettings::defaults().with_lifecycle(true));
    let mut system = ActorSystem::with_setup("GracefulStopMBT", Arc::new(ChannelBoundary::new()), setup);
    let target_log = Arc::new(Mutex::new(TargetLog::default()));
    let log = target_log.clone();
    let target = system.actor_of(Props::new(move || Target(log.clone())));
    let watch_log = Arc::new(Mutex::new(WatchLog::default()));
    let source = target.path().to_string();
    let lines = watch_log.clone();
    let listener = system.function_ref("watchLog", move |_sender: Option<&ActorRef>, message: Message| {
      let Some(event) = message.downcast_ref::<Debug>() else {
        return;
      };
      if event.log_source() != source {
        return;
      }
      if let Some(watcher) = event.message().and_then(|text| text.strip_prefix("now watched by ")) {
        lines.lock().watched.push(watcher.to_string());
      } else if event.message().is_some_and(|text| text.starts_with("no longer watched by ")) {
        lines.lock().unwatched += 1;
      }
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Debug>()));
    system.run_until_idle();
    Self { system, target, target_log, watch_log, stop: None, dropped: false, ref_ends: Arc::new(Mutex::new(0)) }
  }

  fn start(&mut self) {
    self.stop = Some(graceful_stop_on(&self.target, TIMEOUT, Message::new(Linger), MANUAL_ASK_TIMER));
  }

  /// Watches the temporary watcher from another reference, which gets the
  /// watcher's `Terminated` once the stop has settled, read or not.
  fn watch_the_watcher(&mut self) -> MbtResult {
    self.system.run_until_idle();
    let watcher = self.watcher()?;
    let ends = self.ref_ends.clone();
    let watched_path = watcher.path().to_string();
    let probe = self.system.function_ref("refWatcher", move |_sender: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<Terminated>().is_some_and(|ended| ended.target().path().to_string() == watched_path) {
        *ends.lock() += 1;
      }
    });
    drop(watcher.send_system_message(SystemMessage::Watch { watchee: watcher.clone(), watcher: probe }));
    Ok(())
  }

  fn stop_target(&mut self) {
    self.target.tell(PoisonPill, self.target.no_sender());
  }

  /// The temporary watcher, resolved from the path the target logged it
  /// under.
  fn watcher(&self) -> MbtResult<ActorRef> {
    let watched = self.watch_log.lock().watched.first().cloned();
    let watched = watched.ok_or_else(|| IllegalStateException::new("the target was never watched".into()))?;
    let path = watched.trim_start_matches("Actor[").trim_end_matches(']');
    let path = path.split('#').next().unwrap_or(path);
    let path = ActorPath::from_string(path)
      .ok_or_else(|| IllegalStateException::new(format!("unreadable watcher path {watched}")))?;
    Ok(self.system.resolve_actor_ref(&path))
  }

  fn step(&mut self, action: &str) -> MbtResult {
    match action {
      | "Start" => {
        self.start();
        self.watch_the_watcher()?;
      },
      | "StartStopped" => {
        self.stop_target();
        self.system.run_until_idle();
        self.start();
      },
      | "TargetStops" => self.stop_target(),
      | "OtherReply" => self.watcher()?.tell("not a Terminated", self.target.no_sender()),
      | "ForeignTerminated" => {
        let other = self.system.function_ref("other", |_sender: Option<&ActorRef>, _message: Message| {});
        self.watcher()?.tell(Terminated::new(other, true, false), self.target.no_sender());
      },
      | "Expire" => {
        advance_manual_clock(EXPIRE_BY);
        run_due_decisions();
      },
      | "DropFuture" => {
        drop(self.stop.take());
        self.dropped = true;
      },
      | other => return Err(IllegalStateException::new(format!("unexpected graceful stop action {other}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn observe(&self) -> MbtResult<StopState> {
    let (target_alive, stop_messages) = {
      let log = self.target_log.lock();
      (!log.stopped, log.stop_messages)
    };
    let (watches, unwatches) = {
      let log = self.watch_log.lock();
      (log.watched.len(), log.unwatched)
    };
    let deadline_armed = armed_decisions() > 0;
    let outcome = match (&self.stop, self.dropped) {
      | (_, true) => Outcome::Unread,
      | (None, false) => Outcome::Pending,
      | (Some(stop), false) if !stop.is_completed() => Outcome::Pending,
      | (Some(stop), false) => match stop.try_await_result(READ_LIMIT) {
        | Ok(true) => Outcome::Stopped,
        | Ok(false) => Outcome::NotStopped,
        | Err(AskError::AskTimedOut(_)) => Outcome::TimedOut,
        | Err(other) => return Err(IllegalStateException::new(format!("unexpected stop result {other:?}")).into()),
      },
    };
    Ok(StopState {
      outcome,
      target_alive,
      watched: target_alive && watches > unwatches,
      unwatches,
      stop_messages,
      deadline_armed,
      ref_ends: *self.ref_ends.lock(),
    })
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Stopped,
  NotStopped,
  TimedOut,
  Unread,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct StopState {
  outcome: Outcome,
  target_alive: bool,
  watched: bool,
  unwatches: usize,
  stop_messages: usize,
  deadline_armed: bool,
  ref_ends: usize,
}

#[derive(Default)]
struct StopDriver(Option<Fixture>);

impl Driver for StopDriver {
  type State = StopState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> MbtResult {
    if step.action_taken == "Init" {
      self.0 = Some(Fixture::new());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.step(&step.action_taken)
  }
}

impl State<StopDriver> for StopState {
  fn from_driver(driver: &StopDriver) -> MbtResult<Self> {
    driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.observe()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_graceful_stop_follows_each_run_of_its_model() {
  let mut failures = Vec::new();
  for run in RUNS {
    let config = TestRunner {
      test_name: run.to_string(),
      gen_config: TestConfig {
        spec: SPEC.to_string(),
        main: None,
        test: run.to_string(),
        max_samples: Some(1),
        seed: SEED.to_string(),
      },
    };
    if let Err(error) = run_test(StopDriver::default(), config) {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real graceful stop does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls: each mutant breaks one rule of the model, and the real
// graceful stop rejects the run it changes, at the step it changes and on
// the field the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_graceful_stop_rejects_each_mutant_of_its_model() {
  let unwatches: fn(&StopState, &StopState) -> bool = |model, rust| model.unwatches != rust.unwatches;
  let armed: fn(&StopState, &StopState) -> bool = |model, rust| model.deadline_armed != rust.deadline_armed;
  let outcome: fn(&StopState, &StopState) -> bool = |model, rust| model.outcome != rust.outcome;
  let ref_ends: fn(&StopState, &StopState) -> bool = |model, rust| model.ref_ends != rust.ref_ends;
  let mutants: [RunMutant<'_, StopState>; 8] = [
    // A completed stop keeps its deadline armed.
    RunMutant {
      name: "settle-keeps-deadline",
      from: "      deadlineArmed: false,\n      refEnds:",
      to: "      deadlineArmed: r.deadlineArmed,\n      refEnds:",
      run: "otherReplyTest",
      at: "OtherReply",
      differs: armed,
    },
    // Any other message completes the stop without unwatching the target.
    RunMutant {
      name: "other-reply-keeps-watch",
      from: "transition(settle(s, settled, NotStopped), nextSettled(settled, NotStopped), OtherReply)",
      to: "transition({ ...s, outcome: shown(s, NotStopped), watched: false, deadlineArmed: false }, nextSettled(settled, NotStopped), OtherReply)",
      run: "otherReplyTest",
      at: "OtherReply",
      differs: unwatches,
    },
    // The deadline fails the stop without unwatching the target.
    RunMutant {
      name: "expiry-keeps-watch",
      from: "transition(settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire)",
      to: "transition(if (settled != Pending) s else { ...s, outcome: shown(s, TimedOut), watched: false, deadlineArmed: false }, nextSettled(settled, TimedOut), Expire)",
      run: "unreadExpireTest",
      at: "Expire",
      differs: unwatches,
    },
    // A Terminated of another actor counts as the target's.
    RunMutant {
      name: "foreign-terminated-stops",
      from: "transition(settle(s, settled, NotStopped), nextSettled(settled, NotStopped), ForeignTerminated)",
      to: "transition(settle(s, settled, Stopped), nextSettled(settled, Stopped), ForeignTerminated)",
      run: "foreignTerminatedTest",
      at: "ForeignTerminated",
      differs: outcome,
    },
    // The deadline still fails a stop the target's Terminated completed.
    RunMutant {
      name: "expiry-after-stop",
      from: "transition(settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire)",
      to: "transition(if (settled == Stopped) { ...s, outcome: shown(s, TimedOut) } else settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire)",
      run: "stopTest",
      at: "Expire",
      differs: outcome,
    },
    // Dropping the unread stop cancels its deadline, so nobody unwatches.
    RunMutant {
      name: "drop-cancels-deadline",
      from: "transition({ ...s, outcome: Unread }, settled, DropFuture)",
      to: "transition({ ...s, outcome: Unread, deadlineArmed: false }, settled, DropFuture)",
      run: "unreadExpireTest",
      at: "DropFuture",
      differs: armed,
    },
    // The path of the ref does not resolve to it, so a message sent to that
    // path never reaches the ref (the system before #1649 resolved no child
    // of `/temp`).
    RunMutant {
      name: "unresolved-watcher",
      from: "transition(settle(s, settled, NotStopped), nextSettled(settled, NotStopped), OtherReply)",
      to: "transition(s, settled, OtherReply)",
      run: "otherReplyTest",
      at: "OtherReply",
      differs: outcome,
    },
    // After the caller dropped the stop, the deadline decides the result of
    // a ref the target's Terminated already completed, a second time.
    RunMutant {
      name: "expiry-after-drop-decides-again",
      from: "transition(settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire)",
      to: "transition(if (settled != Pending) { ...s, refEnds: s.refEnds + 1 } else settle(s, settled, TimedOut), TimedOut, Expire)",
      run: "unreadStopTest",
      at: "Expire",
      differs: ref_ends,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, StopDriver::default);
}
