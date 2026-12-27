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

//! Regression tests for #2509: debug logging of dropped timer ticks and
//! dropped child failures matching Apache Pekko v2.0.0
//! (`TimerSchedulerImpl.scala:133-159`, `FaultHandling.scala:305-325`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::SchedulerSettings, ActorSystem},
    dispatch_settings::DispatchSettings,
    logging::{Debug, LogEvent, LogLevel},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  dispatch::{DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};

const TICK: Duration = Duration::from_millis(10);

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new() -> Self {
    Self { nanos: AtomicU64::new(0) }
  }

  fn advance(&self, delta: Duration) {
    self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::AcqRel);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

#[derive(Clone, Copy)]
enum Action {
  Cancel,
  Replace,
  RestartWithSameKey,
}

struct TimerActor {
  action: Action,
}

impl Actor for TimerActor {
  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    context.timers().start_single_timer("tick", Message::new("new-instance"), Duration::from_secs(60))?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>() {
      | Some(&"arm") => {
        context.timers().start_single_timer("tick", Message::new("first"), Duration::from_millis(20))?;
      },
      | Some(&"act") => match self.action {
        | Action::Cancel => {
          context.timers().cancel("tick");
        },
        | Action::Replace => {
          context.timers().start_single_timer("tick", Message::new("second"), Duration::from_secs(60))?;
        },
        | Action::RestartWithSameKey => {
          return Err(ActorError::message("boom"));
        },
      },
      | _ => {},
    }
    Ok(())
  }
}

struct RestartParent {
  action: Action,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for RestartParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let action = self.action;
    let child = context.actor_of(Props::new(move || TimerActor { action }), "child").unwrap();
    *self.child_slot.lock().unwrap() = Some(child);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(10)
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn collect_debug_events(action: Action, log_level: LogLevel) -> Vec<(String, String)> {
  let logs: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
  let clock = Arc::new(ManualClock::new());
  let mut dispatch = DispatchSettings::new();
  dispatch.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  // No dispatcher prerequisites, so the scheduler has no thread of its own and
  // the test alone steps the wheel (#3044).
  let setup = ActorSystemSetup::empty()
    .with_setup(dispatch)
    .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32))
    .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "ticks",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );

  let sink = Arc::clone(&logs);
  let listener = system.function_ref("debug-listener", move |_, message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      sink.lock().unwrap().push((debug.log_source().to_owned(), debug.message().unwrap_or_default().to_owned()));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Debug>());
  system.event_stream().set_log_level(log_level);

  let child_slot = Arc::new(Mutex::new(None));
  let slot_for_parent = Arc::clone(&child_slot);
  let _parent = system.actor_of(Props::new(move || RestartParent { action, child_slot: Arc::clone(&slot_for_parent) }));
  system.run_until_idle();

  let child = child_slot.lock().unwrap().clone().expect("child must start");
  child.tell("arm", system.dead_letters());
  system.run_until_idle();

  // Queue "act" ahead of the timer tick, then advance the virtual clock so the
  // timer tick lands in the mailbox behind "act" before either is handled.
  child.tell("act", system.dead_letters());
  for _ in 0..5 {
    clock.advance(TICK);
    while matches!(system.advance_scheduler_tick(), TickOutcome::Advanced) {}
  }
  system.run_until_idle();

  let collected = logs.lock().unwrap().clone();
  collected
}

#[test]
fn classic_timer_logs_removed_tick_at_debug_level() {
  let events = collect_debug_events(Action::Cancel, LogLevel::Debug);
  assert!(
    events.iter().any(|(src, msg)| {
      src == "TimerScheduler(fraktor://ticks)" && msg == "Received timer [tick] that has been removed, discarding"
    }),
    "expected removed-timer debug log, got: {events:?}"
  );
}

#[test]
fn classic_timer_logs_old_generation_tick_at_debug_level() {
  let events = collect_debug_events(Action::Replace, LogLevel::Debug);
  assert!(
    events.iter().any(|(src, msg)| {
      src == "TimerScheduler(fraktor://ticks)"
        && msg == "Received timer [tick] from old generation [1], expected generation [2], discarding"
    }),
    "expected old-generation debug log, got: {events:?}"
  );
}

#[test]
fn classic_timer_logs_old_restarted_instance_tick_at_debug_level() {
  let events = collect_debug_events(Action::RestartWithSameKey, LogLevel::Debug);
  assert!(
    events.iter().any(|(src, msg)| {
      src == "TimerScheduler(fraktor://ticks)" && msg == "Received timer [tick] from old restarted instance, discarding"
    }),
    "expected old-restarted-instance debug log, got: {events:?}"
  );
}

#[test]
fn classic_timer_does_not_log_discarded_tick_above_debug_level() {
  let events = collect_debug_events(Action::Cancel, LogLevel::Info);
  assert!(
    !events.iter().any(|(src, _)| src.starts_with("TimerScheduler(")),
    "expected no TimerScheduler debug log at Info level, got: {events:?}"
  );
}
