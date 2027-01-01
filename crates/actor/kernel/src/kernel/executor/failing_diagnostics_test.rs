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

//! A failure whose value panics in its drop, on a host that panics while the error that reports it
//! asks for the time (#3991).
//!
//! Two panics at once end the process. So the value must be safe before the report begins.

extern crate std;

use alloc::boxed::Box;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::cell::Cell;
use core::ops::ControlFlow;
use core::time::Duration;
use std::panic::panic_any;
use std::sync::Mutex;

use fraktor_actor_port::supervision::RunOutcome;

use super::{catching_executor, Executor};
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::actor::Props;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::{EventClass, EventStreamBus};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{with_wait_hook, UnwindCatcher, WaitHook};

const CLOCK_FAILS: &str = "the clock of the host fails (expected)";
const DROP_FAILS: &str = "the drop of the value fails (expected)";

/// Panics in its drop.
struct Unruly;

impl Drop for Unruly {
  fn drop(&mut self) {
    panic_any(DROP_FAILS);
  }
}

/// A clock that panics once, as the next error is made.
#[derive(Default)]
struct FailingClock(Cell<bool>);

impl WaitHook for FailingClock {
  fn wait_time(&self, now: Duration) -> Duration {
    assert!(!self.0.take(), "{CLOCK_FAILS}");
    now
  }

  fn before_sleep(&self, max: Duration) -> Duration {
    max
  }
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<String>>>);

impl EventSink for Logs {
  fn publish(&self, event: &dyn LogEvent) {
    self.0.lock().unwrap().push(event.message().unwrap_or_default().into());
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A system with a log, and the clock of this thread for `body`.
fn with_failing_clock<R>(name: &str, body: impl FnOnce(&Executor, &Cell<bool>) -> R) -> (R, Vec<String>) {
  let executor = catching_executor(name);
  let logs = Logs::default();
  executor.set_event_sink(Arc::new(logs.clone()));
  let clock = Rc::new(FailingClock::default());
  let fails = Rc::clone(&clock);
  let result = with_wait_hook(clock, || body(&executor, &fails.0));
  let logs = logs.0.lock().unwrap().clone();
  (result, logs)
}

/// The publication has no catch in Pekko, so the run ends and the uncaught exception handler logs
/// what came out of it (`Mailbox.scala:333-345`, `ActorSystem.scala:875-880`).
#[test]
fn a_host_that_fails_at_the_report_of_a_lost_system_message_ends_the_run() {
  let (drained, logs) = with_failing_clock("LostMessage", |executor, fails| {
    let bus = EventStreamBus::new();
    executor.set_dead_letter_bus(bus.downgrade());
    let listener = executor.function_ref("listener", |_, _| panic_any(Unruly));
    bus.subscribe(Some(listener), EventClass::of::<DeadLetter>());
    fails.set(true);
    let drained = executor.drain_to_dead_letters(SystemMessage::Suspend, executor.dead_letters());
    assert!(!fails.get(), "the error has asked for the time");
    drained
  });

  assert!(matches!(drained, ControlFlow::Break(())), "the rest of the messages is lost");
  assert_eq!(logs.len(), 1, "{logs:?}");
  assert!(logs[0].starts_with("Uncaught error from thread ["), "{logs:?}");
}

/// The actor stops all the same (`dungeon/FaultHandling.scala:236-245`).
#[test]
fn a_host_that_fails_at_the_report_of_an_emergency_stop_does_not_keep_the_actor() {
  let (is_there, logs) = with_failing_clock("EmergencyStop", |executor, fails| {
    let actor = executor.try_spawn_user(Props::empty(), None).unwrap();
    executor.run_until_idle();
    let mailbox = executor.mailbox_of(&actor).expect("the actor is alive");
    let thrown = RunOutcome::Failed { message: None, cause_type: "Unruly", payload: Some(Box::new(Unruly)) };
    fails.set(true);
    mailbox.with_cell_mut(|cell| executor.stop_in_emergency(cell, &mailbox, "the failure", thrown, &UnwindCatcher));
    assert!(!fails.get(), "the error has asked for the time");
    executor.run_until_idle();
    executor.has_entry(&actor)
  });

  assert!(!is_there, "the actor has stopped");
  assert_eq!(logs, [DROP_FAILS], "the error is lost, and the panic of the value is not");
}
