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

//! Unit tests for what a machine's constructor leaves for the actor's start
//! (#1209, #1426): the order of the constructor's timer starts against an
//! over-limit start and a failed `initialize`, `initialize` called after the
//! actor started, a start made while the actor runs, and `LoggingFSM`
//! enabled after the start.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::time::Duration;

use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::fsm::FsmTimeout;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::fsm::StateTimeout;
use crate::kernel::actor::fsm::SubscribeTransitionCallBack;
use crate::kernel::actor::fsm::FSM_TIMER_MAX_DELAY;
use crate::kernel::actor::logging::{Debug, LogEvent, LogLevel};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::test_support::fsm::FsmHandle;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, HeldPayloads};

use crate::kernel::actor::supervision::ActorError;
use fraktor_actor_port::Clock;

const LONG: Duration = Duration::from_secs(60);
const NOWHERE: i32 = 9;

type Log = Arc<Mutex<Vec<String>>>;

fn reason_name(reason: &FsmStopReason) -> &'static str {
  match reason {
    | FsmStopReason::Normal => "Normal",
    | FsmStopReason::Shutdown => "Shutdown",
    | FsmStopReason::Failure(_) => "Failure",
  }
}

fn over_limit() -> Duration {
  FSM_TIMER_MAX_DELAY + Duration::from_millis(10)
}

fn machine(initial: i32, log: &Log) -> Fsm<i32, i32> {
  let mut fsm: Fsm<i32, i32> = Fsm::new();
  fsm.start_with(initial, 0);
  fsm
    .when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| Some(FsmState::stay()));
  let log = log.clone();
  fsm.on_termination(move |_context, reason, _state, _data| log.lock().push(String::from(reason_name(reason))));
  fsm
}

struct Run {
  system: ActorSystem,
  actor: ActorRef,
  handle: FsmHandle<i32, i32>,
  log: Log,
}

impl Run {
  fn spawn(build: impl Fn(&Log) -> Fsm<i32, i32> + Send + Sync + 'static) -> Self {
    let mut system = ActorSystem::new("FsmConstruction", Arc::new(ChannelBoundary::new()));
    let log = Log::default();
    let handle = FsmHandle::new();
    let (machine_log, machine_handle) = (log.clone(), handle.clone());
    let actor = system.actor_of(Props::new(move || {
      let mut fsm = build(&machine_log);
      fsm.attach_handle(machine_handle.clone());
      fsm
    }));
    system.run_until_idle();
    Self { system, actor, handle, log }
  }

  fn calls(&self) -> Vec<String> {
    self.log.lock().clone()
  }
}

impl Drop for Run {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

// Pekko's `startTimer` schedules each timer at its call, so a timer the
// constructor started before a start the scheduler rejects stays scheduled
// when the constructor fails; the rejected one and anything after it never
// happen.
#[test]
fn an_over_limit_start_keeps_the_timers_started_before_it() {
  let run = Run::spawn(|log| {
    let mut fsm = machine(1, log);
    fsm.start_single_timer("A", Message::new("a"), LONG);
    fsm.start_single_timer("B", Message::new("b"), over_limit());
    fsm.start_single_timer("C", Message::new("c"), LONG);
    fsm
  });
  assert!(run.system.is_actor_terminated(&run.actor), "the start fails as the constructor does");
  assert!(run.handle.is_timer_active("A"), "A reached the scheduler");
  assert!(!run.handle.is_timer_active("B"));
  assert!(!run.handle.is_timer_active("C"));
  assert!(run.calls().is_empty(), "no handler hears a constructor failure");
}

// `initialize()` on a missing state has already called the handler when a
// later start throws.
#[test]
fn a_failed_initialize_before_an_over_limit_start_is_heard_once() {
  let run = Run::spawn(|log| {
    let mut fsm = machine(NOWHERE, log);
    fsm.initialize();
    fsm.start_single_timer("U", Message::new("u"), LONG);
    fsm.start_single_timer("B", Message::new("b"), over_limit());
    fsm
  });
  assert!(run.system.is_actor_terminated(&run.actor));
  assert_eq!(run.calls(), ["Failure"]);
  assert!(run.handle.is_timer_active("U"), "U was started after initialize and before the rejected start");
}

// An over-limit start before `initialize()` fails the constructor, so the
// failed initialize never happens and no handler hears it.
#[test]
fn an_over_limit_start_before_a_failed_initialize_fails_the_start_alone() {
  let run = Run::spawn(|log| {
    let mut fsm = machine(NOWHERE, log);
    fsm.start_single_timer("B", Message::new("b"), over_limit());
    fsm.initialize();
    fsm
  });
  assert!(run.system.is_actor_terminated(&run.actor), "the over-limit start still fails the start");
  assert!(run.calls().is_empty());
}

// A failed `initialize()` keeps the reason, so the stop that follows ends no
// timer: one started after it stays, as Pekko's `terminate` returns early.
#[test]
fn a_stop_after_a_failed_initialize_leaves_the_later_timers() {
  let mut run = Run::spawn(|log| {
    let mut fsm = machine(NOWHERE, log);
    fsm.initialize();
    fsm.start_single_timer("U", Message::new("u"), LONG);
    fsm
  });
  let actor = run.actor.clone();
  run.system.stop(&actor);
  run.system.run_until_idle();
  assert_eq!(run.calls(), ["Failure"]);
  assert!(run.handle.is_timer_active("U"));
}

type MachineCall = Box<dyn Fn(&mut Fsm<i32, i32>) + Send>;

/// An actor that wraps a machine and calls its methods around it, as an FSM
/// subclass calls `initialize` and the timer methods from `preStart` and
/// from its own code.
struct Wrapper {
  fsm: Fsm<i32, i32>,
  initialize_in_pre_start: bool,
  after_pre_start: Option<MachineCall>,
}

/// Asks a [`Wrapper`] to start the timer `T` with this message.
struct Arm(Message);

impl Actor for Wrapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.pre_start(context)?;
    if let Some(after) = &self.after_pre_start {
      after(&mut self.fsm);
    }
    if self.initialize_in_pre_start {
      self.fsm.initialize();
    };
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Arm(timer)) = message.downcast_ref() {
      self.fsm.start_single_timer("T", timer.clone(), LONG);
      return Ok(());
    }
    self.fsm.receive(context, message)
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.post_stop_with_context(context)
  }
}

fn spawn_wrapper(
  system: &mut ActorSystem,
  initial: i32,
  initialize_in_pre_start: bool,
  log: &Log,
  handle: &FsmHandle<i32, i32>,
) -> ActorRef {
  let (log, handle) = (log.clone(), handle.clone());
  let actor = system.actor_of(Props::new(move || {
    let mut fsm = machine(initial, &log);
    fsm.attach_handle(handle.clone());
    Wrapper { fsm, initialize_in_pre_start, after_pre_start: None }
  }));
  system.run_until_idle();
  actor
}

// Pekko allows `initialize()` in `preStart`; a missing state is reported at
// the next message the machine receives.
#[test]
fn initialize_after_the_start_reports_a_missing_state() {
  let mut system = ActorSystem::new("FsmConstruction", Arc::new(ChannelBoundary::new()));
  let (log, handle) = (Log::default(), FsmHandle::new());
  let actor = spawn_wrapper(&mut system, NOWHERE, true, &log, &handle);
  // A subscription: an ordinary message in a missing state would fail the
  // actor, as Pekko's `processEvent` does.
  actor.tell(SubscribeTransitionCallBack(system.dead_letters()), system.dead_letters());
  system.run_until_idle();
  assert_eq!(*log.lock(), ["Failure"]);
  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(*log.lock(), ["Failure"], "the recorded reason keeps the stop from calling it again");
  drop(system.terminate());
}

// A start made while the actor runs, outside a state function, reaches the
// scheduler at its call, as Pekko's `startTimer` schedules.
#[test]
fn a_start_while_running_reaches_the_scheduler_at_its_call() {
  let mut system = ActorSystem::new("FsmConstruction", Arc::new(ChannelBoundary::new()));
  let (log, handle, timers) = (Log::default(), FsmHandle::new(), HeldPayloads::default());
  let actor = spawn_wrapper(&mut system, 1, false, &log, &handle);
  actor.tell(Arm(Message::new(timers.make("T"))), system.dead_letters());
  system.run_until_idle();
  assert!(handle.is_timer_active("T"));
  assert_eq!(timers.still_held(), BTreeSet::from(["T"]), "the scheduler holds the timer's message");
  system.stop(&actor);
  system.run_until_idle();
  assert!(timers.still_held().is_empty(), "the end of the machine takes the reservation back");
  drop(system.terminate());
}

fn spawn_with(
  system: &mut ActorSystem,
  build: impl Fn(&Log) -> Fsm<i32, i32> + Send + Sync + 'static,
  after_pre_start: impl Fn(&mut Fsm<i32, i32>) + Send + Sync + 'static,
  log: &Log,
  handle: &FsmHandle<i32, i32>,
) -> ActorRef {
  let (log, handle, after) = (log.clone(), handle.clone(), Arc::new(after_pre_start));
  let actor = system.actor_of(Props::new(move || {
    let mut fsm = build(&log);
    fsm.attach_handle(handle.clone());
    let after = after.clone();
    let after = Box::new(move |fsm: &mut Fsm<i32, i32>| after(fsm));
    Wrapper { fsm, initialize_in_pre_start: false, after_pre_start: Some(after) }
  }));
  system.run_until_idle();
  actor
}

/// How many debug lines tell of the timer `T` that a machine starts while it
/// runs. `before` and `after` change the machine before and after its start.
fn debug_lines_of_a_start(before: fn(&mut Fsm<i32, i32>), after: fn(&mut Fsm<i32, i32>)) -> usize {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_fsm(true));
  let mut system = ActorSystem::with_setup("FsmConstruction", Arc::new(ChannelBoundary::new()), setup);
  let lines = Log::default();
  let recorded = lines.clone();
  let recorder = system.function_ref("debug", move |_: Option<&ActorRef>, message: Message| {
    if let Some(event) = message.downcast_ref::<Debug>() {
      recorded.lock().push(event.message().expect("a debug event carries a message").to_string());
    }
  });
  let stream = system.event_stream();
  stream.set_log_level(LogLevel::Debug);
  assert!(stream.subscribe(Some(recorder), EventClass::of::<Debug>()));
  let build = move |log: &Log| {
    let mut fsm = machine(1, log);
    before(&mut fsm);
    fsm
  };
  let actor = spawn_with(&mut system, build, after, &Log::default(), &FsmHandle::new());
  actor.tell(Arm(Message::new("t")), system.dead_letters());
  system.run_until_idle();
  drop(system.terminate());
  let lines = lines.lock();
  lines.iter().filter(|line| line.starts_with("setting timer 'T'")).count()
}

// Pekko's `LoggingFSM` reads `pekko.actor.debug.fsm` once, when the instance is
// built (`FSM.scala:969`). A machine made a `LoggingFSM` after its actor
// started keeps what the start read.
#[test]
fn enabling_logging_after_the_start_keeps_the_debug_setting() {
  assert_eq!(debug_lines_of_a_start(Fsm::enable_logging_fsm, |_| {}), 1);
  assert_eq!(debug_lines_of_a_start(|_| {}, Fsm::enable_logging_fsm), 0);
}

// A cancel made after the start, before a failed `initialize()`, takes back
// the reservation of a timer the constructor started, as Pekko's `cancelTimer`
// cancels it at its call.
#[test]
fn a_cancel_before_a_late_failed_initialize_takes_back_the_reservation() {
  let mut system = ActorSystem::new("FsmConstruction", Arc::new(ChannelBoundary::new()));
  let (log, handle, timers) = (Log::default(), FsmHandle::new(), HeldPayloads::default());
  let reserved = Arc::new(Mutex::new(BTreeSet::new()));
  let (made, held, seen) = (timers.clone(), timers.clone(), reserved.clone());
  let actor = spawn_with(
    &mut system,
    move |log| {
      let mut fsm = machine(NOWHERE, log);
      fsm.start_single_timer("T", Message::new(made.make("T")), LONG);
      fsm
    },
    move |fsm| {
      *seen.lock() = held.still_held();
      fsm.cancel_timer("T");
      fsm.initialize();
    },
    &log,
    &handle,
  );
  assert_eq!(*reserved.lock(), BTreeSet::from(["T"]), "the start of the actor reserved the timer");
  assert!(timers.still_held().is_empty(), "the cancel took the reservation back");
  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(*log.lock(), ["Failure"]);
  drop(system.terminate());
}

#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock()
  }
}

/// A machine whose initial state times out after `LONG`. It logs each timeout
/// that it hears and arms no other timer then.
fn timed_machine(log: &Log) -> Fsm<i32, i32> {
  let mut fsm: Fsm<i32, i32> = Fsm::new();
  fsm.start_with(1, 0);
  let heard = log.clone();
  fsm.when_with_state_timeout(
    1,
    Some(LONG),
    move |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _: &i32| {
      if event.is::<StateTimeout>() {
        heard.lock().push(String::from("StateTimeout"));
      }
      Some(FsmState::stay().for_max(FsmTimeout::Infinite))
    },
  );
  let log = log.clone();
  fsm.on_termination(move |_context, reason, _state, _data| log.lock().push(String::from(reason_name(reason))));
  fsm.initialize();
  fsm
}

// Each `initialize()` runs `makeTransition`, which puts its reservation in the
// place of the one before and does not cancel that one (`FSM.scala:901-911`).
// No message came between the two, so both timeouts count.
#[test]
fn a_second_initialize_arms_beside_the_first() {
  let mut system = ActorSystem::new("FsmConstruction", Arc::new(ChannelBoundary::new()));
  let clock = Arc::new(HandClock::default());
  system.set_clock(clock.clone());
  let log = Log::default();
  let actor = spawn_with(&mut system, timed_machine, Fsm::initialize, &log, &FsmHandle::new());
  actor.tell(SubscribeTransitionCallBack(system.dead_letters()), system.dead_letters());
  system.run_until_idle();
  *clock.0.lock() += LONG * 2;
  system.run_until_idle();
  assert_eq!(*log.lock(), ["StateTimeout", "StateTimeout"]);
  drop(system.terminate());
}

// A failed `initialize()` after the start cancels the state timer that the
// earlier initial transition armed, as Pekko's `terminate` does at the call
// (`FSM.scala:939`). The slot of the timer stays as it is.
#[test]
fn a_late_failed_initialize_cancels_the_state_timer() {
  let mut system = ActorSystem::new("FsmConstruction", Arc::new(ChannelBoundary::new()));
  let clock = Arc::new(HandClock::default());
  system.set_clock(clock.clone());
  let (log, handle) = (Log::default(), FsmHandle::new());
  let fails_again = |fsm: &mut Fsm<i32, i32>| {
    fsm.start_with(NOWHERE, 0);
    fsm.initialize();
  };
  let actor = spawn_with(&mut system, timed_machine, fails_again, &log, &handle);
  assert!(handle.is_state_timer_active(), "the initial transition armed the state timer");
  *clock.0.lock() += LONG * 2;
  system.run_until_idle();
  assert!(log.lock().is_empty(), "the first message to the machine reports the failure, so none has come");
  actor.tell(SubscribeTransitionCallBack(system.dead_letters()), system.dead_letters());
  system.run_until_idle();
  assert_eq!(*log.lock(), ["Failure"]);
  assert!(handle.is_state_timer_active(), "`terminate` leaves `timeoutFuture` as it is");
  drop(system.terminate());
}
