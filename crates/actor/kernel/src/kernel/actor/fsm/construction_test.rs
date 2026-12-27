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

//! Unit tests for what a machine does from outside its handlers (#1209, #1426,
//! #2761): `initialize` in the constructor and later, the order of the
//! constructor's timer starts against a refused start and a failed
//! `initialize`, a start made while the actor runs, and `LoggingFSM`.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::format;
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
use crate::kernel::actor::fsm::FSM_TIMER_MAX_DELAY;
use crate::kernel::actor::logging::{Debug, LogEvent, LogLevel};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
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

type Machine = Fsm<i32, i32>;
type Log = Arc<Mutex<Vec<String>>>;
type Payloads = HeldPayloads<&'static str>;

fn over_limit() -> Duration {
  FSM_TIMER_MAX_DELAY + Duration::from_millis(10)
}

fn reason_name(reason: &FsmStopReason) -> &'static str {
  match reason {
    | FsmStopReason::Normal => "Normal",
    | FsmStopReason::Shutdown => "Shutdown",
    | FsmStopReason::Failure(_) => "Failure",
  }
}

/// Has `fsm` stay in `state` for every event and log a timeout it hears there.
fn stays_in(fsm: &mut Machine, state: i32, timeout: Option<Duration>, log: &Log) {
  let log = log.clone();
  fsm.when_with_state_timeout(
    state,
    timeout,
    move |_context: &mut ActorContext<'_>, view: &FsmView<i32>, event: &Message, _: &i32| {
      if event.is::<StateTimeout>() {
        log.lock().push(format!("timeout in {}", view.state_name()));
      }
      Ok(Some(FsmState::stay().for_max(FsmTimeout::Infinite)))
    },
  );
}

fn logs_moves(fsm: &mut Machine, name: &'static str, log: &Log) {
  let log = log.clone();
  fsm.on_transition(move |_context, from, to| log.lock().push(format!("{name} {from}->{to}")));
}

fn logs_end(fsm: &mut Machine, log: &Log) {
  let log = log.clone();
  fsm.on_termination(move |_context, reason, _state, _data| log.lock().push(String::from(reason_name(reason))));
}

/// A machine that starts in `initial` and knows only state 1.
fn machine(context: &ActorContext<'_>, initial: i32, log: &Log) -> Machine {
  let mut fsm = Fsm::new(context);
  fsm.start_with(initial, 0);
  stays_in(&mut fsm, 1, None, log);
  logs_end(&mut fsm, log);
  fsm
}

/// A machine that starts in state 1, which times out after `LONG`.
fn timed_machine(context: &ActorContext<'_>, log: &Log) -> Machine {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, 0);
  stays_in(&mut fsm, 1, Some(LONG), log);
  logs_end(&mut fsm, log);
  fsm
}

#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock()
  }
}

type MachineCall = Box<dyn Fn(&mut Machine, &mut ActorContext<'_>) + Send>;

/// An actor that wraps a machine and calls its methods around it, as an FSM
/// subclass calls `initialize` and the timer methods from `preStart` and
/// from its own code.
struct Wrapper {
  fsm: Machine,
  in_pre_start: MachineCall,
}

/// Asks a [`Wrapper`] to start the timer `T` with this message.
struct Arm(Message);

/// Asks a [`Wrapper`] to call `initialize`.
struct Initialize;

impl Actor for Wrapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.pre_start(context)?;
    (self.in_pre_start)(&mut self.fsm, context);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Arm(timer)) = message.downcast_ref() {
      self.fsm.start_single_timer("T", timer.clone(), LONG)?;
      return Ok(());
    }
    if message.is::<Initialize>() {
      self.fsm.initialize(context)?;
      return Ok(());
    }
    self.fsm.receive(context, message)
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.post_stop_with_context(context)
  }
}

/// One machine in a system whose time the test moves.
struct Run {
  system: ActorSystem,
  clock: Arc<HandClock>,
  actor: ActorRef,
  handle: FsmHandle<i32, i32>,
  log: Log,
}

impl Run {
  fn spawn(build: impl Fn(&mut ActorContext<'_>, &Log) -> Machine + Send + Sync + 'static) -> Self {
    Self::spawn_with(build, |_fsm, _context| {})
  }

  fn spawn_with(
    build: impl Fn(&mut ActorContext<'_>, &Log) -> Machine + Send + Sync + 'static,
    in_pre_start: impl Fn(&mut Machine, &mut ActorContext<'_>) + Send + Sync + 'static,
  ) -> Self {
    let clock = Arc::new(HandClock::default());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
    let system = ActorSystem::with_setup("FsmConstruction", Arc::new(ChannelBoundary::new()), setup);
    Self::spawn_in(system, clock, build, in_pre_start)
  }

  fn spawn_in(
    mut system: ActorSystem,
    clock: Arc<HandClock>,
    build: impl Fn(&mut ActorContext<'_>, &Log) -> Machine + Send + Sync + 'static,
    in_pre_start: impl Fn(&mut Machine, &mut ActorContext<'_>) + Send + Sync + 'static,
  ) -> Self {
    let (log, handle, in_pre_start) = (Log::default(), FsmHandle::new(), Arc::new(in_pre_start));
    let (machine_log, machine_handle) = (log.clone(), handle.clone());
    let actor = system.actor_of(Props::with_context(move |context| {
      let mut fsm = build(context, &machine_log);
      fsm.attach_handle(machine_handle.clone());
      let in_pre_start = in_pre_start.clone();
      Wrapper { fsm, in_pre_start: Box::new(move |fsm, context| in_pre_start(fsm, context)) }
    }));
    system.run_until_idle();
    Self { system, clock, actor, handle, log }
  }

  fn send<M: Send + Sync + 'static>(&mut self, message: M) {
    self.actor.tell(message, self.system.dead_letters());
    self.system.run_until_idle();
  }

  fn stop(&mut self) {
    self.system.stop(&self.actor);
    self.system.run_until_idle();
  }

  fn pass(&mut self, time: Duration) {
    *self.clock.0.lock() += time;
    self.system.run_until_idle();
  }

  fn has_failed_to_start(&self) -> bool {
    self.system.is_actor_terminated(&self.actor)
  }

  fn heard(&self) -> Vec<String> {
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
  let timers = Payloads::default();
  let made = timers.clone();
  let run = Run::spawn(move |context, log| {
    let mut fsm = machine(context, 1, log);
    fsm.start_single_timer("A", Message::new(made.make("A")), LONG).expect("the scheduler takes the timer");
    fsm
      .start_single_timer("B", Message::new(made.make("B")), over_limit())
      .expect("the constructor passes the refusal on");
    fsm.start_single_timer("C", Message::new(made.make("C")), LONG).expect("the scheduler takes the timer");
    fsm
  });
  assert!(run.has_failed_to_start(), "the start fails as the constructor does");
  assert_eq!(timers.still_held(), BTreeSet::from(["A"]), "the scheduler holds the timer started before");
  assert!(run.heard().is_empty(), "no handler hears a constructor failure");
}

// `initialize()` on a missing state has already called the handler when a
// later start throws.
#[test]
fn a_failed_initialize_before_an_over_limit_start_is_heard_once() {
  let timers = Payloads::default();
  let made = timers.clone();
  let run = Run::spawn(move |context, log| {
    let mut fsm = machine(context, NOWHERE, log);
    fsm.start_single_timer("T", Message::new(made.make("T")), LONG).expect("the scheduler takes the timer");
    fsm.initialize(context).expect("the machine enters its first state");
    fsm.start_single_timer("U", Message::new(made.make("U")), LONG).expect("the scheduler takes the timer");
    fsm
      .start_single_timer("B", Message::new(made.make("B")), over_limit())
      .expect("the constructor passes the refusal on");
    fsm
  });
  assert!(run.has_failed_to_start());
  assert_eq!(run.heard(), ["Failure"]);
  assert_eq!(timers.still_held(), BTreeSet::from(["U"]), "`initialize` ended T, and nothing ended U");
}

// An over-limit start before `initialize()` fails the constructor, so the
// failed initialize never happens and no handler hears it.
#[test]
fn an_over_limit_start_before_a_failed_initialize_fails_the_start_alone() {
  let run = Run::spawn(|context, log| {
    let mut fsm = machine(context, NOWHERE, log);
    fsm.start_single_timer("B", Message::new("b"), over_limit()).expect("the constructor passes the refusal on");
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  assert!(run.has_failed_to_start(), "the over-limit start still fails the start");
  assert!(run.heard().is_empty());
}

// A failed `initialize()` keeps the reason, so the stop that follows ends no
// timer: one started after it stays, as Pekko's `terminate` returns early.
// A second `initialize()` finds the reason recorded and does nothing either.
#[test]
fn a_stop_after_a_failed_initialize_leaves_the_later_timers() {
  let mut run = Run::spawn(|context, log| {
    let mut fsm = machine(context, NOWHERE, log);
    fsm.initialize(context).expect("the machine enters its first state");
    fsm.start_single_timer("U", Message::new("u"), LONG).expect("the scheduler takes the timer");
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  run.stop();
  assert_eq!(run.heard(), ["Failure"]);
  assert!(run.handle.is_timer_active("U"));
}

// `startWith` puts a new `State` in the place of the failed one
// (`FSM.scala:487-488`), so the stop is heard again.
#[test]
fn a_start_with_after_a_failed_initialize_forgets_the_failure() {
  let mut run = Run::spawn(|context, log| {
    let mut fsm = machine(context, NOWHERE, log);
    logs_moves(&mut fsm, "handler", log);
    fsm.initialize(context).expect("the machine enters its first state");
    fsm.start_with(1, 0);
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  run.stop();
  assert_eq!(run.heard(), ["Failure", "handler 1->1", "Shutdown"]);
}

// The failure left `stay().withStopReason(...)` behind (`FSM.scala:887-889`).
// Entering that state once more tells nobody and keeps the reason, but it
// arms the timeout that the state has by now.
#[test]
fn an_initialize_repeated_once_the_state_exists_is_silent_and_arms_its_timeout() {
  let mut run = Run::spawn(|context, log| {
    let mut fsm = Fsm::new(context);
    fsm.start_with(1, 0);
    logs_end(&mut fsm, log);
    logs_moves(&mut fsm, "handler", log);
    fsm.initialize(context).expect("the machine enters its first state");
    stays_in(&mut fsm, 1, Some(LONG), log);
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  assert_eq!(run.heard(), ["Failure"]);
  run.pass(LONG * 2);
  assert_eq!(run.heard(), ["Failure", "timeout in 1"]);
  run.stop();
  assert_eq!(run.heard(), ["Failure", "timeout in 1", "Shutdown"], "the answer to the timeout cleared the reason");
}

// Each `initialize()` runs `makeTransition`: the handlers registered by then
// hear it, and its reservation takes the place of the one before without
// cancelling that one (`FSM.scala:893-911`). No message came between the two,
// so both timeouts count.
#[test]
fn a_second_initialize_notifies_again_and_arms_beside_the_first() {
  let mut run = Run::spawn(|context, log| {
    let mut fsm = timed_machine(context, log);
    logs_moves(&mut fsm, "first", log);
    fsm.initialize(context).expect("the machine enters its first state");
    logs_moves(&mut fsm, "second", log);
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  assert_eq!(run.heard(), ["first 1->1", "first 1->1", "second 1->1"]);
  run.log.lock().clear();
  run.pass(LONG * 2);
  assert_eq!(run.heard(), ["timeout in 1", "timeout in 1"]);
}

// `startWith` changes the state and leaves the timer of `initialize()` as it
// is, so the state that stands then hears the timeout.
#[test]
fn a_start_with_after_initialize_keeps_the_armed_timeout() {
  let mut run = Run::spawn(|context, log| {
    let mut fsm = timed_machine(context, log);
    stays_in(&mut fsm, 2, None, log);
    fsm.initialize(context).expect("the machine enters its first state");
    fsm.start_with(2, 0);
    fsm
  });
  assert!(run.handle.is_state_timer_active());
  assert_eq!(run.handle.state_name(), Some(2));
  run.pass(LONG * 2);
  assert_eq!(run.heard(), ["timeout in 2"]);
}

// Pekko allows `initialize()` in `preStart`, where it acts at the call as in
// the constructor.
#[test]
fn initialize_in_pre_start_acts_at_the_call() {
  let present = Run::spawn_with(
    |context, log| {
      let mut fsm = timed_machine(context, log);
      logs_moves(&mut fsm, "handler", log);
      fsm
    },
    |fsm, context| fsm.initialize(context).expect("the machine enters its first state"),
  );
  assert_eq!(present.heard(), ["handler 1->1"]);
  assert!(present.handle.is_state_timer_active());

  let mut missing = Run::spawn_with(
    |context, log| machine(context, NOWHERE, log),
    |fsm, context| {
      fsm.initialize(context).expect("a missing first state ends the machine");
    },
  );
  assert_eq!(missing.heard(), ["Failure"]);
  missing.stop();
  assert_eq!(missing.heard(), ["Failure"], "the recorded reason keeps the stop from calling it again");
}

// A later `initialize()` passes the current state on once more: a state that
// `goto` entered notifies again and selects its own `forMax` timeout again,
// and one that `stay` kept tells nobody.
#[test]
fn a_later_initialize_enters_the_current_state_the_same_way_again() {
  let machine_that_answers = |answer: fn() -> FsmState<i32, i32>| {
    move |context: &mut ActorContext<'_>, log: &Log| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(1, 0);
      fsm.when(1, move |_context: &mut ActorContext<'_>, _: &FsmView<i32>, _: &Message, _: &i32| Ok(Some(answer())));
      stays_in(&mut fsm, 2, None, log);
      logs_moves(&mut fsm, "handler", log);
      fsm
    }
  };
  let mut moved = Run::spawn(machine_that_answers(|| FsmState::goto(2).for_max(FsmTimeout::After(LONG))));
  moved.send("go");
  moved.send(Initialize);
  assert_eq!(moved.heard(), ["handler 1->2", "handler 2->2"]);
  moved.pass(LONG * 2);
  assert_eq!(moved.heard(), ["handler 1->2", "handler 2->2", "timeout in 2", "timeout in 2"]);

  let mut stayed = Run::spawn(machine_that_answers(FsmState::stay));
  stayed.send("wait");
  stayed.send(Initialize);
  assert!(stayed.heard().is_empty());
}

// A start made while the actor runs, outside a state function, reaches the
// scheduler at its call, as Pekko's `startTimer` schedules.
#[test]
fn a_start_while_running_reaches_the_scheduler_at_its_call() {
  let timers = Payloads::default();
  let mut run = Run::spawn(|context, log| machine(context, 1, log));
  run.send(Arm(Message::new(timers.make("T"))));
  assert!(run.handle.is_timer_active("T"));
  assert_eq!(timers.still_held(), BTreeSet::from(["T"]), "the scheduler holds the timer's message");
  run.stop();
  assert!(timers.still_held().is_empty(), "the end of the machine takes the reservation back");
}

// A cancel made after the start, before a failed `initialize()`, takes back
// the reservation of a timer the constructor started, as Pekko's `cancelTimer`
// cancels it at its call.
#[test]
fn a_cancel_before_a_late_failed_initialize_takes_back_the_reservation() {
  let timers = Payloads::default();
  let after_the_cancel = Arc::new(Mutex::new(None));
  let (made, held, seen) = (timers.clone(), timers.clone(), after_the_cancel.clone());
  let mut run = Run::spawn_with(
    move |context, log| {
      let mut fsm = machine(context, NOWHERE, log);
      fsm.start_single_timer("T", Message::new(made.make("T")), LONG).expect("the scheduler takes the timer");
      assert_eq!(made.still_held(), BTreeSet::from(["T"]), "the start reserved the timer at its call");
      fsm
    },
    move |fsm, context| {
      fsm.cancel_timer("T");
      *seen.lock() = Some(held.still_held());
      fsm.initialize(context).expect("the machine enters its first state");
    },
  );
  assert_eq!(*after_the_cancel.lock(), Some(BTreeSet::new()), "the cancel took the reservation back");
  run.stop();
  assert_eq!(run.heard(), ["Failure"]);
}

// A failed `initialize()` after the start cancels the state timer that the
// earlier one armed, as Pekko's `terminate` does (`FSM.scala:939`). The slot
// of the timer stays as it is.
#[test]
fn a_late_failed_initialize_cancels_the_state_timer() {
  let mut run = Run::spawn_with(
    |context, log| {
      let mut fsm = timed_machine(context, log);
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    },
    |fsm, context| {
      fsm.start_with(NOWHERE, 0);
      fsm.initialize(context).expect("the machine enters its first state");
    },
  );
  assert_eq!(run.heard(), ["Failure"]);
  assert!(run.handle.is_state_timer_active(), "`terminate` leaves `timeoutFuture` as it is");
  run.pass(LONG * 2);
  assert_eq!(run.heard(), ["Failure"], "the cancelled timer sends nothing");
}

/// How many debug lines tell of the timer `T` that a machine starts while it
/// runs. `change` changes the machine in its recipe.
fn debug_lines_of_a_start(change: fn(&mut Machine)) -> usize {
  let clock = Arc::new(HandClock::default());
  let setup = ActorSystemSetup::empty()
    .with_setup(DebugSettings::defaults().with_fsm(true))
    .with_setup(ClockSetup::new(clock.clone()));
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
  let build = move |context: &mut ActorContext<'_>, log: &Log| {
    let mut fsm = machine(context, 1, log);
    change(&mut fsm);
    fsm
  };
  let mut run = Run::spawn_in(system, clock, build, |_fsm, _context| {});
  run.send(Arm(Message::new("t")));
  drop(run);
  let lines = lines.lock();
  lines.iter().filter(|line| line.starts_with("setting timer 'T'")).count()
}

// `pekko.actor.debug.fsm` counts for a `LoggingFSM` only (`FSM.scala:733`,
// `969`).
#[test]
fn only_a_logging_fsm_logs_its_timers() {
  assert_eq!(debug_lines_of_a_start(Fsm::enable_logging_fsm), 1);
  assert_eq!(debug_lines_of_a_start(|_| {}), 0);
}
