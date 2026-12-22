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

//! Behaviour contracts of `TestFsmRef` that the ported spec does not
//! cover: a named timer must not invalidate an armed state timer, the
//! user guardian must be acceptable as an explicit supervisor, and a
//! machine that fails to start must not hand out a reference.
//!
//! The cases after them follow Pekko's `TestFSMRef` where the port
//! differed (docs/design/issue-198-fsm-timing-actor-ref.md, sections 11.4,
//! 11.5 and 11.8). Once the machine has stopped, every accessor that goes
//! through `underlyingActor` throws `underlying actor is terminated`
//! (`TestActorRef.scala:126`) (#361). A timer or state timeout over the
//! longest delay Pekko's scheduler takes throws in the calling test, after
//! the machine has taken the call: `setState` has made the transition and
//! `startTimer` has cancelled the old timer of the same name (#362).
//! The accessors read whether the machine has stopped without a lock, as
//! `isTerminated` reads the mailbox, so they also panic after
//! `system.terminate()`, and an actor's `receive` or another thread can call
//! them while the system runs an actor (#361).

use core::time::Duration;

use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmStopReason;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::SubscribeTransitionCallBack;
use fraktor_actor_kernel::kernel::actor::fsm::Transition;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, GuardianSupervisorStrategy, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::test_support::fsm::{FsmControl, FsmDataSlot};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use serde::Deserialize;

use core::mem;
use core::slice;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use std::any::Any;
use std::panic;
use std::thread;
const SPEC_SYSTEM_NAME: &str = "TestFSMRefRegression";

/// The setup a test system needs so `TestFsmRef` can start its machine on
/// the calling-thread dispatcher `TestFSMRef` uses.
fn calling_thread_setup() -> ActorSystemSetup {
  ActorSystemSetup::empty().and(Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_string(),
    kind: DispatcherKind::CallingThread,
  }]))
}

/// How long a case waits for the machine to process what it was sent.
const SETTLE_MAX: Duration = Duration::from_secs(3);

/// Waits until the machine has processed everything sent to it so far.
fn settle<S, D>(spec: &mut FraktorSpec, fsm: &TestFsmRef<S, D>)
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Clone + Send + Sync + 'static,
{
  let sentinel = fsm.send_sentinel();
  spec.await_cond(|| fsm.processed_sequence() >= sentinel, SETTLE_MAX);
}

fn guardian(spec: &FraktorSpec) -> ActorRef {
  let path =
    ActorPath::from_string(&format!("fraktor://{SPEC_SYSTEM_NAME}")).expect("the root path parses").with_child("user");
  spec.system().resolve_actor_ref(&path)
}

fn timer_fsm() -> Fsm<i32, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, ());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| {
    Some(FsmState::stay())
  });
  fsm
}

fn timeout_fsm() -> Fsm<i32, String> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, String::new());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _data: &String| {
    if event.is::<StateTimeout>() {
      return Some(FsmState::goto(2).using("timeout".to_string()));
    }
    Some(FsmState::stay())
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &String| {
    Some(FsmState::stay())
  });
  fsm
}

fn failing_fsm() -> Fsm<i32, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, ());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| {
    Some(FsmState::stay())
  });
  fsm.on_transition(|_context: &mut ActorContext<'_>, _from: &i32, _to: &i32| {
    panic!("the initial transition fails");
  });
  fsm.initialize();
  fsm
}

#[test]
fn state_timeout_still_fires_after_a_named_timer_starts() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm =
    TestFsmRef::with_name(spec.system_mut(), timeout_fsm, "regression-state-timeout").expect("the name is free");
  fsm.set_state(None, None, Some(Duration::from_millis(150)));
  settle(&mut spec, &fsm);
  assert!(fsm.is_state_timer_active(), "the state timer is not armed");
  fsm.start_single_timer("named", Message::new("tick"), Duration::from_secs(60));
  settle(&mut spec, &fsm);
  assert!(fsm.is_state_timer_active(), "starting a named timer disarmed the state timer");
  spec.await_cond(|| fsm.state_name() == 2, SETTLE_MAX);
  assert_eq!(fsm.state_data(), "timeout");
  spec.terminate();
}

#[test]
fn creation_with_the_user_guardian_as_supervisor() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let guardian = guardian(&spec);
  let fsm = TestFsmRef::with_supervisor(spec.system_mut(), timer_fsm, &guardian);
  settle(&mut spec, &fsm);
  assert_eq!(fsm.state_name(), 1);
  assert_eq!(fsm.supervisor(), guardian);
  assert_eq!(fsm.actor_ref().path().parent(), guardian.path());
  spec.terminate();
}

#[test]
fn creation_fails_when_the_machine_fails_to_start() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    let _reference = TestFsmRef::with_name(spec.system_mut(), failing_fsm, "regression-failing-start");
  }));
  assert!(outcome.is_err(), "a machine that fails to start handed out a reference");
  spec.terminate();
}

// ---------------------------------------------------------------------------
// A machine on a manual clock, driven by `run_until_idle`.
// ---------------------------------------------------------------------------

const CLOCK_SYSTEM_NAME: &str = "TestFSMRefRegressionClock";

/// The text every accessor panics with once the machine has stopped.
const TERMINATED: &str = "underlying actor is terminated";

/// `FSM_TIMER_MAX_DELAY`, the longest delay Pekko's scheduler takes at its
/// default tick of 10 ms (10 ms × `i32::MAX`). Written out so that the
/// cases of #361 in this file build before the constant exists; the
/// constant itself is pinned in `fraktor-actor`'s
/// `fsm_timer_max_delay_test.rs`.
const LIMIT: Duration = Duration::from_millis(21_474_836_470);

/// One nanosecond over the limit.
const OVER: Duration = Duration::from_nanos(21_474_836_470_000_001);

/// `Long.MaxValue` nanoseconds, Pekko's `SomeMaxFiniteDuration`.
const I64_MAX_NANOS: Duration = Duration::from_nanos(i64::MAX as u64);

/// The state with no state function.
const NOWHERE: u8 = 9;

fn too_far() -> String {
  "Task scheduled with [21474836] seconds delay, which is too far in future, maximum delay is [21474835] seconds"
    .to_string()
}

fn panic_text(payload: Box<dyn Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  payload.downcast_ref::<&str>().map(|text| (*text).to_string()).unwrap_or_else(|| "<non-string panic>".to_string())
}

#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64)))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

type Log = Arc<Mutex<Vec<String>>>;

// States 1 and 2 have a state function, `NOWHERE` has none. State 1
// panics on `fail` and stays on everything else. Every `&str` state 1
// receives is recorded as `recv <text>`, which is how a timer's message
// arrives, and every reported transition as `T <from>-><to>`;
// `initialize()` reports `1->1` once per instance.
fn clock_machine(log: Log, destination_default: Option<Duration>) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, 0);
  let received = log.clone();
  fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    if let Some(text) = event.downcast_ref::<&'static str>() {
      received.lock().unwrap().push(format!("recv {text}"));
      assert!(*text != "fail", "the state function fails");
    }
    Some(FsmState::stay())
  });
  fsm.when_with_state_timeout(
    2,
    destination_default,
    |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &u32| {
      Some(FsmState::stay().using(data + u32::from(event.is::<StateTimeout>())).for_max(FsmTimeout::Infinite))
    },
  );
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
    log.lock().unwrap().push(format!("T {from}->{to}"));
  });
  fsm.initialize();
  fsm
}

struct ClockWorld {
  system: ActorSystem,
  clock: ManualClock,
  log: Log,
  fsm: TestFsmRef<u8, u32>,
}

impl ClockWorld {
  /// A system with `UnwindCatcher`, so a failing state function restarts
  /// the machine, on a manual clock.
  fn new() -> Self {
    Self::with_default(None)
  }

  fn with_default(destination_default: Option<Duration>) -> Self {
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      CLOCK_SYSTEM_NAME,
      Arc::new(ChannelBoundary::new()),
      calling_thread_setup(),
      Arc::new(UnwindCatcher),
    );
    let clock = ManualClock::new();
    system.set_clock(Arc::new(clock.clone()));
    let log: Log = Log::default();
    let machine_log = log.clone();
    let fsm = TestFsmRef::new(&mut system, move || clock_machine(machine_log.clone(), destination_default));
    system.run_until_idle();
    Self { system, clock, log, fsm }
  }

  fn settle(&mut self) {
    self.system.run_until_idle();
  }

  fn deadline_samples(&mut self) -> [u32; 4] {
    [49, 1, 149, 1].map(|delta| {
      self.clock.advance(Duration::from_millis(delta));
      self.settle();
      assert_eq!(self.fsm.state_name(), 2);
      self.fsm.state_data()
    })
  }

  fn transitions(&self) -> Vec<String> {
    self.log.lock().unwrap().iter().filter(|line| line.starts_with("T ")).cloned().collect()
  }

  fn received(&self, text: &str) -> usize {
    let wanted = format!("recv {text}");
    self.log.lock().unwrap().iter().filter(|line| **line == wanted).count()
  }

  /// Runs `call` and returns the text it panicked with, or `None`.
  fn panic_of(&self, call: impl FnOnce(&TestFsmRef<u8, u32>)) -> Option<String> {
    catch_unwind(AssertUnwindSafe(|| call(&self.fsm))).err().map(panic_text)
  }
}

// ---------------------------------------------------------------------------
// #361: `TestFsmRef` after the machine has stopped.
// ---------------------------------------------------------------------------

// A: once the machine has stopped, every accessor that goes through
// Pekko's `underlyingActor` panics with `underlying actor is terminated`,
// the read of the state timer included.
#[test]
fn every_accessor_panics_once_the_machine_has_stopped() {
  let mut world = ClockWorld::new();
  world.fsm.set_state(None, None, Some(Duration::from_secs(60)));
  world.settle();
  assert!(world.fsm.is_state_timer_active(), "set_state did not arm the state timer");

  world.system.stop(&world.fsm.actor_ref());
  world.settle();
  assert!(world.system.is_actor_terminated(&world.fsm.actor_ref()), "the machine did not stop");

  let outcomes: Vec<(&str, Option<String>)> = vec![
    (
      "is_state_timer_active",
      world.panic_of(|fsm| {
        let _ = fsm.is_state_timer_active();
      }),
    ),
    (
      "state_name",
      world.panic_of(|fsm| {
        let _ = fsm.state_name();
      }),
    ),
    (
      "state_data",
      world.panic_of(|fsm| {
        let _ = fsm.state_data();
      }),
    ),
    (
      "is_timer_active",
      world.panic_of(|fsm| {
        let _ = fsm.is_timer_active("t");
      }),
    ),
    ("set_state", world.panic_of(|fsm| fsm.set_state(None, None, None))),
    (
      "start_single_timer",
      world.panic_of(|fsm| fsm.start_single_timer("t", Message::new("t"), Duration::from_secs(1))),
    ),
    (
      "start_timer_with_fixed_delay",
      world.panic_of(|fsm| fsm.start_timer_with_fixed_delay("t", Message::new("t"), Duration::from_secs(1))),
    ),
    (
      "start_timer_at_fixed_rate",
      world.panic_of(|fsm| fsm.start_timer_at_fixed_rate("t", Message::new("t"), Duration::from_secs(1))),
    ),
    ("cancel_timer", world.panic_of(|fsm| fsm.cancel_timer("t"))),
  ];
  let expected: Vec<(&str, Option<String>)> =
    outcomes.iter().map(|(accessor, _)| (*accessor, Some(TERMINATED.to_string()))).collect();
  assert_eq!(outcomes, expected);
}

// A': the same after `system.terminate()`, whose `stop_all` runs no
// termination callback: every accessor still panics, as Pekko's
// `isTerminated` reads the closed mailbox (`dungeon/Dispatch.scala:71`).
#[test]
fn every_accessor_panics_once_the_system_has_terminated() {
  let mut world = ClockWorld::new();
  world.fsm.start_single_timer("t", Message::new("t"), Duration::from_secs(60));
  world.settle();

  world.system.terminate_and_run();

  let outcomes: Vec<(&str, Option<String>)> = vec![
    (
      "is_state_timer_active",
      world.panic_of(|fsm| {
        let _ = fsm.is_state_timer_active();
      }),
    ),
    (
      "state_name",
      world.panic_of(|fsm| {
        let _ = fsm.state_name();
      }),
    ),
    (
      "state_data",
      world.panic_of(|fsm| {
        let _ = fsm.state_data();
      }),
    ),
    (
      "is_timer_active",
      world.panic_of(|fsm| {
        let _ = fsm.is_timer_active("t");
      }),
    ),
    ("set_state", world.panic_of(|fsm| fsm.set_state(None, None, None))),
    (
      "start_single_timer",
      world.panic_of(|fsm| fsm.start_single_timer("t", Message::new("t"), Duration::from_secs(1))),
    ),
    (
      "start_timer_with_fixed_delay",
      world.panic_of(|fsm| fsm.start_timer_with_fixed_delay("t", Message::new("t"), Duration::from_secs(1))),
    ),
    (
      "start_timer_at_fixed_rate",
      world.panic_of(|fsm| fsm.start_timer_at_fixed_rate("t", Message::new("t"), Duration::from_secs(1))),
    ),
    ("cancel_timer", world.panic_of(|fsm| fsm.cancel_timer("t"))),
  ];
  let expected: Vec<(&str, Option<String>)> =
    outcomes.iter().map(|(accessor, _)| (*accessor, Some(TERMINATED.to_string()))).collect();
  assert_eq!(outcomes, expected);
}

// B: an ordinary message cancels the state timer, so the slot reads false
// before any stop.
#[test]
fn an_ordinary_message_clears_the_state_timer_before_the_stop() {
  let mut world = ClockWorld::new();
  world.fsm.set_state(None, None, Some(Duration::from_secs(60)));
  world.settle();
  assert!(world.fsm.is_state_timer_active(), "set_state did not arm the state timer");

  world.fsm.tell("ping", world.system.dead_letters());
  world.settle();
  assert!(!world.fsm.is_state_timer_active());
}

// C: a restarted machine is a new instance whose state timer starts
// cleared, and reading it does not panic, as the machine has not stopped.
#[test]
fn a_restarted_machine_reads_its_state_timer_as_inactive() {
  let mut world = ClockWorld::new();
  world.fsm.set_state(None, None, Some(Duration::from_secs(60)));
  world.settle();
  assert!(world.fsm.is_state_timer_active(), "set_state did not arm the state timer");

  // `set_state` is a reported transition, so `1->1` is already reported
  // twice; the restarted instance's `initialize()` reports it once more.
  assert_eq!(world.transitions(), ["T 1->1", "T 1->1"]);

  world.fsm.tell("fail", world.system.dead_letters());
  world.settle();
  assert_eq!(world.transitions(), ["T 1->1", "T 1->1", "T 1->1"], "the machine did not restart");
  assert!(!world.fsm.is_state_timer_active());
}

// ---------------------------------------------------------------------------
// #362: `TestFsmRef` with a delay over the limit.
// ---------------------------------------------------------------------------

// s1: `set_state` over the limit panics in the calling test after the
// machine has made the transition: the state and data are the ones given,
// the transition is reported, no state timer is armed, and the machine
// does not restart.
#[test]
fn set_state_over_the_limit_panics_in_the_caller_after_the_transition() {
  let mut world = ClockWorld::new();
  let panic = world.panic_of(|fsm| fsm.set_state(Some(2), Some(7), Some(OVER)));
  assert_eq!(panic, Some(too_far()));

  world.settle();
  assert_eq!(world.fsm.state_name(), 2);
  assert_eq!(world.fsm.state_data(), 7);
  assert!(!world.fsm.is_state_timer_active());
  assert_eq!(world.transitions(), ["T 1->1", "T 1->2"]);
}

// s2: into a state with no state function, Pekko's `makeTransition` goes
// to `terminate` and never arms the timeout, so nothing panics.
#[test]
fn set_state_over_the_limit_into_a_missing_state_does_not_panic() {
  let mut world = ClockWorld::new();
  assert_eq!(world.panic_of(|fsm| fsm.set_state(Some(NOWHERE), None, Some(OVER))), None);

  world.settle();
  assert_eq!(world.fsm.state_name(), 1);
  assert_eq!(world.fsm.state_data(), 0);
  assert_eq!(world.transitions(), ["T 1->1"]);
}

// s3: `Long.MaxValue` nanoseconds is Pekko's `SomeMaxFiniteDuration`,
// which arms nothing and does not panic.
#[test]
fn set_state_with_i64_max_nanoseconds_arms_nothing() {
  let mut world = ClockWorld::new();
  assert_eq!(world.panic_of(|fsm| fsm.set_state(None, None, Some(I64_MAX_NANOS))), None);

  world.settle();
  assert!(!world.fsm.is_state_timer_active(), "set_state armed a state timer for i64::MAX nanoseconds");
}

// s4: exactly the limit is taken and armed.
#[test]
fn set_state_with_exactly_the_limit_arms_the_state_timer() {
  let mut world = ClockWorld::new();
  assert_eq!(world.panic_of(|fsm| fsm.set_state(None, None, Some(LIMIT))), None);

  world.settle();
  assert!(world.fsm.is_state_timer_active());
}

// s5: starting the same name over the limit panics in the calling test
// after the machine has cancelled the old timer, whose entry stays in the
// table, as in Pekko's `startTimer`: the name still reads as active, and
// neither the old nor the new message fires.
#[test]
fn restarting_a_timer_over_the_limit_cancels_the_old_one_and_panics_in_the_caller() {
  let mut world = ClockWorld::new();
  world.fsm.start_single_timer("x", Message::new("tick-x"), Duration::from_secs(1));
  world.settle();

  let panic = world.panic_of(|fsm| fsm.start_single_timer("x", Message::new("tick-x2"), OVER));
  assert_eq!(panic, Some(too_far()));

  world.settle();
  assert!(world.fsm.is_timer_active("x"), "the entry of x left the table");
  world.clock.advance(Duration::from_secs(1));
  world.settle();
  assert_eq!(world.received("tick-x"), 0, "the old timer of x fired");
  assert_eq!(world.received("tick-x2"), 0, "the new timer of x fired");
  assert_eq!(world.transitions(), ["T 1->1"], "the machine restarted");
}

// ---------------------------------------------------------------------------
// #376: `TestFsmRef` repeating timers with a zero period (`checkPeriod`).
// ---------------------------------------------------------------------------

fn zero_period(name: &str) -> String {
  format!(
    "FSM timer {name}: a repeating timer needs a delay greater than zero (Pekko rejects it as creating an infinite loop)"
  )
}

// #376 (s5, FixedDelay): starting the same name with a zero fixed delay
// panics in the calling test after the machine has cancelled the old timer,
// whose entry stays in the table (`FSM.scala:599-604`).
#[test]
fn restarting_a_timer_with_zero_fixed_delay_cancels_the_old_one_and_panics_in_the_caller() {
  let mut world = ClockWorld::new();
  world.fsm.start_single_timer("x", Message::new("tick-x"), Duration::from_secs(1));
  world.settle();

  let panic = world.panic_of(|fsm| fsm.start_timer_with_fixed_delay("x", Message::new("tick-x2"), Duration::ZERO));
  assert_eq!(panic, Some(zero_period("x")));

  world.settle();
  assert!(world.fsm.is_timer_active("x"), "the entry of x left the table");
  world.clock.advance(Duration::from_secs(1));
  world.settle();
  assert_eq!(world.received("tick-x"), 0, "the old timer of x fired");
  assert_eq!(world.received("tick-x2"), 0, "the new timer of x fired");
  assert_eq!(world.transitions(), ["T 1->1"], "the machine restarted");
}

// #376 (s5, FixedRate): same as above for `start_timer_at_fixed_rate`.
#[test]
fn restarting_a_timer_with_zero_fixed_rate_cancels_the_old_one_and_panics_in_the_caller() {
  let mut world = ClockWorld::new();
  world.fsm.start_single_timer("x", Message::new("tick-x"), Duration::from_secs(1));
  world.settle();

  let panic = world.panic_of(|fsm| fsm.start_timer_at_fixed_rate("x", Message::new("tick-x2"), Duration::ZERO));
  assert_eq!(panic, Some(zero_period("x")));

  world.settle();
  assert!(world.fsm.is_timer_active("x"), "the entry of x left the table");
  world.clock.advance(Duration::from_secs(1));
  world.settle();
  assert_eq!(world.received("tick-x"), 0, "the old timer of x fired");
  assert_eq!(world.received("tick-x2"), 0, "the new timer of x fired");
  assert_eq!(world.transitions(), ["T 1->1"], "the machine restarted");
}

// #376 (control): an unregistered name with a zero period panics in the
// caller without inserting an entry or restarting the machine.
#[test]
fn starting_an_absent_timer_with_zero_period_panics_in_the_caller_without_arming_it() {
  let mut world = ClockWorld::new();

  let delay_panic =
    world.panic_of(|fsm| fsm.start_timer_with_fixed_delay("absent", Message::new("tick-absent"), Duration::ZERO));
  assert_eq!(delay_panic, Some(zero_period("absent")));
  world.settle();
  assert!(!world.fsm.is_timer_active("absent"), "absent timer became active after zero fixed delay");

  let rate_panic =
    world.panic_of(|fsm| fsm.start_timer_at_fixed_rate("absent", Message::new("tick-absent"), Duration::ZERO));
  assert_eq!(rate_panic, Some(zero_period("absent")));
  world.settle();
  assert!(!world.fsm.is_timer_active("absent"), "absent timer became active after zero fixed rate");

  assert_eq!(world.transitions(), ["T 1->1"], "the machine restarted");
}

// ---------------------------------------------------------------------------
// #361: reading a running machine from elsewhere.
// ---------------------------------------------------------------------------

/// Reads whether "x" is active, as `ok <value>`, or as `panic <text>` when
/// the read panics.
fn read_timer(fsm: &TestFsmRef<i32, ()>) -> String {
  match catch_unwind(AssertUnwindSafe(|| fsm.is_timer_active("x"))) {
    | Ok(active) => format!("ok {active}"),
    | Err(payload) => format!("panic {}", panic_text(payload)),
  }
}

/// An actor that reads the machine each time it receives a message, from
/// its own `receive` or from a thread it starts and joins there, and
/// records what it read.
struct Reader {
  fsm: Arc<TestFsmRef<i32, ()>>,
  log: Log,
  from_another_thread: bool,
}

impl Actor for Reader {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let read = if self.from_another_thread {
      let fsm = self.fsm.clone();
      thread::spawn(move || read_timer(&fsm)).join().expect("the reading thread ends")
    } else {
      read_timer(&self.fsm)
    };
    self.log.lock().unwrap().push(read);
    Ok(())
  }
}

/// Starts a machine and a `Reader` of it, sends the reader one message,
/// and returns what it read.
fn read_while_the_system_runs_an_actor(from_another_thread: bool) -> Vec<String> {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = Arc::new(TestFsmRef::new(spec.system_mut(), timer_fsm));
  settle(&mut spec, &fsm);
  let log: Log = Log::default();
  let (reader_fsm, reader_log) = (fsm.clone(), log.clone());
  let reader = spec.system_mut().actor_of(Props::new(move || Reader {
    fsm: reader_fsm.clone(),
    log: reader_log.clone(),
    from_another_thread,
  }));
  reader.tell("read", spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  let reads = log.lock().unwrap().clone();
  spec.terminate();
  reads
}

// r3: an actor reads the machine from its `receive`. Pekko's accessors
// read `isTerminated`, the mailbox's closed flag, without a lock, so the
// read does not panic.
#[test]
fn an_actor_reads_the_machine_from_its_receive() {
  assert_eq!(read_while_the_system_runs_an_actor(false), ["ok false"]);
}

// r4: the same from another thread while the system runs the actor.
#[test]
fn another_thread_reads_the_machine_while_the_system_runs_an_actor() {
  assert_eq!(read_while_the_system_runs_an_actor(true), ["ok false"]);
}

// K2 (control): a function reference reads the machine from its call.
#[test]
fn a_function_reference_reads_the_machine() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = Arc::new(TestFsmRef::new(spec.system_mut(), timer_fsm));
  settle(&mut spec, &fsm);
  let log: Log = Log::default();
  let (reader_fsm, reader_log) = (fsm.clone(), log.clone());
  let reader = spec.system_mut().function_ref("reader", move |_: Option<&ActorRef>, _message: Message| {
    reader_log.lock().unwrap().push(read_timer(&reader_fsm));
  });
  reader.tell("read", spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  assert_eq!(*log.lock().unwrap(), ["ok false"]);
  spec.terminate();
}

// TestFSMRef.scala:71 and FSM.scala:886-912: setState transitions before scheduling.
fn caller_panic(call: impl FnOnce()) -> String {
  panic_text(catch_unwind(AssertUnwindSafe(call)).expect_err("expected a panic on the calling thread"))
}

#[test]
fn timeout_limit_uses_state_from_the_preceding_set_state() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), || {
    let mut machine = Fsm::new();
    machine.start_with(NOWHERE, ());
    machine.when(1, |_, _, _, _| Some(FsmState::stay()));
    machine
  });
  fsm.set_state(Some(1), None, None);
  assert_eq!(caller_panic(|| fsm.set_state(None, None, Some(OVER))), too_far());
  assert_eq!(fsm.state_name(), 1);
  assert!(!fsm.is_state_timer_active());
}

// FSM.scala:895-899: the handler runs before the new state is installed.
#[test]
fn a_failed_transition_can_be_retried_on_the_same_instance() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let starts = Arc::new(AtomicU64::new(0));
  let count = starts.clone();
  let fsm = TestFsmRef::new(spec.system_mut(), move || {
    count.fetch_add(1, Ordering::SeqCst);
    let mut machine = timeout_fsm();
    machine.on_transition(|_, from, to| {
      assert!((*from, *to) != (1, 2), "transition failed");
    });
    machine
  });
  for _ in 0..2 {
    assert_eq!(caller_panic(|| fsm.set_state(Some(2), None, None)), "transition failed");
    assert_eq!(fsm.state_name(), 1);
  }
  assert_eq!(starts.load(Ordering::SeqCst), 1);
}

// TestActorRef.scala:58-60,124-126: a previous receive can stop the underlying actor.
#[test]
fn set_state_after_a_self_stop_reports_termination() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), || {
    let mut machine = Fsm::new();
    machine.start_with(1, ());
    machine.when(1, |ctx, _, event, _| {
      if event.downcast_ref::<&str>() == Some(&"die") {
        ctx.stop(&ctx.self_ref());
      }
      Some(FsmState::stay())
    });
    machine.when(2, |_, _, _, _| Some(FsmState::stay()));
    machine
  });
  fsm.tell("die", spec.system().dead_letters());
  assert_eq!(caller_panic(|| fsm.set_state(Some(2), None, None)), TERMINATED);
}

type TimerDeliveries = Arc<Mutex<Vec<ActorRef>>>;

// FSM.scala:141-149,596-605,625,895-899: the reservation happens inside the
// handler, even if it throws. The timer delivers its payload with deadLetters as
// sender, as `Timer.schedule` calls `scheduleOnce` without one.
fn transition_timer(deliveries: TimerDeliveries, fail: bool) -> Fsm<u8, ()> {
  let mut machine = Fsm::new();
  machine.start_with(1, ());
  for state in [1, 2] {
    let deliveries = deliveries.clone();
    machine.when(state, move |ctx, _, event, _| {
      if event.downcast_ref::<&str>() == Some(&"tick") {
        deliveries.lock().unwrap().push(ctx.sender());
      }
      Some(FsmState::stay())
    });
  }
  machine.on_transition_with_view(move |_, view, from, to| {
    if (*from, *to) == (1, 2) {
      view.start_single_timer("s", Message::new("tick"), Duration::from_secs(60));
      assert!(!fail, "boom after timer");
    }
  });
  machine
}

fn check_transition_timer(fail: bool, settle_before_read: bool) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let system = spec.system_mut();
  let clock = ManualClock::new();
  system.set_clock(Arc::new(clock.clone()));
  let deliveries = TimerDeliveries::default();
  let log = deliveries.clone();
  let fsm = TestFsmRef::new(system, move || transition_timer(log.clone(), fail));
  let transition = || fsm.set_state(Some(2), None, None);
  if fail {
    assert_eq!(caller_panic(transition), "boom after timer");
  } else {
    transition();
  }
  if settle_before_read {
    settle(&mut spec, &fsm);
  }
  assert_eq!(fsm.state_name(), if fail { 1 } else { 2 });
  assert!(fsm.is_timer_active("s"));
  assert!(deliveries.lock().unwrap().is_empty());
  for _ in 0..2 {
    clock.advance(Duration::from_secs(60));
    spec.system_mut().run_until_idle();
    assert_eq!(*deliveries.lock().unwrap(), [spec.system().dead_letters()]);
  }
}

#[test]
fn transition_timer_is_active_on_return() {
  check_transition_timer(false, false);
}

#[test]
fn transition_timer_fires_without_another_event_after_settling() {
  check_transition_timer(false, true);
}

#[test]
fn failed_transition_preserves_its_single_timer() {
  check_transition_timer(true, false);
}

// Pekko's `setState` applies the transition before returning (`TestFSMRef.scala:50-72`).
// #688 allows this from another actor's receive on the same thread. A write from
// another thread while receive drives the system is refused until stage 5 (#256).
#[derive(Clone, Copy)]
enum StateWrite {
  InReceive,
  OnAnotherThread,
  Omitted,
}

type StateSnapshot = (u8, u32);
type StateObservation = Result<StateSnapshot, String>;

#[derive(Deserialize)]
struct StateWriteStep {
  write: StateSnapshot,
  snapshot: StateSnapshot,
}

#[derive(Deserialize)]
struct StateWriteTrace {
  initial: StateSnapshot,
  writes: Vec<StateWriteStep>,
}

struct StateWriter {
  target: Arc<TestFsmRef<u8, u32>>,
  write: StateWrite,
  observed: mpsc::Sender<StateObservation>,
}

impl Actor for StateWriter {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let &(state, data) = message.downcast_ref::<StateSnapshot>().expect("a set_state input");
    let set_state =
      || catch_unwind(AssertUnwindSafe(|| self.target.set_state(Some(state), Some(data), None))).map_err(panic_text);
    let result = match self.write {
      | StateWrite::InReceive => set_state(),
      | StateWrite::OnAnotherThread => thread::scope(|scope| scope.spawn(set_state).join().unwrap()),
      | StateWrite::Omitted => Ok(()),
    };
    let snapshot = result.map(|()| (self.target.state_name(), self.target.state_data()));
    self.observed.send(snapshot).unwrap();
    Ok(())
  }
}

fn write_during_receive(
  write: StateWrite,
  initial: StateSnapshot,
  requests: impl IntoIterator<Item = StateSnapshot>,
) -> Vec<StateObservation> {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  spec.system().set_clock(Arc::new(ManualClock::new()));
  let target =
    Arc::new(TestFsmRef::new(spec.system_mut(), || clock_machine(Log::default(), Some(Duration::from_secs(60)))));
  spec.system_mut().run_until_idle();
  assert_eq!((target.state_name(), target.state_data()), initial);
  let (observed, snapshot) = mpsc::channel();
  let actor = spec.system_mut().actor_of(Props::new(move || StateWriter {
    target: target.clone(),
    write,
    observed: observed.clone(),
  }));
  requests
    .into_iter()
    .map(|request| {
      actor.tell(request, spec.system().dead_letters());
      spec.system_mut().run_until_idle();
      snapshot.try_recv().expect("receive did not report the state")
    })
    .collect()
}

fn expect_state_written_in_receive(write: StateWrite) {
  let trace: StateWriteTrace =
    serde_json::from_str(include_str!("test_fsm_ref_receive_traces.json")).expect("decode the TestFSMRef Quint trace");
  let observations = write_during_receive(write, trace.initial, trace.writes.iter().map(|step| step.write));
  for (observed, step) in observations.into_iter().zip(trace.writes) {
    let observed = observed.expect("set_state panicked during receive");
    assert_eq!(observed, step.snapshot, "receive observed {observed:?} after set_state");
  }
}

#[test]
fn set_state_during_receive_takes_effect() {
  expect_state_written_in_receive(StateWrite::InReceive);
}

#[test]
#[should_panic(expected = "receive observed (1, 0) after set_state")]
fn omitted_set_state_fails_the_immediate_state_check() {
  expect_state_written_in_receive(StateWrite::Omitted);
}

#[test]
fn set_state_while_another_thread_runs_receive_succeeds() {
  assert_eq!(write_during_receive(StateWrite::OnAnotherThread, (1, 0), [(2, 1)]), [Ok((2, 1))]);
}

// The default ShardBoundary clock returns None. Pekko has no clockless system.
// The expectations on it come from docs/design/issue-181-testfsmref.md, section
// 10.4 (item 2) and section 10.7 (item 10).
struct Clockless(ChannelBoundary);

impl ShardBoundary for Clockless {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }
  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }
  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }
  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }
  fn close(&self) {
    self.0.close();
  }
}

fn check_clockless_transition(fail: bool, expected: &str, state: u8) {
  for timeout in [None, Some(OVER)] {
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      SPEC_SYSTEM_NAME,
      Arc::new(Clockless(ChannelBoundary::new())),
      calling_thread_setup(),
      Arc::new(UnwindCatcher),
    );
    let fsm = TestFsmRef::new(&mut system, move || {
      let mut machine = transition_timer(TimerDeliveries::default(), fail);
      machine.when_with_state_timeout(2, Some(OVER), |_, _, _, _| None);
      machine
    });
    assert_eq!(caller_panic(|| fsm.set_state(Some(2), None, timeout)), expected);
    assert_eq!(fsm.state_name(), state);
    fsm.set_state(Some(1), None, None);
    assert_eq!(fsm.state_name(), 1);
  }
}

#[test]
fn clockless_timer_reports_the_missing_clock_after_transition() {
  check_clockless_transition(
    false,
    "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none",
    2,
  );
}

#[test]
fn clockless_timer_preserves_the_transition_failure() {
  check_clockless_transition(true, "boom after timer", 1);
}

// Pekko has no clockless system, so the expectation comes from
// docs/design/issue-181-testfsmref.md, section 10.4 (item 2: the registration
// reports an error) and section 10.7 (item 10: the caller receives it). A timer
// that could not be registered never fires, so it must not read as active, on
// return or after a later `set_state`.
#[test]
fn clockless_timer_that_failed_to_register_is_not_active() {
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    SPEC_SYSTEM_NAME,
    Arc::new(Clockless(ChannelBoundary::new())),
    calling_thread_setup(),
    Arc::new(UnwindCatcher),
  );
  let fsm = TestFsmRef::new(&mut system, || transition_timer(TimerDeliveries::default(), false));
  assert_eq!(
    caller_panic(|| fsm.set_state(Some(2), None, None)),
    "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none"
  );
  assert_eq!(fsm.state_name(), 2);
  assert!(!fsm.is_timer_active("s"), "the timer that failed to register reads as active on return");
  fsm.set_state(Some(1), None, None);
  assert_eq!(fsm.state_name(), 1);
  assert!(!fsm.is_timer_active("s"), "the timer that failed to register reads as active after a later set_state");
}

// TestFSMRefSpec.scala:38-43, "A TestFSMRef must allow access to state data".
#[test]
fn set_state_preserves_data_from_the_preceding_message() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), || {
    let mut machine = Fsm::new();
    machine.start_with(1, "");
    machine.when(1, |_, _, event, _| match event.downcast_ref::<&str>() {
      | Some(&"go") => Some(FsmState::goto(2).using("go")),
      | _ => None,
    });
    machine.when(2, |_, _, _, _| Some(FsmState::stay()));
    machine
  });
  fsm.tell("go", spec.system().dead_letters());
  fsm.set_state(Some(1), None, None);
  assert_eq!(fsm.state_name(), 1);
  assert_eq!(fsm.state_data(), "go");
}

#[test]
fn synchronous_state_timeout_keeps_both_explicit_deadlines() {
  let mut w = ClockWorld::new();
  w.fsm.set_state(Some(1), None, Some(Duration::from_millis(50)));
  w.fsm.set_state(Some(2), Some(7), Some(Duration::from_millis(200)));
  assert_eq!(w.deadline_samples(), [7, 8, 8, 9]);
}

#[test]
fn synchronous_over_limit_keeps_the_old_deadline() {
  let mut w = ClockWorld::new();
  w.fsm.set_state(Some(1), None, Some(Duration::from_millis(50)));
  assert_eq!(w.panic_of(|fsm| fsm.set_state(Some(2), Some(7), Some(OVER))), Some(too_far()));
  assert_eq!(w.deadline_samples(), [7, 8, 8, 8]);
}

fn public_control(sequence: u64, state: u8, data: u32, timeout: Duration) -> FsmControl<u8, u32> {
  FsmControl::SetState { sequence, state: Some(state), data: Some(FsmDataSlot::new(data)), timeout: Some(timeout) }
}

fn check_public_deadlines(direct: bool) {
  let mut w = ClockWorld::new();
  let deliver = |w: &mut ClockWorld, seq, timeout| {
    let control = public_control(seq, 2, 7, timeout);
    let sender = w.system.dead_letters();
    if direct {
      let outcome = w.system.downgrade().receive_directly(&w.fsm.actor_ref(), Message::new(control), sender);
      assert!(matches!(outcome, fraktor_actor_port::supervision::RunOutcome::Completed));
    } else {
      w.fsm.tell(control, sender);
      w.settle();
    }
    assert_eq!(w.fsm.processed_sequence(), seq);
  };
  w.fsm.set_state(None, None, Some(Duration::from_millis(25)));
  w.fsm.set_state(None, None, Some(Duration::from_millis(40)));
  deliver(&mut w, 10, OVER);
  assert!(!w.fsm.is_state_timer_active());
  w.clock.advance(Duration::from_millis(40));
  w.settle();
  assert_eq!(w.fsm.state_data(), 7);
  w.fsm.set_state(None, None, Some(Duration::from_millis(30)));
  deliver(&mut w, 20, Duration::from_millis(50));
  deliver(&mut w, 21, Duration::from_millis(200));
  assert_eq!(w.deadline_samples(), [7, 7, 7, 8]);
}

#[test]
fn public_queued_set_state_replaces_the_deadline() {
  check_public_deadlines(false);
}

#[test]
fn public_direct_set_state_completes_and_replaces_the_deadline() {
  check_public_deadlines(true);
}

#[test]
fn maximum_public_sequence_cannot_acknowledge_a_later_queue_barrier() {
  let mut w = ClockWorld::new();
  let sender = w.system.dead_letters();
  w.fsm.tell(public_control(u64::MAX, 1, 3, OVER), sender.clone());
  w.settle();
  assert_eq!(w.fsm.processed_sequence(), u64::MAX);
  w.fsm.tell(public_control(1, 2, 7, I64_MAX_NANOS), sender);
  w.fsm.set_state(None, None, None);
  assert_eq!((w.fsm.state_name(), w.fsm.state_data()), (2, 7));
}

#[test]
fn omitted_timeout_arms_the_destination_default() {
  let mut w = ClockWorld::with_default(Some(Duration::from_millis(50)));
  w.fsm.set_state(Some(2), Some(7), None);
  assert_eq!(w.deadline_samples(), [7, 8, 8, 8]);
}

#[test]
fn omitted_timeout_keeps_the_old_and_destination_deadlines() {
  let mut w = ClockWorld::with_default(Some(Duration::from_millis(200)));
  w.fsm.set_state(None, None, Some(Duration::from_millis(50)));
  w.fsm.set_state(Some(2), Some(7), None);
  assert_eq!(w.deadline_samples(), [7, 8, 8, 9]);
}

#[test]
fn omitted_timeout_uses_the_state_after_the_preceding_queue() {
  let mut w = ClockWorld::with_default(Some(Duration::from_millis(50)));
  w.fsm.tell(public_control(41, 2, 7, I64_MAX_NANOS), w.system.dead_letters());
  w.fsm.set_state(None, None, None);
  assert_eq!(w.fsm.processed_sequence(), 41);
  assert_eq!(w.deadline_samples(), [7, 8, 8, 8]);
}

#[test]
fn zero_default_fires_once_at_the_same_instant() {
  let mut w = ClockWorld::with_default(Some(Duration::ZERO));
  w.fsm.set_state(Some(2), Some(7), None);
  w.settle();
  assert_eq!(w.fsm.state_data(), 8);
  w.settle();
  assert_eq!(w.fsm.state_data(), 8);
}

#[test]
fn default_at_the_limit_fires_on_its_deadline() {
  let mut w = ClockWorld::with_default(Some(LIMIT));
  w.fsm.set_state(Some(2), Some(7), None);
  w.clock.advance(LIMIT - Duration::from_nanos(1));
  w.settle();
  assert_eq!(w.fsm.state_data(), 7);
  w.clock.advance(Duration::from_nanos(1));
  w.settle();
  assert_eq!(w.fsm.state_data(), 8);
}

fn check_over_limit_default(default: Duration, expected: String) {
  let mut w = ClockWorld::with_default(Some(default));
  w.fsm.set_state(None, None, Some(Duration::from_millis(50)));
  let panic = w.panic_of(|fsm| fsm.set_state(Some(2), Some(7), None));
  assert_eq!((w.fsm.state_name(), w.fsm.state_data()), (2, 7));
  assert_eq!(w.deadline_samples(), [7, 8, 8, 8]);
  w.clock.advance(default - Duration::from_millis(200));
  w.settle();
  assert_eq!(w.fsm.state_data(), 8);
  assert_eq!(w.transitions(), ["T 1->1", "T 1->1", "T 1->2"]);
  w.fsm.set_state(Some(1), None, None);
  assert_eq!(panic, Some(expected));
}

#[test]
fn default_one_nanosecond_over_the_limit_reports_after_transition() {
  check_over_limit_default(OVER, too_far());
}

#[test]
fn registered_max_finite_duration_is_an_over_limit_default() {
  check_over_limit_default(
    I64_MAX_NANOS,
    "Task scheduled with [9223372036] seconds delay, which is too far in future, maximum delay is [21474835] seconds"
      .to_owned(),
  );
}

#[test]
fn explicit_timeout_takes_precedence_over_the_default_in_both_directions() {
  let mut w = ClockWorld::with_default(Some(OVER));
  w.fsm.set_state(Some(2), Some(7), Some(Duration::from_millis(50)));
  assert_eq!(w.deadline_samples(), [7, 8, 8, 8]);
  let mut w = ClockWorld::with_default(Some(Duration::from_millis(50)));
  assert_eq!(w.panic_of(|fsm| fsm.set_state(Some(2), Some(7), Some(OVER))), Some(too_far()));
  assert_eq!(w.deadline_samples(), [7; 4]);
}

#[test]
fn absent_default_and_explicit_disable_preserve_only_the_old_deadline() {
  for (default, timeout) in [(None, None), (Some(Duration::from_millis(200)), Some(I64_MAX_NANOS))] {
    let mut w = ClockWorld::with_default(default);
    w.fsm.set_state(None, None, Some(Duration::from_millis(50)));
    w.fsm.set_state(Some(2), Some(7), timeout);
    assert_eq!(w.deadline_samples(), [7, 8, 8, 8]);
  }
}

fn check_public_omission(direct: bool) {
  for old in [None, Some(Duration::from_millis(25))] {
    let mut w = ClockWorld::with_default(Some(Duration::from_millis(50)));
    w.fsm.set_state(None, None, old);
    let control =
      FsmControl::SetState { sequence: 17, state: Some(2u8), data: Some(FsmDataSlot::new(7u32)), timeout: None };
    let sender = w.system.dead_letters();
    if direct {
      let outcome = w.system.downgrade().receive_directly(&w.fsm.actor_ref(), Message::new(control), sender);
      assert!(matches!(outcome, fraktor_actor_port::supervision::RunOutcome::Completed));
    } else {
      w.fsm.tell(control, sender);
      w.settle();
    }
    assert_eq!(w.fsm.processed_sequence(), 17);
    assert!(!w.fsm.is_state_timer_active());
    assert_eq!(w.deadline_samples(), [7; 4]);
  }
}

#[test]
fn public_queued_omission_cancels_and_ignores_the_default() {
  check_public_omission(false);
}

#[test]
fn public_direct_omission_completes_cancels_and_ignores_the_default() {
  check_public_omission(true);
}

#[test]
fn ordinary_receive_invalidates_the_old_mark_after_default_selection() {
  let mut w = ClockWorld::with_default(Some(Duration::from_millis(200)));
  w.fsm.set_state(None, None, Some(Duration::from_millis(50)));
  w.fsm.set_state(Some(2), Some(7), None);
  w.fsm.tell("ordinary", w.system.dead_letters());
  w.settle();
  assert_eq!(w.deadline_samples(), [7; 4]);
}

#[test]
fn clockless_default_reservation_reports_failure_after_the_transition() {
  let mut system =
    ActorSystem::with_setup(SPEC_SYSTEM_NAME, Arc::new(Clockless(ChannelBoundary::new())), calling_thread_setup());
  let fsm = TestFsmRef::new(&mut system, || clock_machine(Log::default(), Some(Duration::from_millis(50))));
  assert_eq!(
    caller_panic(|| fsm.set_state(Some(2), Some(7), None)),
    "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none"
  );
  assert_eq!((fsm.state_name(), fsm.state_data()), (2, 7));
  fsm.set_state(Some(1), None, None);
}

fn transition_stop_result_for(timeout: Option<Duration>, action: fn(&mut ActorContext<'_>)) -> String {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), move || {
    let mut machine = timeout_fsm();
    machine.when_with_state_timeout(2, Some(OVER), |_, _, _, _| None);
    machine.on_transition(move |ctx, from, to| {
      if (*from, *to) == (1, 2) {
        action(ctx);
      }
    });
    machine
  });
  caller_panic(|| fsm.set_state(Some(2), None, timeout))
}

fn transition_stop_result(action: fn(&mut ActorContext<'_>)) -> String {
  transition_stop_result_for(Some(OVER), action)
}

#[test]
fn current_stop_and_failure_precede_the_destination_default() {
  assert_eq!(transition_stop_result_for(None, |ctx| ctx.stop(&ctx.self_ref())), TERMINATED);
  assert_eq!(
    transition_stop_result_for(None, |ctx| {
      ctx.stop(&ctx.self_ref());
      panic!("failed after stop");
    }),
    "failed after stop"
  );
}

#[test]
fn current_transition_self_stop_precedes_over_limit() {
  assert_eq!(transition_stop_result(|ctx| ctx.stop(&ctx.self_ref())), TERMINATED);
}

#[test]
fn current_transition_stop_with_reply_precedes_over_limit() {
  assert_eq!(transition_stop_result(|ctx| ctx.stop_and_reply_after_termination(ctx.sender(), "done")), TERMINATED);
}

#[test]
fn current_transition_failure_precedes_self_stop() {
  let result = transition_stop_result(|ctx| {
    ctx.stop(&ctx.self_ref());
    panic!("failed after stop");
  });
  assert_eq!(result, "failed after stop");
}

fn spawn_child(ctx: &mut ActorContext<'_>) -> ActorRef {
  ctx.actor_of(Props::new(timer_fsm), "child").unwrap()
}

#[test]
fn stopping_only_the_child_keeps_the_over_limit_result() {
  let result = transition_stop_result(|ctx| {
    let child = spawn_child(ctx);
    ctx.stop(&child);
  });
  assert_eq!(result, too_far());
}

#[test]
fn set_state_after_self_stop_with_a_calling_thread_child_reports_termination() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let system = spec.system_mut();
  let parent = TestFsmRef::new(system, || {
    let mut machine = Fsm::new();
    machine.start_with(1u8, ());
    machine.when(1, |ctx, _, event, _| {
      if event.downcast_ref::<&str>() == Some(&"stop") {
        ctx.stop_and_reply_after_termination(ctx.sender(), "done");
      }
      Some(FsmState::stay())
    });
    machine
  });
  let child = TestFsmRef::with_supervisor(system, timer_fsm, &parent.actor_ref());
  system.run_until_idle();
  parent.tell("stop", system.dead_letters());
  assert!(system.run_one());
  assert!(system.is_actor_terminated(&child.actor_ref()));
  assert!(system.is_actor_terminated(&parent.actor_ref()));
  assert_eq!(caller_panic(|| parent.set_state(None, None, Some(OVER))), TERMINATED);
}

#[test]
fn clockless_default_failure_precedes_the_same_frames_self_stop() {
  let mut system =
    ActorSystem::with_setup(SPEC_SYSTEM_NAME, Arc::new(Clockless(ChannelBoundary::new())), calling_thread_setup());
  let fsm = TestFsmRef::new(&mut system, || {
    let mut machine = clock_machine(Log::default(), Some(Duration::from_millis(50)));
    machine.on_transition(|ctx, from, to| {
      if (*from, *to) == (1, 2) {
        ctx.stop(&ctx.self_ref());
      }
    });
    machine
  });
  assert_eq!(
    caller_panic(|| fsm.set_state(Some(2), Some(7), None)),
    "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none"
  );
}

fn check_set_state_transition_timer_deadline_from_call_site(fail: bool) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let system = spec.system_mut();
  let clock = ManualClock::new();
  system.set_clock(Arc::new(clock.clone()));
  let deliveries = TimerDeliveries::default();
  let log = deliveries.clone();
  let trans_clock = clock.clone();
  let fsm = TestFsmRef::new(system, move || {
    let mut machine = Fsm::new();
    machine.start_with(1u8, ());
    for state in [1u8, 2u8] {
      let deliveries = log.clone();
      machine.when(state, move |ctx, _, event, _| {
        if event.downcast_ref::<&str>() == Some(&"tick") {
          deliveries.lock().unwrap().push(ctx.sender());
        }
        Some(FsmState::stay())
      });
    }
    let clock = trans_clock.clone();
    machine.on_transition_with_view(move |_, view, from, to| {
      if (*from, *to) == (1, 2) {
        view.start_single_timer("s", Message::new("tick"), Duration::from_millis(100));
        clock.advance(Duration::from_millis(60));
        assert!(!fail, "boom after timer");
      }
    });
    machine
  });
  let transition = || fsm.set_state(Some(2), None, None);
  if fail {
    assert_eq!(caller_panic(transition), "boom after timer");
  } else {
    transition();
  }
  assert!(fsm.is_timer_active("s"));
  assert!(deliveries.lock().unwrap().is_empty());

  clock.advance(Duration::from_millis(39));
  spec.system_mut().run_until_idle();
  assert!(deliveries.lock().unwrap().is_empty());

  clock.advance(Duration::from_millis(1));
  spec.system_mut().run_until_idle();
  assert_eq!(*deliveries.lock().unwrap(), [spec.system().dead_letters()]);
}

#[test]
fn set_state_transition_timer_deadline_starts_at_call_site() {
  check_set_state_transition_timer_deadline_from_call_site(false);
}

#[test]
fn failed_set_state_transition_timer_deadline_starts_at_call_site() {
  check_set_state_transition_timer_deadline_from_call_site(true);
}

struct StrategySupervisor {
  strategy: SupervisorStrategy,
}

impl Actor for StrategySupervisor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct NestedParentSpawner {
  child_strategy: SupervisorStrategy,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for NestedParentSpawner {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let strategy = self.child_strategy.clone();
    let child = context
      .actor_of(Props::new(move || StrategySupervisor { strategy: strategy.clone() }), "nested-parent")
      .expect("nested parent starts");
    *self.child_slot.lock().expect("slot lock") = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct IdleActor;

impl Actor for IdleActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn panicking_fsm() -> Fsm<u8, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, ());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
    if event.downcast_ref::<&str>() == Some(&"advance") {
      return Some(FsmState::goto(2));
    }
    assert!(event.downcast_ref::<&str>() != Some(&"boom"), "fsm failure");
    Some(FsmState::stay())
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
    assert!(event.downcast_ref::<&str>() != Some(&"boom"), "fsm failure");
    Some(FsmState::stay())
  });
  fsm
}

fn self_stopping_transition_fsm() -> Fsm<u8, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, ());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| {
    Some(FsmState::stay())
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| {
    Some(FsmState::stay())
  });
  fsm.on_transition(|ctx, from, to| {
    if (*from, *to) == (1, 2) {
      ctx.stop(&ctx.self_ref());
    }
  });
  fsm
}

fn spawn_nested_parent(spec: &mut FraktorSpec, strategy: SupervisorStrategy) -> ActorRef {
  let slot = Arc::new(Mutex::new(None));
  let slot_for_actor = Arc::clone(&slot);
  let _grandparent = spec.system_mut().actor_of(Props::new(move || NestedParentSpawner {
    child_strategy: strategy.clone(),
    child_slot: Arc::clone(&slot_for_actor),
  }));
  spec.system_mut().run_until_idle();
  let child = slot.lock().expect("slot lock").clone().expect("nested parent started");
  child
}

#[test]
fn supervised_fsm_inherits_top_level_parents_stopping_strategy() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let parent =
    spec.system_mut().actor_of(Props::new(|| StrategySupervisor { strategy: SupervisorStrategy::stopping_strategy() }));
  spec.system_mut().run_until_idle();

  let unnamed = TestFsmRef::with_supervisor(spec.system_mut(), panicking_fsm, &parent);
  let named = TestFsmRef::with_supervisor_and_name(spec.system_mut(), panicking_fsm, &parent, "stopping-child")
    .expect("the name is free");
  let dead_letters = spec.system().dead_letters();

  unnamed.tell("boom", dead_letters.clone());
  named.tell("boom", dead_letters);
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&unnamed.actor_ref()));
  assert!(spec.system().is_actor_terminated(&named.actor_ref()));
  spec.terminate();
}

#[test]
fn supervised_fsm_inherits_nested_parents_custom_decider_and_all_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let custom_parent =
    spawn_nested_parent(&mut spec, SupervisorStrategy::one_for_one(10).with_decider(|_, _| Directive::Stop));
  let custom_fsm = TestFsmRef::with_supervisor(spec.system_mut(), panicking_fsm, &custom_parent);
  let dead_letters = spec.system().dead_letters();
  custom_fsm.tell("boom", dead_letters.clone());
  spec.system_mut().run_until_idle();
  assert!(spec.system().is_actor_terminated(&custom_fsm.actor_ref()));

  let all_for_one_parent = spawn_nested_parent(&mut spec, SupervisorStrategy::all_for_one(0, RestartWindow::Unbounded));
  let failing = TestFsmRef::with_supervisor(spec.system_mut(), panicking_fsm, &all_for_one_parent);
  let sibling = TestFsmRef::with_supervisor(spec.system_mut(), timer_fsm, &all_for_one_parent);
  failing.tell("boom", dead_letters);
  spec.system_mut().run_until_idle();
  assert!(spec.system().is_actor_terminated(&failing.actor_ref()));
  assert!(spec.system().is_actor_terminated(&sibling.actor_ref()));
  spec.terminate();
}

#[test]
fn fsm_under_user_guardian_uses_guardian_supervisor_strategy() {
  let setup = ActorSystemSetup::empty()
    .and(Dispatchers::new(vec![DispatcherConfig {
      id: CALLING_THREAD_DISPATCHER_ID.to_string(),
      kind: DispatcherKind::CallingThread,
    }]))
    .and(GuardianSupervisorStrategy::new(SupervisorStrategy::stopping_strategy));
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    SPEC_SYSTEM_NAME,
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
  let guardian_path =
    ActorPath::from_string(&format!("fraktor://{SPEC_SYSTEM_NAME}")).expect("root path parses").with_child("user");
  let user_guardian = system.resolve_actor_ref(&guardian_path);
  let fsm = TestFsmRef::with_supervisor(&mut system, panicking_fsm, &user_guardian);
  let dead_letters = system.dead_letters();
  fsm.tell("boom", dead_letters);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&fsm.actor_ref()));
  system.terminate();
}

#[test]
fn creation_refuses_system_without_calling_thread_dispatcher() {
  let mut system = ActorSystem::new(SPEC_SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
  let top_level = TestFsmRef::with_name(&mut system, timer_fsm, "no-ctd-top");
  match top_level {
    | Err(ActorCreationError::Configuration(error)) => {
      assert!(error.to_string().contains(CALLING_THREAD_DISPATCHER_ID), "unexpected error: {error}");
    },
    | Err(other) => panic!("expected configuration error, got {other}"),
    | Ok(_) => panic!("expected configuration error when calling-thread dispatcher is missing"),
  }

  let parent = system.actor_of(Props::new(|| IdleActor));
  system.run_until_idle();
  let child = TestFsmRef::with_supervisor_and_name(&mut system, timer_fsm, &parent, "no-ctd-child");
  match child {
    | Err(ActorCreationError::Configuration(error)) => {
      assert!(error.to_string().contains(CALLING_THREAD_DISPATCHER_ID), "unexpected error: {error}");
    },
    | Err(other) => panic!("expected configuration error, got {other}"),
    | Ok(_) => panic!("expected configuration error when calling-thread dispatcher is missing"),
  }
  system.terminate();
}

#[test]
fn fsm_uses_calling_thread_dispatcher_and_honors_override() {
  let mut default_spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let default_fsm = TestFsmRef::new(default_spec.system_mut(), self_stopping_transition_fsm);
  assert_eq!(caller_panic(|| default_fsm.set_state(Some(2), None, None)), TERMINATED);
  assert!(default_spec.system().is_actor_terminated(&default_fsm.actor_ref()));
  default_spec.terminate();

  let mut overridden_spec = FraktorSpec::with_dispatchers(
    SPEC_SYSTEM_NAME,
    vec![DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::Pinned }],
  );
  let overridden_fsm = TestFsmRef::new(overridden_spec.system_mut(), self_stopping_transition_fsm);
  assert_eq!(caller_panic(|| overridden_fsm.set_state(Some(2), None, None)), TERMINATED);
  assert!(!overridden_spec.system().is_actor_terminated(&overridden_fsm.actor_ref()));
  overridden_spec.system_mut().run_until_idle();
  assert!(overridden_spec.system().is_actor_terminated(&overridden_fsm.actor_ref()));
  overridden_spec.terminate();
}

#[test]
fn creation_under_unstarted_supervisor_panics_like_test_actor_ref() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let parent = spec.system_mut().actor_of(Props::new(|| IdleActor));
  let message = caller_panic(|| {
    let _fsm = TestFsmRef::with_supervisor(spec.system_mut(), timer_fsm, &parent);
  });
  assert_eq!(
    message,
    "cannot attach a TestActor to an unstarted top-level actor, ensure that it is started by sending a message and observing the reply"
  );
  spec.terminate();
}

#[test]
fn self_stop_during_set_state_terminates_immediately() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), self_stopping_transition_fsm);
  assert_eq!(caller_panic(|| fsm.set_state(Some(2), None, None)), TERMINATED);
  assert_eq!(
    caller_panic(|| {
      let _ = fsm.state_name();
    }),
    TERMINATED
  );
  spec.terminate();
}

#[test]
fn supervised_fsm_restarts_under_default_strategy_parent() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let parent =
    spec.system_mut().actor_of(Props::new(|| StrategySupervisor { strategy: SupervisorStrategy::default_strategy() }));
  spec.system_mut().run_until_idle();

  let fsm = TestFsmRef::with_supervisor(spec.system_mut(), panicking_fsm, &parent);
  let dead_letters = spec.system().dead_letters();
  fsm.tell("advance", dead_letters.clone());
  spec.system_mut().run_until_idle();
  assert_eq!(fsm.state_name(), 2);

  fsm.tell("boom", dead_letters);
  spec.system_mut().run_until_idle();
  assert!(!spec.system().is_actor_terminated(&fsm.actor_ref()));
  assert_eq!(fsm.state_name(), 1);
  spec.terminate();
}

#[test]
fn invalid_and_duplicate_names_return_invalid_name_error() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let parent = spec.system_mut().actor_of(Props::new(|| IdleActor));
  spec.system_mut().run_until_idle();

  assert!(matches!(TestFsmRef::with_name(spec.system_mut(), timer_fsm, ""), Err(ActorCreationError::InvalidName(_))));
  assert!(matches!(
    TestFsmRef::with_name(spec.system_mut(), timer_fsm, "$reserved"),
    Err(ActorCreationError::InvalidName(_))
  ));
  let _first = TestFsmRef::with_name(spec.system_mut(), timer_fsm, "dup-top").expect("first name succeeds");
  assert!(matches!(
    TestFsmRef::with_name(spec.system_mut(), timer_fsm, "dup-top"),
    Err(ActorCreationError::InvalidName(_))
  ));

  assert!(matches!(
    TestFsmRef::with_supervisor_and_name(spec.system_mut(), timer_fsm, &parent, ""),
    Err(ActorCreationError::InvalidName(_))
  ));
  let _first_child =
    TestFsmRef::with_supervisor_and_name(spec.system_mut(), timer_fsm, &parent, "dup-child").expect("first child");
  assert!(matches!(
    TestFsmRef::with_supervisor_and_name(spec.system_mut(), timer_fsm, &parent, "dup-child"),
    Err(ActorCreationError::InvalidName(_))
  ));
  spec.terminate();
}

// ---------------------------------------------------------------------------
// #368: `TestFsmRef::set_state_with_stop_reason`
// ---------------------------------------------------------------------------

fn subscribe_dead_letters(system: &mut ActorSystem) -> Log {
  let dead: Log = Log::default();
  let sink = Arc::clone(&dead);
  let collector = system.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      sink.lock().unwrap().push(letter.sender().path().name().to_string());
    }
  });
  system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
  dead
}

#[test]
fn issue368_r7_set_state_with_stop_reason_returns_and_stops_without_transition() {
  let reasons: [(&str, FsmStopReason); 3] = [
    ("normal", FsmStopReason::Normal),
    ("shutdown", FsmStopReason::Shutdown),
    ("failure", FsmStopReason::failure("boom")),
  ];

  for (label, reason) in reasons {
    let mut world = ClockWorld::new();
    let transitions = Arc::new(Mutex::new(Vec::<Transition<u8>>::new()));
    let sink = Arc::clone(&transitions);
    let listener = world.system.function_ref("r7-listener", move |_: Option<&ActorRef>, message: Message| {
      if let Some(transition) = message.downcast_ref::<Transition<u8>>() {
        sink.lock().unwrap().push(transition.clone());
      }
    });
    let dead_letters = world.system.dead_letters();
    world.fsm.tell(SubscribeTransitionCallBack(listener), dead_letters);
    world.settle();

    world.fsm.set_state_with_stop_reason(None, None, None, Some(reason));
    world.settle();

    assert!(world.system.is_actor_terminated(&world.fsm.actor_ref()), "case {label} did not stop");
    assert_eq!(world.transitions(), vec!["T 1->1"], "case {label} must not fire on_transition");
    assert!(transitions.lock().unwrap().is_empty(), "case {label} must not notify Transition listeners");
    assert_eq!(
      world.panic_of(|fsm| {
        let _ = fsm.state_name();
      }),
      Some(TERMINATED.to_string()),
      "case {label} state_name after stop"
    );
    assert_eq!(
      world.panic_of(|fsm| fsm.set_state(Some(2), None, None)),
      Some(TERMINATED.to_string()),
      "case {label} set_state after stop"
    );
  }
}

#[test]
fn issue368_r8_set_state_with_stop_reason_ignores_over_limit_timeout_and_missing_state() {
  let mut world = ClockWorld::new();
  let dead = subscribe_dead_letters(&mut world.system);

  world.fsm.start_single_timer("existing", Message::new("tick"), Duration::from_millis(100));
  world.fsm.set_state(None, None, Some(Duration::from_millis(200)));
  world.settle();

  world.fsm.set_state_with_stop_reason(Some(NOWHERE), Some(77), Some(OVER), Some(FsmStopReason::Normal));
  world.settle();

  assert!(world.system.is_actor_terminated(&world.fsm.actor_ref()));
  // `initialize()` reports `1->1` once and the setup `set_state` reports it
  // again: Pekko's `State.notifies` is true for the state `TestFSMRef.setState`
  // builds. `a_restarted_machine_reads_its_state_timer_as_inactive` pins the
  // same count. The stop that follows reports nothing more.
  assert_eq!(world.transitions(), vec!["T 1->1", "T 1->1"]);

  world.clock.advance(Duration::from_secs(1));
  world.settle();
  assert!(dead.lock().unwrap().is_empty(), "expected no dead letters, got {:?}", dead.lock().unwrap());
}

#[test]
fn issue368_r9_set_state_with_stop_reason_preserves_recorded_stop_reason_timer() {
  let mut world = ClockWorld::new();
  let dead = subscribe_dead_letters(&mut world.system);

  world.fsm.set_state(Some(NOWHERE), None, None);
  world.settle();
  assert!(!world.system.is_actor_terminated(&world.fsm.actor_ref()));

  world.fsm.start_single_timer("t", Message::new("tick"), Duration::from_millis(100));
  world.fsm.set_state_with_stop_reason(None, None, None, Some(FsmStopReason::Normal));
  world.settle();

  assert!(world.system.is_actor_terminated(&world.fsm.actor_ref()));
  world.clock.advance(Duration::from_millis(99));
  world.settle();
  assert!(dead.lock().unwrap().is_empty());

  world.clock.advance(Duration::from_millis(1));
  world.settle();
  assert_eq!(*dead.lock().unwrap(), vec!["deadLetters".to_string()]);

  world.clock.advance(Duration::from_secs(1));
  world.settle();
  assert_eq!(*dead.lock().unwrap(), vec!["deadLetters".to_string()]);
}

struct StoppedFsmStateTimers {
  spec: FraktorSpec,
  clock: ManualClock,
  actor: ActorRef,
  dead_letters: Arc<Mutex<Vec<DeadLetter>>>,
}

// #562: `set_state` leaves earlier state timer reservations standing beside
// the newest one (`FsmTimerSlot::State` and `FsmTimerSlot::StateExtra`), so
// `terminate` cancels only the newest reservation (`FSM.scala:939`). Every
// surviving state timeout that fires after stop must still carry the machine
// itself as `DeadLetter.sender` (`FSM.scala:901-904`, `Actor.scala:518`).
fn stop_fsm_with_pending_state_timers() -> StoppedFsmStateTimers {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let clock = ManualClock::new();
  spec.system_mut().set_clock(Arc::new(clock.clone()));

  let dead_letters: Arc<Mutex<Vec<DeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let sink = dead_letters.clone();
  let collector =
    spec.system_mut().function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        sink.lock().unwrap().push(letter.clone());
      }
    });
  spec.system_mut().event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());

  let fsm = TestFsmRef::new(spec.system_mut(), || {
    let mut machine = Fsm::new();
    machine.start_with(0u8, ());
    machine.when(0, |_, _, event, _| {
      if event.downcast_ref::<&str>() == Some(&"arm") {
        return Some(FsmState::goto(1).for_max(FsmTimeout::After(Duration::from_millis(40))));
      }
      Some(FsmState::stay())
    });
    machine.when(1, |_, _, _, _| Some(FsmState::stay()));
    machine
  });
  let actor = fsm.actor_ref();

  // Step 1: ordinary message transition arms `FsmTimerSlot::State` at +40ms.
  fsm.tell("arm", spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  assert_eq!(fsm.state_name(), 1);

  // Step 2 & 3: synchronous `set_state` adds `StateExtra` at +60ms and +80ms.
  fsm.set_state(Some(1), None, Some(Duration::from_millis(60)));
  fsm.set_state(Some(1), None, Some(Duration::from_millis(80)));

  // Step 4: stop cancels only the latest reservation (+80ms), leaving +40ms
  // (`State`) and +60ms (`StateExtra`) to fire after stop.
  spec.system_mut().stop(&actor);
  spec.system_mut().run_until_idle();
  assert!(spec.system().is_actor_terminated(&actor));
  StoppedFsmStateTimers { spec, clock, actor, dead_letters }
}

#[test]
fn post_stop_firing_surviving_set_state_timers_use_fsm_as_dead_letter_sender() {
  let StoppedFsmStateTimers { mut spec, clock, actor, dead_letters } = stop_fsm_with_pending_state_timers();
  let letters_for_actor = || -> Vec<DeadLetter> {
    dead_letters.lock().unwrap().iter().filter(|letter| letter.recipient() == &actor).cloned().collect()
  };
  assert!(letters_for_actor().is_empty(), "unexpected dead letter before deadlines elapsed");

  clock.advance(Duration::from_millis(40));
  spec.system_mut().run_until_idle();
  let after_state = letters_for_actor();
  assert_eq!(after_state.len(), 1, "surviving State timer did not fire after stop");
  assert_eq!(*after_state[0].sender(), actor, "State timer DeadLetter sender must be fsm_self");

  clock.advance(Duration::from_millis(20));
  spec.system_mut().run_until_idle();
  let after_extra = letters_for_actor();
  assert_eq!(after_extra.len(), 2, "surviving StateExtra timer did not fire after stop");
  assert_eq!(*after_extra[1].sender(), actor, "StateExtra timer DeadLetter sender must be fsm_self");

  clock.advance(Duration::from_millis(20));
  spec.system_mut().run_until_idle();
  assert_eq!(letters_for_actor().len(), 2, "cancelled latest StateExtra timer fired after stop");

  spec.terminate();
}

#[test]
fn post_stop_firing_surviving_state_timers_keeps_deadlines_and_senders_across_clock_swaps() {
  let StoppedFsmStateTimers { mut spec, clock, actor, dead_letters } = stop_fsm_with_pending_state_timers();

  clock.advance(Duration::from_millis(10));
  let intermediate_clock = ManualClock::new();
  intermediate_clock.advance(Duration::from_secs(9));
  spec.system().set_clock(Arc::new(intermediate_clock.clone()));
  intermediate_clock.advance(Duration::from_millis(10));
  spec.system_mut().run_until_idle();
  assert!(
    !dead_letters.lock().unwrap().iter().any(|letter| letter.recipient() == &actor),
    "a state timer fired before its deadline on the intermediate clock"
  );

  let final_clock = ManualClock::new();
  spec.system().set_clock(Arc::new(final_clock.clone()));

  // Both swaps occurred before the first deadline. The remaining delays are
  // 20 ms for State and 40 ms for StateExtra. At 60 ms the cancelled
  // reservation would have expired. Each sample checks newly arrived letters.
  for (delta, fires) in [(19, false), (1, true), (19, false), (1, true), (19, false), (1, false)] {
    final_clock.advance(Duration::from_millis(delta));
    spec.system_mut().run_until_idle();
    let letters = mem::take(&mut *dead_letters.lock().unwrap());
    let senders: Vec<_> =
      letters.into_iter().filter(|letter| letter.recipient() == &actor).map(|letter| letter.sender().clone()).collect();
    let expected = if fires { slice::from_ref(&actor) } else { &[] };
    assert_eq!(senders.as_slice(), expected, "wrong new DeadLetter senders at {:?}", final_clock.monotonic());
  }

  spec.terminate();
}
