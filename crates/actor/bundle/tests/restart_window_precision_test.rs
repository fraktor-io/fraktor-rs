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

// End-to-end regression tests for restart window millisecond truncation and the
// Pekko `Int.MaxValue` millisecond cap (`FaultHandling.scala:548-550, 660-663`,
// `SupervisorSpec.scala:616-639`).
//
// Each case runs against a real `ActorSystem` driven by a nanosecond-precision
// `ManualClock(Mutex<Duration>)` so no test sleeps or depends on wall-clock
// timing.

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::DefaultTimeout;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "RestartWindowPrecisionTest";
const PEKKO_MAX_WINDOW_MILLIS: u64 = i32::MAX as u64;
const THIRTY_DAYS: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const TWENTY_FIVE_DAYS: Duration = Duration::from_secs(25 * 24 * 60 * 60);

#[derive(Clone, Copy)]
struct Ping;

#[derive(Clone, Copy)]
struct Crash;

struct ManualClock(Mutex<Duration>);

impl ManualClock {
  fn new(initial: Duration) -> Self {
    Self(Mutex::new(initial))
  }

  fn set(&self, now: Duration) {
    *self.0.lock().expect("the manual clock lock is not poisoned") = now;
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().expect("the manual clock lock is not poisoned")
  }
}

fn restart_on_throwable(_child: &ActorRef, _failure: &FailureCause) -> Directive {
  Directive::Restart
}

struct SupervisorActor {
  strategy: SupervisorStrategy,
  created: u32,
}

impl Actor for SupervisorActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("worker-{}", self.created);
    self.created += 1;
    let child = context.actor_of(props.clone(), &name).expect("the supervisor starts its worker");
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct CountingWorker {
  pings: Arc<AtomicUsize>,
  restarts: Arc<AtomicUsize>,
}

impl Actor for CountingWorker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Ping>().is_some() {
      self.pings.fetch_add(1, Ordering::SeqCst);
      return Ok(());
    }
    assert!(message.downcast_ref::<Crash>().is_none(), "Crashing...");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn supervisor(spec: &mut FraktorSpec, strategy: SupervisorStrategy) -> ActorRef {
  spec.system_mut().actor_of(Props::new(move || SupervisorActor { strategy: strategy.clone(), created: 0 }))
}

fn worker_under(spec: &FraktorSpec, boss: &ActorRef) -> (ActorRef, Arc<AtomicUsize>, Arc<AtomicUsize>) {
  let pings = Arc::new(AtomicUsize::new(0));
  let restarts = Arc::new(AtomicUsize::new(0));
  let props = Props::new({
    let pings = Arc::clone(&pings);
    let restarts = Arc::clone(&restarts);
    move || CountingWorker { pings: Arc::clone(&pings), restarts: Arc::clone(&restarts) }
  });
  let timeout = DefaultTimeout::timeout(spec.system());
  let worker = boss
    .ask_with_timeout(props, timeout)
    .await_result(timeout.duration())
    .downcast_ref::<ActorRef>()
    .cloned()
    .expect("the worker handle");
  (worker, pings, restarts)
}

#[test]
fn one_for_one_submillisecond_window_reopens_at_1ms_plus_1ns() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
  let strategy = SupervisorStrategy::one_for_one_with_window(
    RestartLimit::new(1),
    RestartWindow::Within(Duration::from_micros(1_500)),
  )
  .with_decider(restart_on_throwable);
  let boss = supervisor(&mut spec, strategy);
  let (worker, pings, restarts) = worker_under(&spec, &boss);

  worker.tell(Crash, spec.test_actor());
  worker.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the first crash at t=0 restarts the worker");
  assert_eq!(pings.load(Ordering::SeqCst), 1, "the post-restart ping is served");
  assert!(!spec.system().is_actor_terminated(&worker), "the worker stays alive after its first restart");

  // 1_500us truncates to 1ms, so 1ms + 1ns is past the window and reopens it.
  clock.set(Duration::from_millis(1) + Duration::from_nanos(1));
  worker.tell(Crash, spec.test_actor());
  worker.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 2, "the crash at 1ms + 1ns reopens the truncated 1ms window");
  assert_eq!(pings.load(Ordering::SeqCst), 2, "the worker serves messages after its second restart");
  assert!(!spec.system().is_actor_terminated(&worker), "the worker remains alive after the second restart");
  spec.terminate();
}

#[test]
fn one_for_one_submillisecond_window_stops_at_1ms_inclusive_boundary() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
  let strategy = SupervisorStrategy::one_for_one_with_window(
    RestartLimit::new(1),
    RestartWindow::Within(Duration::from_micros(1_500)),
  )
  .with_decider(restart_on_throwable);
  let boss = supervisor(&mut spec, strategy);
  let (worker, _pings, restarts) = worker_under(&spec, &boss);

  worker.tell(Crash, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the first crash at t=0 restarts the worker");
  assert!(!spec.system().is_actor_terminated(&worker), "the worker stays alive after its first restart");

  // Exactly 1ms is inside the truncated 1ms window (`<=` boundary).
  clock.set(Duration::from_millis(1));
  worker.tell(Crash, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the second crash on the 1ms boundary is denied");
  assert!(spec.system().is_actor_terminated(&worker), "the worker stops on the inclusive 1ms boundary");
  spec.terminate();
}

#[test]
fn all_for_one_submillisecond_window_reopens_for_all_siblings_at_1200us() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Within(Duration::from_micros(1_500)));
  let boss = supervisor(&mut spec, strategy);
  let (first, first_pings, first_restarts) = worker_under(&spec, &boss);
  let (second, second_pings, second_restarts) = worker_under(&spec, &boss);

  first.tell(Crash, spec.test_actor());
  first.tell(Ping, spec.test_actor());
  second.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(first_restarts.load(Ordering::SeqCst), 1, "first sibling restarts on initial crash");
  assert_eq!(second_restarts.load(Ordering::SeqCst), 1, "second sibling restarts on initial crash");
  assert_eq!(first_pings.load(Ordering::SeqCst), 1, "first sibling answers after first restart");
  assert_eq!(second_pings.load(Ordering::SeqCst), 1, "second sibling answers after first restart");

  // 1_500us truncates to 1ms, so 1_200us is past the window and restarts every sibling again.
  clock.set(Duration::from_micros(1_200));
  first.tell(Crash, spec.test_actor());
  first.tell(Ping, spec.test_actor());
  second.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(first_restarts.load(Ordering::SeqCst), 2, "first sibling restarts again past the 1ms truncated window");
  assert_eq!(second_restarts.load(Ordering::SeqCst), 2, "second sibling restarts again past the 1ms truncated window");
  assert_eq!(first_pings.load(Ordering::SeqCst), 2, "first sibling stays responsive after second restart");
  assert_eq!(second_pings.load(Ordering::SeqCst), 2, "second sibling stays responsive after second restart");
  assert!(!spec.system().is_actor_terminated(&first), "first sibling remains alive");
  assert!(!spec.system().is_actor_terminated(&second), "second sibling remains alive");
  spec.terminate();
}

#[test]
fn one_for_one_thirty_day_window_reopens_after_int_max_millis_plus_1ns() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(THIRTY_DAYS))
    .with_decider(restart_on_throwable);
  let boss = supervisor(&mut spec, strategy);
  let (worker, pings, restarts) = worker_under(&spec, &boss);

  worker.tell(Crash, spec.test_actor());
  worker.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the first crash at t=0 restarts the worker");
  assert_eq!(pings.load(Ordering::SeqCst), 1, "the post-restart ping is served");

  // 30 days is capped to Int.MaxValue ms (2_147_483_647 ms), so +1ns reopens the window.
  clock.set(Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS) + Duration::from_nanos(1));
  worker.tell(Crash, spec.test_actor());
  worker.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 2, "the crash at Int.MaxValue ms + 1ns reopens the capped window");
  assert_eq!(pings.load(Ordering::SeqCst), 2, "the worker serves messages after its second restart");
  assert!(!spec.system().is_actor_terminated(&worker), "the worker remains alive after the second restart");
  spec.terminate();
}

#[test]
fn one_for_one_thirty_day_window_stops_at_int_max_millis_inclusive_boundary() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(THIRTY_DAYS))
    .with_decider(restart_on_throwable);
  let boss = supervisor(&mut spec, strategy);
  let (worker, _pings, restarts) = worker_under(&spec, &boss);

  worker.tell(Crash, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the first crash at t=0 restarts the worker");

  // Exactly Int.MaxValue ms is still inside the capped window (`<=` boundary).
  clock.set(Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS));
  worker.tell(Crash, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the second crash on the Int.MaxValue ms boundary is denied");
  assert!(spec.system().is_actor_terminated(&worker), "the worker stops on the inclusive Int.MaxValue ms boundary");
  spec.terminate();
}

#[test]
fn all_for_one_thirty_day_window_reopens_for_all_siblings_at_25_days() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Within(THIRTY_DAYS));
  let boss = supervisor(&mut spec, strategy);
  let (first, first_pings, first_restarts) = worker_under(&spec, &boss);
  let (second, second_pings, second_restarts) = worker_under(&spec, &boss);

  first.tell(Crash, spec.test_actor());
  first.tell(Ping, spec.test_actor());
  second.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(first_restarts.load(Ordering::SeqCst), 1, "first sibling restarts on initial crash");
  assert_eq!(second_restarts.load(Ordering::SeqCst), 1, "second sibling restarts on initial crash");
  assert_eq!(first_pings.load(Ordering::SeqCst), 1, "first sibling answers after first restart");
  assert_eq!(second_pings.load(Ordering::SeqCst), 1, "second sibling answers after first restart");

  // 25 days exceeds the Int.MaxValue ms cap (~24.855 days), so both siblings restart again.
  clock.set(TWENTY_FIVE_DAYS);
  first.tell(Crash, spec.test_actor());
  first.tell(Ping, spec.test_actor());
  second.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(first_restarts.load(Ordering::SeqCst), 2, "first sibling restarts again past the Int.MaxValue ms cap");
  assert_eq!(second_restarts.load(Ordering::SeqCst), 2, "second sibling restarts again past the Int.MaxValue ms cap");
  assert_eq!(first_pings.load(Ordering::SeqCst), 2, "first sibling stays responsive after second restart");
  assert_eq!(second_pings.load(Ordering::SeqCst), 2, "second sibling stays responsive after second restart");
  assert!(!spec.system().is_actor_terminated(&first), "first sibling remains alive");
  assert!(!spec.system().is_actor_terminated(&second), "second sibling remains alive");
  spec.terminate();
}

// Mirrors Pekko `SupervisorSpec.scala:616-627`:
// `OneForOneStrategy(maxNrOfRetries = 2, withinTimeRange = 30.days)` stops on
// the third failure inside the same window rather than overflowing into
// unlimited restarts.
#[test]
fn one_for_one_thirty_day_window_stops_on_third_failure_within_window() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock)));
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::new(2), RestartWindow::Within(THIRTY_DAYS))
    .with_decider(restart_on_throwable);
  let boss = supervisor(&mut spec, strategy);
  let (worker, pings, restarts) = worker_under(&spec, &boss);

  worker.tell(Crash, spec.test_actor());
  worker.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 1, "first failure restarts the worker");
  assert_eq!(pings.load(Ordering::SeqCst), 1, "worker responds after first restart");

  worker.tell(Crash, spec.test_actor());
  worker.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 2, "second failure restarts the worker");
  assert_eq!(pings.load(Ordering::SeqCst), 2, "worker responds after second restart");
  assert!(!spec.system().is_actor_terminated(&worker), "worker is still alive after two restarts");

  worker.tell(Crash, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(restarts.load(Ordering::SeqCst), 2, "third failure inside the 30-day window does not restart");
  assert!(spec.system().is_actor_terminated(&worker), "worker stops on the third failure");
  spec.terminate();
}

// Mirrors Pekko `SupervisorSpec.scala:629-639`:
// `AllForOneStrategy(maxNrOfRetries = 2, withinTimeRange = 30.days)` stops on
// the third failure inside the same window rather than overflowing into
// unlimited restarts.
#[test]
fn all_for_one_thirty_day_window_stops_on_third_failure_within_window() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock)));
  let strategy = SupervisorStrategy::all_for_one(2, RestartWindow::Within(THIRTY_DAYS));
  let boss = supervisor(&mut spec, strategy);
  let (first, first_pings, first_restarts) = worker_under(&spec, &boss);
  let (second, second_pings, second_restarts) = worker_under(&spec, &boss);

  first.tell(Crash, spec.test_actor());
  first.tell(Ping, spec.test_actor());
  second.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(first_restarts.load(Ordering::SeqCst), 1, "first failure restarts first sibling");
  assert_eq!(second_restarts.load(Ordering::SeqCst), 1, "first failure restarts second sibling");
  assert_eq!(first_pings.load(Ordering::SeqCst), 1, "first sibling responds after first restart");
  assert_eq!(second_pings.load(Ordering::SeqCst), 1, "second sibling responds after first restart");

  first.tell(Crash, spec.test_actor());
  first.tell(Ping, spec.test_actor());
  second.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(first_restarts.load(Ordering::SeqCst), 2, "second failure restarts first sibling");
  assert_eq!(second_restarts.load(Ordering::SeqCst), 2, "second failure restarts second sibling");
  assert_eq!(first_pings.load(Ordering::SeqCst), 2, "first sibling responds after second restart");
  assert_eq!(second_pings.load(Ordering::SeqCst), 2, "second sibling responds after second restart");
  assert!(!spec.system().is_actor_terminated(&first), "first sibling is still alive after two restarts");
  assert!(!spec.system().is_actor_terminated(&second), "second sibling is still alive after two restarts");

  first.tell(Crash, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(first_restarts.load(Ordering::SeqCst), 2, "third failure inside the 30-day window does not restart first");
  assert_eq!(
    second_restarts.load(Ordering::SeqCst),
    2,
    "third failure inside the 30-day window does not restart second"
  );
  assert!(spec.system().is_actor_terminated(&first), "first sibling stops on the third failure");
  assert!(spec.system().is_actor_terminated(&second), "second sibling stops on the third failure");
  spec.terminate();
}
