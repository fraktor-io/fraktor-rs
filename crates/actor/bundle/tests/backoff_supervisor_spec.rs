// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ports all 13 cases of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/pattern/BackoffSupervisorSpec.scala`.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::backoff::{
  options::{BackoffOnFailureOptions, BackoffOnStopOptions, BackoffOptionsError},
  BackoffOpts, BackoffSupervisor,
};
use fraktor_actor_kernel::kernel::pattern::{
  backoff::CurrentChild, backoff::GetCurrentChild, backoff::GetRestartCount, backoff::Reset, backoff::RestartCount,
  calculate_delay,
};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;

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

fn new_system() -> (ActorSystem, Arc<ManualClock>) {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64));
  let clock = Arc::new(ManualClock::new());
  let setup = setup.with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
  let system = ActorSystem::with_setup_and_failure_catcher(
    "BackoffSupervisorSpec",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
  (system, clock)
}

fn advance(system: &mut ActorSystem, clock: &ManualClock, total: Duration) {
  let mut remaining = total;
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(TICK);
    clock.advance(delta);
    remaining -= delta;
    for _ in 0..1000 {
      if !matches!(system.advance_scheduler_tick(), TickOutcome::Advanced) {
        break;
      }
    }
    system.run_until_idle();
  }
}

struct Child {
  probe: ActorRef,
}

impl Child {
  fn props(probe: ActorRef) -> Props {
    Props::new(move || Self { probe: probe.clone() })
  }
}

impl Actor for Child {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      assert!(text != "boom", "TestException");
      self.probe.tell(text, context.self_ref());
    }
    Ok(())
  }
}

struct ManualChild {
  probe: ActorRef,
}

impl ManualChild {
  fn props(probe: ActorRef) -> Props {
    Props::new(move || Self { probe: probe.clone() })
  }
}

impl Actor for ManualChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      assert!(text != "boom", "TestException");
      self.probe.tell(text, context.self_ref());
      context.parent().tell(Reset, context.self_ref());
    }
    Ok(())
  }
}

fn make_probe(system: &mut ActorSystem, name: &str) -> (ActorRef, Arc<Mutex<Vec<&'static str>>>) {
  let log = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&log);
  let probe = system.function_ref(name, move |_, message: Message| {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      sink.lock().unwrap().push(text);
    }
  });
  (probe, log)
}

fn on_stop_options(props: Props, max_nr_of_retries: i32) -> BackoffOnStopOptions {
  BackoffOpts::on_stop(props, "c1", Duration::from_millis(100), Duration::from_secs(3), 0.2)
    .with_max_nr_of_retries(max_nr_of_retries)
}

fn on_failure_options(props: Props, max_nr_of_retries: i32) -> BackoffOnFailureOptions {
  BackoffOpts::on_failure(props, "c1", Duration::from_millis(100), Duration::from_secs(3), 0.2)
    .with_max_nr_of_retries(max_nr_of_retries)
}

fn current_child(system: &mut ActorSystem, supervisor: &ActorRef) -> Option<ActorRef> {
  let fut = supervisor.ask(GetCurrentChild);
  system.run_until_idle();
  fut
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<CurrentChild>()
    .expect("CurrentChild")
    .actor_ref()
    .cloned()
}

fn restart_count(system: &mut ActorSystem, supervisor: &ActorRef) -> u32 {
  let fut = supervisor.ask(GetRestartCount);
  system.run_until_idle();
  fut
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<RestartCount>()
    .expect("RestartCount")
    .count()
}

// Case 1 (Original L69-81): "start child again when it stops when using `Backoff.onStop`".
#[test]
fn start_child_again_when_it_stops_when_using_backoff_on_stop() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(BackoffSupervisor::props(on_stop_options(Child::props(probe), -1)).unwrap());
  let c1 = current_child(&mut system, &supervisor).expect("initial child");

  c1.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));

  advance(&mut system, &clock, Duration::from_millis(200));
  let c2 = current_child(&mut system, &supervisor).expect("restarted child");
  assert_ne!(c2, c1);
}

// Case 2 (Original L83-90): "forward messages to the child".
#[test]
fn forward_messages_to_the_child() {
  let (mut system, _clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");

  let s_stop = system.actor_of(BackoffSupervisor::props(on_stop_options(Child::props(probe.clone()), -1)).unwrap());
  s_stop.tell("hello", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.lock().unwrap().as_slice(), &["hello"]);

  let s_fail = system.actor_of(BackoffSupervisor::props(on_failure_options(Child::props(probe), -1)).unwrap());
  s_fail.tell("hello", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.lock().unwrap().as_slice(), &["hello", "hello"]);
}

// Case 3 (Original L92-117): "support custom supervision strategy".
#[test]
fn support_custom_supervision_strategy() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");

  let stopping = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider(|_, _| Directive::Stop);
  let restarting = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider(|_, _| Directive::Restart);

  let s1 = system.actor_of(
    BackoffSupervisor::props(on_stop_options(Child::props(probe.clone()), -1).with_supervisor_strategy(stopping))
      .unwrap(),
  );
  let c1 = current_child(&mut system, &s1).expect("c1");
  c1.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));
  advance(&mut system, &clock, Duration::from_millis(200));
  assert_ne!(current_child(&mut system, &s1).expect("c1 restarted"), c1);

  let s2 = system.actor_of(
    BackoffSupervisor::props(on_failure_options(Child::props(probe), -1).with_supervisor_strategy(restarting)).unwrap(),
  );
  let c2 = current_child(&mut system, &s2).expect("c2");
  c2.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c2));
  advance(&mut system, &clock, Duration::from_millis(200));
  assert_ne!(current_child(&mut system, &s2).expect("c2 restarted"), c2);
}

// Case 4 (Original L119-139): "support default stopping strategy when using `Backoff.onStop`".
#[test]
fn support_default_stopping_strategy_when_using_backoff_on_stop() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(
    BackoffSupervisor::props(on_stop_options(Child::props(probe), -1).with_default_stopping_strategy()).unwrap(),
  );
  let c1 = current_child(&mut system, &supervisor).expect("c1");
  assert_eq!(restart_count(&mut system, &supervisor), 0);

  c1.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));

  advance(&mut system, &clock, Duration::from_millis(200));
  let c2 = current_child(&mut system, &supervisor).expect("c2");
  assert_ne!(c2, c1);
  assert_eq!(restart_count(&mut system, &supervisor), 1);
}

// Case 5 (Original L141-186): "support manual reset".
#[test]
fn support_manual_reset() {
  let (mut system, clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");

  let stopping = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider(|_, _| Directive::Stop);
  let restarting = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider(|_, _| Directive::Restart);

  let supervisors = [
    system.actor_of(
      BackoffSupervisor::props(
        on_stop_options(ManualChild::props(probe.clone()), -1).with_manual_reset().with_supervisor_strategy(stopping),
      )
      .unwrap(),
    ),
    system.actor_of(
      BackoffSupervisor::props(
        on_failure_options(ManualChild::props(probe), -1).with_manual_reset().with_supervisor_strategy(restarting),
      )
      .unwrap(),
    ),
  ];

  for supervisor in supervisors {
    log.lock().unwrap().clear();
    let c1 = current_child(&mut system, &supervisor).expect("c1");
    c1.tell("boom", system.dead_letters());
    system.run_until_idle();
    assert!(system.is_actor_terminated(&c1));
    assert_eq!(restart_count(&mut system, &supervisor), 1);

    advance(&mut system, &clock, Duration::from_millis(200));
    let c2 = current_child(&mut system, &supervisor).expect("c2");
    assert_ne!(c2, c1);

    supervisor.tell("hello", system.dead_letters());
    system.run_until_idle();
    supervisor.tell("hello", system.dead_letters());
    system.run_until_idle();
    assert_eq!(log.lock().unwrap().as_slice(), &["hello", "hello"]);
    assert_eq!(restart_count(&mut system, &supervisor), 0);
  }
}

// Case 6 (Original L188-212): "reply to sender if replyWhileStopped is specified".
#[test]
fn reply_to_sender_if_reply_while_stopped_is_specified() {
  let (mut system, _clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(Child::props(probe), "c1", Duration::from_secs(100), Duration::from_secs(300), 0.2)
        .with_max_nr_of_retries(-1)
        .with_reply_while_stopped("child was stopped"),
    )
    .unwrap(),
  );
  let c1 = current_child(&mut system, &supervisor).expect("c1");
  assert_eq!(restart_count(&mut system, &supervisor), 0);

  c1.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));
  assert_eq!(restart_count(&mut system, &supervisor), 1);

  let reply = supervisor.ask("boom");
  system.run_until_idle();
  assert_eq!(
    *reply
      .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .downcast_ref::<&'static str>()
      .unwrap(),
    "child was stopped"
  );
}

struct StoppedHandler;

impl Actor for StoppedHandler {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&"still there?") = message.downcast_ref::<&'static str>() {
      context.sender().tell("not here!", context.self_ref());
    }
    Ok(())
  }
}

// Case 7 (Original L214-244): "use provided actor while stopped and withHandlerWhileStopped is specified".
#[test]
fn use_provided_actor_while_stopped_and_with_handler_while_stopped_is_specified() {
  let (mut system, _clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let handler = system.actor_of(Props::new(|| StoppedHandler));
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(Child::props(probe), "c1", Duration::from_secs(100), Duration::from_secs(300), 0.2)
        .with_max_nr_of_retries(-1)
        .with_handler_while_stopped(handler),
    )
    .unwrap(),
  );
  let c1 = current_child(&mut system, &supervisor).expect("c1");
  assert_eq!(restart_count(&mut system, &supervisor), 0);

  c1.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));
  assert_eq!(restart_count(&mut system, &supervisor), 1);

  let reply = supervisor.ask("still there?");
  system.run_until_idle();
  assert_eq!(
    *reply
      .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .downcast_ref::<&'static str>()
      .unwrap(),
    "not here!"
  );
}

// Case 8 (Original L246-270): "not reply to sender if replyWhileStopped is NOT specified".
#[test]
fn not_reply_to_sender_if_reply_while_stopped_is_not_specified() {
  let (mut system, _clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let dead_letters = Arc::new(Mutex::new(Vec::new()));
  let dl_sink = Arc::clone(&dead_letters);
  let dl_listener = system.function_ref("dl-listener", move |_, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if let Some(&text) = letter.message().downcast_ref::<&'static str>() {
        dl_sink.lock().unwrap().push(text);
      }
    }
  });
  system.event_stream().subscribe(Some(dl_listener), EventClass::of::<DeadLetter>());

  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(
        Child::props(probe.clone()),
        "c1",
        Duration::from_secs(100),
        Duration::from_secs(300),
        0.2,
      )
      .with_max_nr_of_retries(-1),
    )
    .unwrap(),
  );
  let c1 = current_child(&mut system, &supervisor).expect("c1");
  assert_eq!(restart_count(&mut system, &supervisor), 0);

  c1.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));
  assert_eq!(restart_count(&mut system, &supervisor), 1);

  supervisor.tell("boom", probe);
  system.run_until_idle();
  assert!(log.lock().unwrap().is_empty(), "sender must not receive a reply");
  assert_eq!(dead_letters.lock().unwrap().as_slice(), &["boom"]);
}

// Case 9 (Original L272-290): "correctly calculate the delay".
#[test]
fn correctly_calculate_the_delay() {
  let days = |d: u64| Duration::from_secs(d * 86_400);
  let mins = |m: u64| Duration::from_secs(m * 60);
  let secs = Duration::from_secs;

  let table = [
    (0u32, mins(0), mins(0), 0.0, mins(0)),
    (0, mins(5), mins(7), 0.0, mins(5)),
    (2, secs(5), secs(7), 0.0, secs(7)),
    (2, secs(5), days(7), 0.0, secs(20)),
    (29, mins(5), mins(10), 0.0, mins(10)),
    (29, days(10_000), days(10_000), 0.0, days(10_000)),
    (i32::MAX as u32, days(10_000), days(10_000), 0.0, days(10_000)),
  ];

  for (restart_cnt, min_b, max_b, random_factor, expected) in table {
    let calculated = calculate_delay(restart_cnt, min_b, max_b, random_factor);
    assert_eq!(calculated, expected, "restart_count={restart_cnt}");
  }
}

// Case 10 (Original L292-339): "stop restarting the child after reaching maxNrOfRetries limit (Backoff.onStop)".
#[test]
fn stop_restarting_the_child_after_reaching_max_nr_of_retries_limit_backoff_on_stop() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_stop(Child::props(probe), "c1", Duration::from_millis(100), Duration::from_secs(3), 0.0)
        .with_max_nr_of_retries(2),
    )
    .unwrap(),
  );
  assert_eq!(restart_count(&mut system, &supervisor), 0);

  let c1 = current_child(&mut system, &supervisor).expect("c1");
  c1.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));
  assert_eq!(restart_count(&mut system, &supervisor), 1);

  advance(&mut system, &clock, Duration::from_millis(100));
  let c2 = current_child(&mut system, &supervisor).expect("c2");
  assert_ne!(c2, c1);
  c2.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c2));
  assert_eq!(restart_count(&mut system, &supervisor), 2);

  advance(&mut system, &clock, Duration::from_millis(200));
  let c3 = current_child(&mut system, &supervisor).expect("c3");
  assert_ne!(c3, c2);
  c3.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c3));
  assert!(system.is_actor_terminated(&supervisor));
}

// Case 11 (Original L341-392): "stop restarting the child after reaching maxNrOfRetries limit (Backoff.onFailure)".
#[test]
fn stop_restarting_the_child_after_reaching_max_nr_of_retries_limit_backoff_on_failure() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(Child::props(probe), "c1", Duration::from_millis(100), Duration::from_secs(3), 0.0)
        .with_max_nr_of_retries(2),
    )
    .unwrap(),
  );
  assert_eq!(restart_count(&mut system, &supervisor), 0);

  let c1 = current_child(&mut system, &supervisor).expect("c1");
  c1.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));
  assert_eq!(restart_count(&mut system, &supervisor), 1);

  advance(&mut system, &clock, Duration::from_millis(100));
  let c2 = current_child(&mut system, &supervisor).expect("c2");
  assert_ne!(c2, c1);
  c2.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c2));
  assert_eq!(restart_count(&mut system, &supervisor), 2);

  advance(&mut system, &clock, Duration::from_millis(200));
  let c3 = current_child(&mut system, &supervisor).expect("c3");
  assert_ne!(c3, c2);
  c3.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c3));
  assert!(system.is_actor_terminated(&supervisor));
}

// Case 12 (Original L394-408): "stop restarting the child if final stop message received (Backoff.onStop)".
#[test]
fn stop_restarting_the_child_if_final_stop_message_received_backoff_on_stop() {
  let (mut system, _clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      on_stop_options(Child::props(probe), 100)
        .with_final_stop_message(|msg| msg.downcast_ref::<&'static str>() == Some(&"stop")),
    )
    .unwrap(),
  );
  let c1 = current_child(&mut system, &supervisor).expect("c1");

  supervisor.tell("stop", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.lock().unwrap().as_slice(), &["stop"]);

  c1.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));
  assert!(system.is_actor_terminated(&supervisor));
}

// Case 13 (Original L410-429): "supervisor must not stop when final stop message has not been received".
#[test]
fn supervisor_must_not_stop_when_final_stop_message_has_not_been_received() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_stop(Child::props(probe), "c1", Duration::from_millis(100), Duration::from_secs(3), 0.0)
        .with_max_nr_of_retries(100)
        .with_final_stop_message(|msg| msg.downcast_ref::<&'static str>() == Some(&"stop")),
    )
    .unwrap(),
  );
  let c1 = current_child(&mut system, &supervisor).expect("c1");

  c1.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&c1));

  supervisor.tell("ping", system.dead_letters());
  advance(&mut system, &clock, Duration::from_millis(20));
  assert!(!system.is_actor_terminated(&supervisor), "supervisor must not terminate on non-final message");

  supervisor.tell("stop", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&supervisor), "supervisor must terminate on final stop message while stopped");
}

// Regression (#2401): `withMaxNrOfRetries` copies the default strategy with
// its decider (`BackoffOptions.scala:424-425`, `FaultHandling.scala`), so a
// killed child is still stopped and is not started again after the back-off.
#[test]
fn a_retry_limit_keeps_stopping_a_killed_child_when_using_backoff_on_failure() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(BackoffSupervisor::props(on_failure_options(Child::props(probe), 2)).unwrap());
  let c1 = current_child(&mut system, &supervisor).expect("initial child");

  c1.tell(Kill, system.dead_letters());
  advance(&mut system, &clock, Duration::from_secs(4));

  assert!(system.is_actor_terminated(&c1));
  assert!(system.is_actor_terminated(&supervisor), "the supervisor stops with its stopped child");
}

// Regression (#2401): Pekko's `scheduleOnce` throws when it cannot take the
// back-off delay, which fails the supervisor instead of leaving it counting a
// restart for a child that is never started. The user guardian restarts the
// failed supervisor, which starts its child again with no restart counted.
#[test]
fn a_back_off_the_scheduler_refuses_fails_the_supervisor() {
  let (mut system, _clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let year = Duration::from_secs(365 * 24 * 60 * 60);
  let supervisor = system
    .actor_of(BackoffSupervisor::props(BackoffOpts::on_stop(Child::props(probe), "c1", year, year, 0.0)).unwrap());
  let c1 = current_child(&mut system, &supervisor).expect("initial child");

  c1.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();

  assert!(system.is_actor_terminated(&c1));
  let c2 = current_child(&mut system, &supervisor).expect("the restarted supervisor starts its child");
  assert_ne!(c2, c1);
  assert_eq!(restart_count(&mut system, &supervisor), 0);
}

// Regression (#2401): `StartChild` mixes in `DeadLetterSuppression`
// (`BackoffSupervisor.scala:92`), so the timer that fires after its
// supervisor has stopped publishes a suppressed dead letter, not a plain one.
#[test]
fn a_start_child_after_the_supervisor_stopped_is_a_suppressed_dead_letter() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let supervisor = system.actor_of(BackoffSupervisor::props(on_stop_options(Child::props(probe), -1)).unwrap());
  let c1 = current_child(&mut system, &supervisor).expect("initial child");
  c1.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  supervisor.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&supervisor));

  let plain = Arc::new(Mutex::new(0usize));
  let suppressed = Arc::new(Mutex::new(0usize));
  let (plain_sink, suppressed_sink) = (Arc::clone(&plain), Arc::clone(&suppressed));
  let plain_listener = system.function_ref("plain", move |_, message: Message| {
    if message.downcast_ref::<DeadLetter>().is_some() {
      *plain_sink.lock().unwrap() += 1;
    }
  });
  let suppressed_listener = system.function_ref("suppressed", move |_, message: Message| {
    if message.downcast_ref::<SuppressedDeadLetter>().is_some() {
      *suppressed_sink.lock().unwrap() += 1;
    }
  });
  system.event_stream().subscribe(Some(plain_listener), EventClass::of::<DeadLetter>());
  system.event_stream().subscribe(Some(suppressed_listener), EventClass::of::<SuppressedDeadLetter>());

  advance(&mut system, &clock, Duration::from_secs(1));

  assert_eq!(*plain.lock().unwrap(), 0, "the timer's StartChild is not a plain dead letter");
  assert_eq!(*suppressed.lock().unwrap(), 1, "the timer's StartChild is a suppressed dead letter");
}

// Not a port of a Pekko case: the `require` checks of `props`
// (BackoffOptions.scala:381-386, :428-433) come back as values, in their order.
#[test]
fn backoff_supervisor_props_refuse_invalid_options() {
  let millis = Duration::from_millis;
  let refusals = |min: u64, max: u64, random_factor: f64, reset: Option<u64>| {
    let mut on_stop = BackoffOpts::on_stop(Props::empty(), "c1", millis(min), millis(max), random_factor);
    let mut on_failure = BackoffOpts::on_failure(Props::empty(), "c1", millis(min), millis(max), random_factor);
    if let Some(reset) = reset {
      on_stop = on_stop.with_auto_reset(millis(reset));
      on_failure = on_failure.with_auto_reset(millis(reset));
    }
    [BackoffSupervisor::props(on_stop).err(), BackoffSupervisor::props(on_failure).err()]
  };
  let reset_error = |reset| BackoffOptionsError::ResetBackoffOutOfRange {
    reset_backoff: millis(reset),
    min_backoff: millis(2),
    max_backoff: millis(3),
  };

  assert_eq!(refusals(0, 1, 2.0, Some(9)), [Some(BackoffOptionsError::ZeroMinBackoff); 2]);
  let max_error = BackoffOptionsError::MaxBackoffBelowMin { min_backoff: millis(2), max_backoff: millis(1) };
  assert_eq!(refusals(2, 1, 2.0, Some(9)), [Some(max_error); 2]);
  for factor in [-0.1, 1.5, f64::INFINITY] {
    assert_eq!(refusals(1, 2, factor, Some(9)), [Some(BackoffOptionsError::RandomFactorOutOfRange(factor)); 2]);
  }
  for refusal in refusals(1, 2, f64::NAN, None) {
    assert!(matches!(refusal, Some(BackoffOptionsError::RandomFactorOutOfRange(factor)) if factor.is_nan()));
  }
  for reset in [1, 4] {
    assert_eq!(refusals(2, 3, 0.0, Some(reset)), [Some(reset_error(reset)); 2]);
  }
  for (random_factor, reset) in [(0.0, Some(2)), (1.0, Some(3)), (0.5, None)] {
    assert_eq!(refusals(2, 3, random_factor, reset), [None; 2]);
  }
}
