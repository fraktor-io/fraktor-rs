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

//! Ports all 8 cases of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/pattern/BackoffOnRestartSupervisorSpec.scala`.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::backoff::{BackoffOpts, BackoffSupervisor};
use fraktor_actor_kernel::kernel::pattern::{
  backoff::CurrentChild, backoff::GetCurrentChild, backoff::GetRestartCount, backoff::RestartCount,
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
    "BackoffOnRestartSupervisorSpec",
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

enum TestCmd {
  Die,
  Throw,
  ThrowStopping,
  ToParent(&'static str),
  Other(&'static str),
}

struct TestActor {
  probe: ActorRef,
}

impl TestActor {
  fn props(probe: ActorRef) -> Props {
    Props::new(move || Self { probe: probe.clone() })
  }
}

impl Actor for TestActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.probe.tell("STARTED", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<TestCmd>() {
      match cmd {
        | TestCmd::Die => {
          let self_ref = context.self_ref();
          context.stop(&self_ref);
        },
        | TestCmd::Throw => panic!("normal exception"),
        | TestCmd::ThrowStopping => panic!("stopping exception"),
        | TestCmd::ToParent(msg) => context.parent().tell(*msg, context.self_ref()),
        | TestCmd::Other(msg) => self.probe.tell(*msg, context.self_ref()),
      }
    } else if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.probe.tell(text, context.self_ref());
    }
    Ok(())
  }
}

struct TestParentActor {
  probe: ActorRef,
  supervisor_props: Props,
}

impl TestParentActor {
  fn props(probe: ActorRef, supervisor_props: Props) -> Props {
    Props::new(move || Self { probe: probe.clone(), supervisor_props: supervisor_props.clone() })
  }
}

impl Actor for TestParentActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let _ = context.actor_of(self.supervisor_props.clone(), "supervisor").expect("spawn supervisor");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.probe.forward(message, context);
    Ok(())
  }
}

/// What the probe received, with the sender of each message.
type ProbeLog = Arc<Mutex<Vec<(&'static str, Option<ActorRef>)>>>;

fn make_probe(system: &mut ActorSystem, name: &str) -> (ActorRef, ProbeLog) {
  let log = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&log);
  let probe = system.function_ref(name, move |sender, message: Message| {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      sink.lock().unwrap().push((text, sender.cloned()));
    }
  });
  (probe, log)
}

fn take_messages(log: &ProbeLog) -> Vec<&'static str> {
  log.lock().unwrap().drain(..).map(|(msg, _)| msg).collect()
}

fn default_stopping_decider(child: &ActorRef, cause: &FailureCause) -> Directive {
  if cause.message().is_some_and(|m| m.contains("stopping exception")) {
    Directive::Stop
  } else {
    SupervisorStrategy::default_decider(child, cause)
  }
}

// Case 1 (Original L93-99): "terminate when child terminates".
#[test]
fn terminate_when_child_terminates() {
  let (mut system, _clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(5), RestartWindow::Within(Duration::from_secs(30)))
      .with_decider(default_stopping_decider);
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(
        TestActor::props(probe),
        "someChildName",
        Duration::from_millis(200),
        Duration::from_secs(10),
        0.0,
      )
      .with_max_nr_of_retries(-1)
      .with_supervisor_strategy(strategy),
    )
    .unwrap(),
  );
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["STARTED"]);

  supervisor.tell(TestCmd::Die, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&supervisor));
}

// Case 2 (Original L101-132): "restart the child with an exponential back off".
#[test]
fn restart_the_child_with_an_exponential_back_off() {
  let (mut system, clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(5), RestartWindow::Within(Duration::from_secs(30)))
      .with_decider(default_stopping_decider);
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(
        TestActor::props(probe.clone()),
        "someChildName",
        Duration::from_millis(200),
        Duration::from_secs(10),
        0.0,
      )
      .with_max_nr_of_retries(-1)
      .with_supervisor_strategy(strategy),
    )
    .unwrap(),
  );
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["STARTED"]);

  for expected_delay_ms in [200u64, 400, 800, 1600] {
    supervisor.tell(TestCmd::Throw, system.dead_letters());
    system.run_until_idle();

    // Before the exponential delay elapses, child must NOT have started yet.
    advance(&mut system, &clock, Duration::from_millis(expected_delay_ms - 20));
    assert!(take_messages(&log).is_empty(), "child started early before {expected_delay_ms}ms");

    // Once the delay elapses, child starts.
    advance(&mut system, &clock, Duration::from_millis(30));
    assert_eq!(take_messages(&log), vec!["STARTED"], "child did not start after {expected_delay_ms}ms");
  }

  // Verify only one child exists under the supervisor via wildcard selection.
  let selection = system.actor_selection(&supervisor.path().with_child("*"));
  selection.tell("testmsg", probe);
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["testmsg"]);
}

// Case 3 (Original L134-142): "stop on exceptions as dictated by the supervisor strategy".
#[test]
fn stop_on_exceptions_as_dictated_by_the_supervisor_strategy() {
  let (mut system, _clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(5), RestartWindow::Within(Duration::from_secs(30)))
      .with_decider(default_stopping_decider);
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(
        TestActor::props(probe),
        "someChildName",
        Duration::from_millis(200),
        Duration::from_secs(10),
        0.0,
      )
      .with_max_nr_of_retries(-1)
      .with_supervisor_strategy(strategy),
    )
    .unwrap(),
  );
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["STARTED"]);

  supervisor.tell(TestCmd::ThrowStopping, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&supervisor));
}

// Case 4 (Original L144-147): "forward messages from the child to the parent of the supervisor".
#[test]
fn forward_messages_from_the_child_to_the_parent_of_the_supervisor() {
  let (mut system, _clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(5), RestartWindow::Within(Duration::from_secs(30)))
      .with_decider(default_stopping_decider);
  let sup_props = BackoffSupervisor::props(
    BackoffOpts::on_failure(
      TestActor::props(probe.clone()),
      "someChildName",
      Duration::from_millis(200),
      Duration::from_secs(10),
      0.0,
    )
    .with_max_nr_of_retries(-1)
    .with_supervisor_strategy(strategy),
  )
  .unwrap();
  let _parent = system.actor_of(TestParentActor::props(probe, sup_props));
  system.run_until_idle();
  let (msg, child) = log.lock().unwrap().remove(0);
  let child = child.expect("STARTED is sent by the child");
  assert_eq!(msg, "STARTED");

  child.tell(TestCmd::ToParent("TEST_MESSAGE"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["TEST_MESSAGE"]);
}

struct FailingWithChildActor {
  probe: ActorRef,
}

impl Actor for FailingWithChildActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      match text {
        | "THROW" => {
          context.sender().tell("THROWN", context.self_ref());
          panic!("normal exception");
        },
        | "PING" => context.sender().tell("PONG", context.self_ref()),
        | other => self.probe.tell(other, context.self_ref()),
      }
    }
    Ok(())
  }
}

// Case 5 (Original L163-202): "accept commands while child is terminating".
#[test]
fn accept_commands_while_child_is_terminating() {
  let (mut system, clock) = new_system();
  let (probe, _) = make_probe(&mut system, "probe");
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_logging_enabled(false)
    .with_decider(default_stopping_decider);
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(
        Props::new(move || FailingWithChildActor { probe: probe.clone() }),
        "someChildName",
        Duration::from_millis(10),
        Duration::from_millis(10),
        0.0,
      )
      .with_max_nr_of_retries(-1)
      .with_supervisor_strategy(strategy),
    )
    .unwrap(),
  );

  let child_fut = supervisor.ask(GetCurrentChild);
  system.run_until_idle();
  let child = child_fut
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<CurrentChild>()
    .unwrap()
    .actor_ref()
    .cloned()
    .expect("initial child");

  let pong = child.ask("PING");
  system.run_until_idle();
  assert_eq!(
    *pong
      .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .downcast_ref::<&'static str>()
      .unwrap(),
    "PONG"
  );

  let thrown = supervisor.ask("THROW");
  // Drive one step at a time until THROWN is received, before Terminated reaches supervisor.
  while !thrown.is_completed() {
    assert!(system.run_one());
  }
  assert_eq!(
    *thrown
      .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .downcast_ref::<&'static str>()
      .unwrap(),
    "THROWN"
  );

  let limbo_pong = child.ask("PING");

  // While child is terminating (before Terminated is processed by supervisor),
  // supervisor still answers GetCurrentChild with Some(child) and GetRestartCount with 0.
  let mid_child = supervisor.ask(GetCurrentChild);
  let mid_count = supervisor.ask(GetRestartCount);
  while !(mid_child.is_completed() && mid_count.is_completed()) {
    assert!(system.run_one());
  }
  // The asks are ahead of the child's `Terminated` in the supervisor's
  // mailbox, so the supervisor answers them while it still waits for the
  // child to terminate, as Pekko's latch in `postStop` holds it there.
  let answered_child = mid_child.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  let answered_child = answered_child.downcast_ref::<CurrentChild>().expect("CurrentChild");
  assert_eq!(answered_child.actor_ref(), Some(&child), "the terminating child is still the current one");
  let answered_count = mid_count.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  assert_eq!(answered_count.downcast_ref::<RestartCount>().expect("RestartCount").count(), 0);
  assert!(!limbo_pong.is_completed(), "the terminating child must not answer PING");

  // The child's termination completes and the restart is scheduled; advance the clock to start the new child.
  system.run_until_idle();
  assert!(system.is_actor_terminated(&child));

  advance(&mut system, &clock, Duration::from_millis(20));
  let new_child_fut = supervisor.ask(GetCurrentChild);
  system.run_until_idle();
  let new_child = new_child_fut
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<CurrentChild>()
    .unwrap()
    .actor_ref()
    .cloned()
    .expect("restarted child");
  assert_ne!(new_child, child);
}

// Case 6 (Original L204-219): "respect maxNrOfRetries property of OneForOneStrategy".
#[test]
fn respect_max_nr_of_retries_property_of_one_for_one_strategy() {
  let (mut system, clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(5), RestartWindow::Within(Duration::from_secs(30)))
      .with_decider(default_stopping_decider);
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(
        TestActor::props(probe),
        "someChildName",
        Duration::from_millis(200),
        Duration::from_secs(10),
        0.0,
      )
      .with_max_nr_of_retries(-1)
      .with_supervisor_strategy(strategy),
    )
    .unwrap(),
  );
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["STARTED"]);

  for i in 1..=6u32 {
    supervisor.tell(TestCmd::Throw, system.dead_letters());
    system.run_until_idle();
    if i < 6 {
      let delay_ms = (200u64 << (i - 1)).min(10_000);
      advance(&mut system, &clock, Duration::from_millis(delay_ms + 10));
      assert_eq!(take_messages(&log), vec!["STARTED"], "restart {i}");
    }
  }
  assert!(system.is_actor_terminated(&supervisor));
}

// Case 7 (Original L221-253): "respect withinTimeRange property of OneForOneStrategy".
#[test]
fn respect_within_time_range_property_of_one_for_one_strategy() {
  let (mut system, clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(3), RestartWindow::Within(Duration::from_secs(1)))
      .with_decider(default_stopping_decider);
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(
        TestActor::props(probe),
        "someChildName",
        Duration::from_millis(300),
        Duration::from_secs(10),
        0.0,
      )
      .with_max_nr_of_retries(-1)
      .with_supervisor_strategy(strategy),
    )
    .unwrap(),
  );
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["STARTED"]);

  // Throw 3 times rapidly (delays: 300ms, 600ms, 1200ms).
  for delay_ms in [300u64, 600, 1200] {
    supervisor.tell(TestCmd::Throw, system.dead_letters());
    system.run_until_idle();
    advance(&mut system, &clock, Duration::from_millis(delay_ms + 10));
    assert_eq!(take_messages(&log), vec!["STARTED"]);
  }

  // Wait the length of our window (1s) so reset fires, then throw again: should still restart.
  advance(&mut system, &clock, Duration::from_secs(1));
  supervisor.tell(TestCmd::Throw, system.dead_letters());
  system.run_until_idle();
  advance(&mut system, &clock, Duration::from_millis(310));
  assert_eq!(take_messages(&log), vec!["STARTED"]);

  // Three more throws: 2nd and 3rd restart, 4th exceeds maxNrOfRetries = 3 and terminates supervisor.
  for delay_ms in [600u64, 1200] {
    supervisor.tell(TestCmd::Throw, system.dead_letters());
    system.run_until_idle();
    advance(&mut system, &clock, Duration::from_millis(delay_ms + 10));
    assert_eq!(take_messages(&log), vec!["STARTED"]);
  }
  supervisor.tell(TestCmd::Throw, system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&supervisor));
}

// Case 8 (Original L255-287): "keep restarting when failures happen outside of withinTimeRange".
#[test]
fn keep_restarting_when_failures_happen_outside_of_within_time_range() {
  let (mut system, clock) = new_system();
  let (probe, log) = make_probe(&mut system, "probe");
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(3), RestartWindow::Within(Duration::from_millis(10)))
      .with_decider(SupervisorStrategy::default_decider);
  let supervisor = system
    .actor_of_named(
      BackoffSupervisor::props(
        BackoffOpts::on_failure(
          TestActor::props(probe),
          "child",
          Duration::from_millis(100),
          Duration::from_millis(800),
          0.0,
        )
        .with_supervisor_strategy(strategy),
      )
      .unwrap(),
      "supervisor",
    )
    .expect("spawn supervisor");
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["STARTED"]);

  for _ in 0..4 {
    supervisor.tell(TestCmd::Throw, system.dead_letters());
    system.run_until_idle();
    advance(&mut system, &clock, Duration::from_millis(110));
    assert_eq!(take_messages(&log), vec!["STARTED"]);
  }

  assert!(!system.is_actor_terminated(&supervisor));
  supervisor.tell(TestCmd::Other("PING"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(take_messages(&log), vec!["PING"]);
}

struct ParentGreeter;

impl Actor for ParentGreeter {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.parent().tell("HELLO_PARENT", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

// Regression (#2401): `ActorContext::parent` answers the actor that created
// this one (`ActorCell.parent`), even when an earlier function reference has
// the same path.
#[test]
fn parent_is_the_creator_when_a_function_ref_shares_its_path() {
  let (mut system, _clock) = new_system();
  let (function_ref, function_ref_log) = make_probe(&mut system, "p");
  let (probe, log) = make_probe(&mut system, "probe");
  let parent = system.system_actor_of(TestActor::props(probe), "p").expect("spawn the parent");
  assert_eq!(parent.path(), function_ref.path(), "the function reference and the actor share the path");

  system
    .downgrade()
    .try_spawn_child(&parent, Props::new(|| ParentGreeter), Some("child"), SupervisorStrategy::default_strategy())
    .expect("the child spawns under the actor");
  system.run_until_idle();

  assert_eq!(take_messages(&log), vec!["STARTED", "HELLO_PARENT"]);
  assert!(take_messages(&function_ref_log).is_empty(), "the earlier function reference is not the parent");
}

// Regression (#2401): the strategy the back-off supervisor builds around the
// given one keeps its logging (`BackoffOnRestartSupervisor.scala`, which
// passes `strategy.loggingEnabled` on) and also the log filter and the
// child-terminated hook a fraktor strategy carries.
#[test]
fn the_backoff_strategy_keeps_the_log_filter_and_the_child_terminated_hook() {
  let (mut system, _clock) = new_system();
  let (probe, _log) = make_probe(&mut system, "probe");
  let errors = Arc::new(Mutex::new(Vec::<String>::new()));
  let sink = Arc::clone(&errors);
  let listener = system.function_ref("errors", move |_, message: Message| {
    if let Some(error) = message.downcast_ref::<LogError>() {
      sink.lock().unwrap().push(error.message().expect("the event carries a message").to_string());
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<LogError>()));
  let terminated = Arc::new(AtomicUsize::new(0));
  let seen = Arc::clone(&terminated);
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_log_filter(|_| false)
    .with_child_terminated(move |_, _, _| {
      seen.fetch_add(1, Ordering::SeqCst);
    });
  let supervisor = system.actor_of(
    BackoffSupervisor::props(
      BackoffOpts::on_failure(
        TestActor::props(probe),
        "child",
        Duration::from_millis(200),
        Duration::from_secs(10),
        0.0,
      )
      .with_supervisor_strategy(strategy),
    )
    .unwrap(),
  );
  system.run_until_idle();

  supervisor.tell(TestCmd::Throw, system.dead_letters());
  system.run_until_idle();

  assert_eq!(terminated.load(Ordering::SeqCst), 1, "the hook runs once the failed child has stopped");
  let logged = errors.lock().unwrap().clone();
  assert!(
    logged.iter().all(|message| !message.contains("normal exception")),
    "the filter keeps the failure out: {logged:?}"
  );
}
