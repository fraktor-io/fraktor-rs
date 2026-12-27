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

// Regression tests for the all-for-one supervision and lifecycle-sender
// behaviour of the port. These are not ported from a Pekko file; they pin the
// invariants the Ticket669 port relies on and that its two frozen cases do not
// reach on their own: sibling restarts and stops, retry windows, decider
// failures, and isolation of the failing message's sender in lifecycle hooks,
// `pre_start`, `post_restart`, and the strategy's child-terminated hook
// included. A hook's `sender()` follows Pekko v2.0.0's `currentMessage`
// (`ActorCell.scala:615-618`): the sender of the message the actor is still
// handling, and dead letters when there is none.

use core::any::type_name;
use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, FailureKind, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, PoisonPill, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::ImplicitSender;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
const SPEC_SYSTEM_NAME: &str = "AllForOneRegression";

fn default_timeout() -> Duration {
  Duration::from_secs(3)
}

// The sender each worker's stop hook saw, keyed by the worker's own path.
type StopReports = Arc<Mutex<Vec<(String, String)>>>;

// Answers a `Props` with a child it creates under its own strategy, as the
// `Supervisor` helper of the Ticket669 original does.
struct SupervisorActor {
  strategy: SupervisorStrategy,
  created: u32,
}

impl Actor for SupervisorActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.created);
    self.created += 1;
    let child = context.actor_of(props.clone(), &name).expect("the supervisor starts its child");
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

// Records in `reports` the handle its stop hook saw as `sender()`, then fails
// on any message so the stop hook carries that message's original sender.
struct ReportingWorker {
  reports: StopReports,
}

impl Actor for ReportingWorker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("boom");
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let entry = (context.self_ref().path().to_string(), context.sender().path().to_string());
    self.reports.lock().expect("the stop-report lock is not poisoned").push(entry);
    Ok(())
  }
}

fn supervisor_props(strategy: SupervisorStrategy) -> Props {
  Props::new(move || SupervisorActor { strategy: strategy.clone(), created: 0 })
}

fn reporting_props(reports: StopReports) -> Props {
  Props::new(move || ReportingWorker { reports: Arc::clone(&reports) })
}

fn child_under(supervisor: &ActorRef, props: Props) -> ActorRef {
  let reply = supervisor.ask(props).await_result(TestTimeFactor::from_env().dilated(default_timeout()));
  reply.downcast_ref::<ActorRef>().cloned().expect("a child handle from the supervisor")
}

// With a retry limit of zero, an all-for-one strategy stops every sibling, not
// only the failing one. One child fails, and both stop hooks run. The failed
// child's hook sees the test sender and the sibling's hook sees dead letters.
#[test]
fn an_all_for_one_stop_stops_every_sibling_and_only_the_failed_child_sees_the_sender() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let sender = ImplicitSender::self_actor_ref(&spec);
  let sender_path = sender.path().to_string();
  let dead_letters_path = spec.system().dead_letters().path().to_string();
  let reports: StopReports = Arc::new(Mutex::new(Vec::new()));

  let supervisor =
    spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::all_for_one(0, RestartWindow::Unbounded)));
  let failing = child_under(&supervisor, reporting_props(Arc::clone(&reports)));
  let sibling = child_under(&supervisor, reporting_props(Arc::clone(&reports)));

  failing.tell("boom", sender);
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&failing), "the failed child stops when the limit is zero");
  assert!(spec.system().is_actor_terminated(&sibling), "the sibling stops with the failed child");

  let recorded = reports.lock().expect("the stop-report lock is not poisoned").clone();
  let failing_path = failing.path().to_string();
  let sibling_path = sibling.path().to_string();
  let sender_of =
    |path: &str| recorded.iter().find(|(self_path, _)| self_path == path).map(|(_, sender)| sender.clone());

  assert_eq!(
    sender_of(&failing_path).as_deref(),
    Some(sender_path.as_str()),
    "the failed child's stop hook sees the test sender"
  );
  assert_eq!(
    sender_of(&sibling_path).as_deref(),
    Some(dead_letters_path.as_str()),
    "the sibling's stop hook sees dead letters"
  );

  spec.terminate();
}

struct CountingWorker {
  generation: usize,
  restart_senders: StopReports,
  fail_start: bool,
}

impl Actor for CountingWorker {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    assert!(!self.fail_start, "startup failure");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "boom", "message failure");
    context.sender().tell(self.generation, context.self_ref());
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self
      .restart_senders
      .lock()
      .unwrap()
      .push((context.self_ref().path().to_string(), context.sender().path().to_string()));
    Ok(())
  }
}

fn counting_props(count: Arc<AtomicUsize>, restart_senders: StopReports, fail_start: bool) -> Props {
  Props::new(move || CountingWorker {
    generation: count.fetch_add(1, Ordering::SeqCst) + 1,
    restart_senders: Arc::clone(&restart_senders),
    fail_start,
  })
}

#[test]
fn all_siblings_restart_and_only_the_failed_child_inherits_the_message_sender() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let reports: StopReports = Arc::new(Mutex::new(Vec::new()));
  let supervisor =
    spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::all_for_one(2, RestartWindow::Unbounded)));
  let failing = child_under(&supervisor, counting_props(Arc::new(AtomicUsize::new(0)), Arc::clone(&reports), false));
  let sibling = child_under(&supervisor, counting_props(Arc::new(AtomicUsize::new(0)), Arc::clone(&reports), false));
  let sender = spec.test_actor();
  failing.tell("boom", sender.clone());
  spec.system_mut().run_until_idle();
  for child in [&failing, &sibling] {
    let reply = child.ask("generation").await_result(TestTimeFactor::from_env().dilated(default_timeout()));
    assert_eq!(reply.downcast_ref::<usize>(), Some(&2));
  }
  let dead_letters = spec.system().dead_letters().path().to_string();
  let recorded = reports.lock().unwrap();
  assert_eq!(recorded.len(), 2);
  // Pekko v2.0.0 ActorCell.scala:578,615-618 / dungeon/FaultHandling.scala:101,104: the sibling has no current message.
  assert!(recorded.contains(&(sibling.path().to_string(), dead_letters)));
  assert!(recorded.contains(&(failing.path().to_string(), sender.path().to_string())));
  drop(recorded);
  spec.terminate();
}

#[test]
fn a_panicking_all_for_one_decider_restarts_its_supervisor() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let generations = Arc::new(AtomicUsize::new(0));
  let supervisor = spec.system_mut().actor_of(Props::new({
    let generations = Arc::clone(&generations);
    move || {
      generations.fetch_add(1, Ordering::SeqCst);
      SupervisorActor {
        strategy: SupervisorStrategy::all_for_one(2, RestartWindow::Unbounded)
          .with_decider(|_, _| panic!("decider failure")),
        created: 0,
      }
    }
  }));
  let child =
    child_under(&supervisor, counting_props(Arc::new(AtomicUsize::new(0)), Arc::new(Mutex::new(Vec::new())), false));
  child.tell("boom", spec.test_actor());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| spec.system_mut().run_until_idle()));
  assert!(outcome.is_ok(), "the decider panic escapes the executor");
  assert_eq!(generations.load(Ordering::SeqCst), 2);
  assert!(!spec.system().is_actor_terminated(&child));
  spec.terminate();
}

#[test]
fn kill_stops_all_siblings_and_cannot_bypass_a_zero_restart_limit() {
  for restart in [false, true] {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let dead_letters = spec.system().dead_letters().path().to_string();
    let strategy = SupervisorStrategy::all_for_one(0, RestartWindow::Unbounded).with_decider(move |_, _| {
      if restart {
        Directive::Restart
      } else {
        Directive::Stop
      }
    });
    let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
    let reports: StopReports = Arc::new(Mutex::new(Vec::new()));
    let failing = child_under(&supervisor, reporting_props(Arc::clone(&reports)));
    let sibling = child_under(&supervisor, reporting_props(Arc::clone(&reports)));
    let sender = spec.test_actor();
    failing.tell(Kill, sender.clone());
    spec.system_mut().run_until_idle();
    for child in [&failing, &sibling] {
      assert!(spec.system().is_actor_terminated(child));
    }
    // Pekko v2.0.0 ActorCell.scala:572,594,615-618 / dungeon/FaultHandling.scala:254: the failed child sees the Kill sender.
    let recorded = reports.lock().expect("the stop-report lock is not poisoned").clone();
    let failing_path = failing.path().to_string();
    let sibling_path = sibling.path().to_string();
    let sender_of =
      |path: &str| recorded.iter().find(|(self_path, _)| self_path == path).map(|(_, sender)| sender.clone());
    let sender_path = sender.path().to_string();
    assert_eq!(
      sender_of(&failing_path).as_deref(),
      Some(sender_path.as_str()),
      "the failed child's stop hook sees the Kill sender"
    );
    assert_eq!(
      sender_of(&sibling_path).as_deref(),
      Some(dead_letters.as_str()),
      "the sibling's stop hook sees dead letters"
    );
    spec.terminate();
  }
}

#[test]
fn initialization_failure_stops_all_siblings_and_obeys_restart_permission() {
  for restart in [false, true] {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let dead_letters = spec.system().dead_letters().path().to_string();
    let attempts = Arc::new(AtomicUsize::new(0));
    let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded).with_decider(move |_, cause| {
      assert_eq!(cause.kind(), FailureKind::Initialization);
      if restart {
        Directive::Restart
      } else {
        Directive::Stop
      }
    });
    let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
    let reports: StopReports = Arc::new(Mutex::new(Vec::new()));
    let sibling = child_under(&supervisor, reporting_props(Arc::clone(&reports)));
    let failing =
      child_under(&supervisor, counting_props(Arc::clone(&attempts), Arc::new(Mutex::new(Vec::new())), true));
    spec.system_mut().run_until_idle();
    assert!(spec.system().is_actor_terminated(&failing));
    assert!(spec.system().is_actor_terminated(&sibling));
    assert_eq!(attempts.load(Ordering::SeqCst), if restart { 2 } else { 1 });
    let sibling_path = sibling.path().to_string();
    let mut expected = Vec::new();
    if restart {
      // Pekko v2.0.0 Actor.scala:627-633 / dungeon/FaultHandling.scala:101,104: the default pre_restart's post_stop
      // sees dead letters, as the sibling has no current message.
      expected.push((sibling_path.clone(), dead_letters.clone()));
    }
    expected.push((sibling_path, dead_letters));
    assert_eq!(*reports.lock().unwrap(), expected);
    spec.terminate();
  }
}

#[test]
fn kill_restarts_all_siblings_when_permitted_and_stops_them_when_exhausted() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let reports = Arc::new(Mutex::new(Vec::new()));
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded);
  let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
  let first = child_under(&supervisor, counting_props(Arc::new(AtomicUsize::new(0)), Arc::clone(&reports), false));
  let second = child_under(&supervisor, counting_props(Arc::new(AtomicUsize::new(0)), Arc::clone(&reports), false));

  let sender = spec.test_actor();
  first.tell(Kill, sender.clone());
  spec.system_mut().run_until_idle();
  for child in [&first, &second] {
    let reply = child.ask("generation").await_result(TestTimeFactor::from_env().dilated(default_timeout()));
    assert_eq!(reply.downcast_ref::<usize>(), Some(&2));
  }
  let dead_letters = spec.system().dead_letters().path().to_string();
  let recorded = reports.lock().unwrap().clone();
  assert_eq!(recorded.len(), 2);
  // Pekko v2.0.0 ActorCell.scala:572,594,615-618 / dungeon/FaultHandling.scala:101,104: the failed child sees the Kill sender.
  assert!(recorded.contains(&(first.path().to_string(), sender.path().to_string())));
  assert!(recorded.contains(&(second.path().to_string(), dead_letters)));

  second.tell(Kill, spec.test_actor());
  spec.system_mut().run_until_idle();
  assert!(spec.system().is_actor_terminated(&first));
  assert!(spec.system().is_actor_terminated(&second));
  spec.terminate();
}

#[test]
fn initialization_retry_creates_the_failed_child_and_restarts_its_sibling() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let reports = Arc::new(Mutex::new(Vec::new()));
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded);
  let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
  let sibling = child_under(&supervisor, counting_props(Arc::new(AtomicUsize::new(0)), Arc::clone(&reports), false));
  let attempts = Arc::new(AtomicUsize::new(0));
  let failed = child_under(
    &supervisor,
    Props::new({
      let reports = Arc::clone(&reports);
      move || {
        let generation = attempts.fetch_add(1, Ordering::SeqCst) + 1;
        CountingWorker { generation, restart_senders: Arc::clone(&reports), fail_start: generation == 1 }
      }
    }),
  );
  for child in [&failed, &sibling] {
    let reply = child.ask("generation").await_result(TestTimeFactor::from_env().dilated(default_timeout()));
    assert_eq!(reply.downcast_ref::<usize>(), Some(&2));
    assert!(!spec.system().is_actor_terminated(child));
  }
  // Pekko v2.0.0 ActorCell.scala:615-618 / dungeon/FaultHandling.scala:101,104: the sibling has no current message.
  let dead_letters = spec.system().dead_letters().path().to_string();
  assert_eq!(*reports.lock().unwrap(), vec![(sibling.path().to_string(), dead_letters)]);
  spec.terminate();
}

#[test]
fn decider_panics_on_kill_and_initialization_fail_the_supervisor() {
  for failure in [FailureKind::Killed, FailureKind::Initialization] {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let generations = Arc::new(AtomicUsize::new(0));
    let supervisor = spec.system_mut().actor_of(Props::new({
      let generations = Arc::clone(&generations);
      move || {
        generations.fetch_add(1, Ordering::SeqCst);
        SupervisorActor {
          strategy: SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded).with_decider(move |_, cause| {
            assert_eq!(cause.kind(), failure);
            panic!("decider failure");
          }),
          created: 0,
        }
      }
    }));
    let attempts = Arc::new(AtomicUsize::new(0));
    let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| {
      let child = child_under(
        &supervisor,
        Props::new(move || {
          let generation = attempts.fetch_add(1, Ordering::SeqCst) + 1;
          CountingWorker {
            generation,
            restart_senders: Arc::new(Mutex::new(Vec::new())),
            fail_start: failure == FailureKind::Initialization && generation == 1,
          }
        }),
      );
      // The child starts, and the supervisor decides for its failed start,
      // in the runs after the spawn (Pekko's `Create` and `Failed`).
      spec.system_mut().run_until_idle();
      if failure == FailureKind::Killed {
        child.tell(Kill, spec.test_actor());
        spec.system_mut().run_until_idle();
      }
      child
    }));
    let child = outcome.expect("the decider panic must be handled by the supervisor");
    assert_eq!(generations.load(Ordering::SeqCst), 2);
    assert!(!spec.system().is_actor_terminated(&supervisor));
    assert!(!spec.system().is_actor_terminated(&child));
    spec.terminate();
  }
}

struct ControlledClock(AtomicUsize);

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::SeqCst) as u64)
  }
}

#[test]
fn a_restart_window_includes_its_boundary_and_reopens_after_expiry() {
  for elapsed in [10, 11] {
    let clock = Arc::new(ControlledClock(AtomicUsize::new(0)));
    let mut spec =
      FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
    let supervisor = spec
      .system_mut()
      .actor_of(supervisor_props(SupervisorStrategy::all_for_one(1, RestartWindow::Within(Duration::from_secs(10)))));
    let generations = Arc::new(AtomicUsize::new(0));
    let child =
      child_under(&supervisor, counting_props(Arc::clone(&generations), Arc::new(Mutex::new(Vec::new())), false));
    child.tell("boom", spec.test_actor());
    spec.system_mut().run_until_idle();
    assert_eq!(generations.load(Ordering::SeqCst), 2);
    clock.0.store(elapsed, Ordering::SeqCst);
    child.tell("boom", spec.test_actor());
    spec.system_mut().run_until_idle();
    assert_eq!(spec.system().is_actor_terminated(&child), elapsed == 10);
    assert_eq!(generations.load(Ordering::SeqCst), if elapsed == 10 { 2 } else { 3 });
    spec.terminate();
  }
}

#[test]
fn a_new_siblings_unused_allowance_does_not_replace_an_older_childs_history() {
  let clock = Arc::new(ControlledClock(AtomicUsize::new(0)));
  let mut spec =
    FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
  let supervisor = spec
    .system_mut()
    .actor_of(supervisor_props(SupervisorStrategy::all_for_one(1, RestartWindow::Within(Duration::from_secs(10)))));
  let older_count = Arc::new(AtomicUsize::new(0));
  let older =
    child_under(&supervisor, counting_props(Arc::clone(&older_count), Arc::new(Mutex::new(Vec::new())), false));
  older.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(older_count.load(Ordering::SeqCst), 2);
  clock.0.store(5, Ordering::SeqCst);
  let newer_count = Arc::new(AtomicUsize::new(0));
  let newer =
    child_under(&supervisor, counting_props(Arc::clone(&newer_count), Arc::new(Mutex::new(Vec::new())), false));
  newer.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();
  assert!(spec.system().is_actor_terminated(&older));
  assert!(spec.system().is_actor_terminated(&newer));
  assert_eq!(older_count.load(Ordering::SeqCst), 2);
  assert_eq!(newer_count.load(Ordering::SeqCst), 1);
  spec.terminate();
}

struct StopFromHook(ActorRef);

impl Actor for StopFromHook {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.stop(&self.0);
    Ok(())
  }
}

#[test]
fn kill_and_weak_stop_drain_requests_from_post_stop() {
  for kill in [false, true] {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let other = spec.system_mut().actor_of(reporting_props(Arc::new(Mutex::new(Vec::new()))));
    let stopping = spec.system_mut().actor_of(Props::new({
      let other = other.clone();
      move || StopFromHook(other.clone())
    }));
    if kill {
      stopping.tell(Kill, spec.test_actor());
    } else {
      spec.system().downgrade().stop(&stopping);
    }
    spec.system_mut().run_until_idle();
    assert!(spec.system().is_actor_terminated(&other));
    spec.terminate();
  }
}

struct SpawnFromStop(Arc<AtomicUsize>);

impl Actor for SpawnFromStop {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of_with_strategy(
      counting_props(Arc::clone(&self.0), Arc::new(Mutex::new(Vec::new())), false),
      SupervisorStrategy::default_strategy(),
    );
    Ok(())
  }
}

#[test]
fn post_stop_cannot_create_an_explicitly_supervised_child() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let starts = Arc::new(AtomicUsize::new(0));
  let parent = spec.system_mut().actor_of(Props::new({
    let starts = Arc::clone(&starts);
    move || SpawnFromStop(Arc::clone(&starts))
  }));
  spec.system_mut().stop(&parent);
  // The parent stops in its own run (Pekko's `Terminate`).
  spec.system_mut().run_until_idle();
  assert!(spec.system().is_actor_terminated(&parent));
  assert_eq!(starts.load(Ordering::SeqCst), 0);
  spec.terminate();
}

struct StopsSiblingDuringRestart(Arc<Mutex<Option<ActorRef>>>);

impl Actor for StopsSiblingDuringRestart {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    context.stop(self.0.lock().unwrap().as_ref().unwrap());
    Ok(())
  }
}

struct ReplyOnFailure;

impl Actor for ReplyOnFailure {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("boom");
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    context.sender().tell("restarting", context.self_ref());
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.sender().tell("stopping", context.self_ref());
    Ok(())
  }
}

#[test]
fn sibling_restart_hook_cannot_stop_the_failed_child_before_its_reply() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor =
    spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded)));
  let failed_child = Arc::new(Mutex::new(None));
  child_under(
    &supervisor,
    Props::new({
      let failed_child = Arc::clone(&failed_child);
      move || StopsSiblingDuringRestart(Arc::clone(&failed_child))
    }),
  );
  let failing = child_under(&supervisor, Props::new(|| ReplyOnFailure));
  *failed_child.lock().unwrap() = Some(failing.clone());
  failing.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg(&"restarting");
  assert!(spec.system().is_actor_terminated(&failing));
  spec.terminate();
}

#[test]
fn sibling_termination_hook_cannot_stop_the_failed_child_before_its_reply() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let failed_child: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
  let strategy = SupervisorStrategy::all_for_one(0, RestartWindow::Unbounded).with_child_terminated({
    let failed_child = Arc::clone(&failed_child);
    move |context, _, _| context.stop(failed_child.lock().unwrap().as_ref().unwrap())
  });
  let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
  child_under(&supervisor, reporting_props(Arc::new(Mutex::new(Vec::new()))));
  let failing = child_under(&supervisor, Props::new(|| ReplyOnFailure));
  *failed_child.lock().unwrap() = Some(failing.clone());
  failing.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg(&"stopping");
  spec.terminate();
}

#[test]
fn a_finite_restart_window_works_with_the_standard_channel_boundary() {
  let mut system =
    ActorSystem::with_failure_catcher(SPEC_SYSTEM_NAME, Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
  attach_wait_driver(&system);
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Within(Duration::from_secs(10)));
  let supervisor = system.actor_of(supervisor_props(strategy));
  let generations = Arc::new(AtomicUsize::new(0));
  let child =
    child_under(&supervisor, counting_props(Arc::clone(&generations), Arc::new(Mutex::new(Vec::new())), false));
  child.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert_eq!(generations.load(Ordering::SeqCst), 2);
  system.terminate();
}

// ----- #311: the `sender()` of the hooks that run outside `receive`
//
// Design of #234, section 11.13.22, R5 to R17. Pekko v2.0.0 gives every hook
// the `sender()` of `currentMessage` (`ActorCell.scala:615-618`), which only
// `invoke` (`:572`) and `handleFailure` (`dungeon/FaultHandling.scala:306`)
// set, and only a successful `invoke` (`ActorCell.scala:578`) and
// `clearActorFields` (`:738`) clear. Siblings are visited in a different order
// by Pekko (by name) and by the port (by insertion), so every record below is
// looked up by the actor's path and the hook's name, never across siblings.

// One `(actor path, hook, sender path)` per hook run.
type HookRecords = Arc<Mutex<Vec<(String, &'static str, String)>>>;

fn record_hook(records: &HookRecords, context: &ActorContext<'_>, hook: &'static str) {
  let entry = (context.self_ref().path().to_string(), hook, context.sender().path().to_string());
  records.lock().expect("the hook-record lock is not poisoned").push(entry);
}

// The senders `actor`'s `hook` saw, in the order it ran.
fn senders_of(records: &HookRecords, actor: &ActorRef, hook: &str) -> Vec<String> {
  let path = actor.path().to_string();
  let recorded = records.lock().expect("the hook-record lock is not poisoned");
  recorded
    .iter()
    .filter(|(self_path, name, _)| *self_path == path && *name == hook)
    .map(|(_, _, s)| s.clone())
    .collect()
}

// Every hook `actor` ran, with its sender, in the order it ran.
fn hooks_of(records: &HookRecords, actor: &ActorRef) -> Vec<(&'static str, String)> {
  let path = actor.path().to_string();
  let recorded = records.lock().expect("the hook-record lock is not poisoned");
  recorded.iter().filter(|(self_path, ..)| *self_path == path).map(|(_, name, s)| (*name, s.clone())).collect()
}

fn dead_letters_path(spec: &FraktorSpec) -> String {
  spec.system().dead_letters().path().to_string()
}

#[derive(Clone, Copy)]
enum PreRestart {
  // Records its sender only: it neither stops the children nor runs
  // `post_stop`, so every `post_stop` record is a real stop.
  Record,
  // Records its sender, stops the children it started, and stops itself.
  RecordAndStopKidsAndSelf,
  // Records its sender, and panics in the second instance.
  RecordAndPanicInSecondInstance,
}

#[derive(Clone, Copy)]
struct Script {
  fail_first_start: bool,
  pre_restart: PreRestart,
  // `true` overrides `post_restart` to record; `false` keeps Pekko's default
  // body, which runs `pre_start` (`Actor.scala:645-647`).
  records_post_restart: bool,
}

const RECORD: Script = Script { fail_first_start: false, pre_restart: PreRestart::Record, records_post_restart: false };

// Records the sender of each lifecycle hook. Answers a `Props` with a child it
// starts, fails on "boom", and answers anything else with "pong".
struct Hooked {
  records: HookRecords,
  instance: usize,
  script: Script,
  kids: Vec<ActorRef>,
}

impl Actor for Hooked {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record_hook(&self.records, context, "pre_start");
    assert!(!(self.script.fail_first_start && self.instance == 1), "startup failure");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(props) = message.downcast_ref::<Props>() {
      let name = format!("kid-{}-{}", self.instance, self.kids.len());
      let kid = context.actor_of(props.clone(), &name).expect("the actor starts its kid");
      self.kids.push(kid.clone());
      context.sender().tell(kid, context.self_ref());
      return Ok(());
    }
    assert!(message != "boom", "boom");
    context.sender().tell("pong", context.self_ref());
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    record_hook(&self.records, context, "pre_restart");
    match self.script.pre_restart {
      | PreRestart::Record => {},
      | PreRestart::RecordAndStopKidsAndSelf => {
        for kid in &self.kids {
          context.stop(kid);
        }
        context.stop(&context.self_ref());
      },
      | PreRestart::RecordAndPanicInSecondInstance => assert!(self.instance != 2, "Don't wanna!"),
    };
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    if self.script.records_post_restart {
      record_hook(&self.records, context, "post_restart");
    } else {
      self.pre_start(context)?;
    };
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record_hook(&self.records, context, "post_stop");
    Ok(())
  }
}

fn hooked_props(records: &HookRecords, script: Script) -> Props {
  let records = Arc::clone(records);
  let instances = Arc::new(AtomicUsize::new(0));
  Props::new(move || Hooked {
    records: Arc::clone(&records),
    instance: instances.fetch_add(1, Ordering::SeqCst) + 1,
    script,
    kids: Vec::new(),
  })
}

fn ask_pong(actor: &ActorRef) {
  let reply = actor.ask("ping").await_result(TestTimeFactor::from_env().dilated(default_timeout()));
  assert!(reply == "pong", "the actor answers an ordinary message");
}

// R5 (P2). `all_for_one(5)` over `y` and `x`. `x` fails its first start and
// is started again, then receives nothing. `y` fails, and the restart takes
// `x` with it. `x` has no current message: Pekko's `failActor` clears it, or
// it was never set (`ActorCell.scala:662-666`,
// `dungeon/FaultHandling.scala:101,104,171-178`).
#[test]
fn a_retried_child_restarted_before_any_message_sees_dead_letters_in_pre_restart() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let supervisor =
    spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::all_for_one(5, RestartWindow::Unbounded)));
  let y = child_under(&supervisor, hooked_props(&records, RECORD));
  let x = child_under(&supervisor, hooked_props(&records, Script { fail_first_start: true, ..RECORD }));
  spec.system_mut().run_until_idle();

  y.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();

  assert_eq!(senders_of(&records, &x, "pre_restart"), vec![dead_letters]);
  spec.terminate();
}

// R6 (P4). `one_for_one(3)` over `p`, whose `pre_restart` keeps its child `c`.
// `c` has answered an ordinary message. `p` fails; `c` survives and is
// restarted after `p` (`dungeon/FaultHandling.scala:293-294`). Its last
// `invoke` succeeded, so its current message is `null` (`ActorCell.scala:578`).
#[test]
fn a_surviving_child_restarted_after_its_parent_sees_dead_letters_in_pre_restart() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let sender = spec.test_actor();
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let supervisor = spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::one_for_one(3)));
  let p = child_under(&supervisor, hooked_props(&records, RECORD));
  let c = child_under(&p, hooked_props(&records, RECORD));
  ask_pong(&c);

  p.tell("boom", sender.clone());
  spec.system_mut().run_until_idle();

  assert_eq!(
    (senders_of(&records, &p, "pre_restart"), senders_of(&records, &c, "pre_restart")),
    (vec![sender.path().to_string()], vec![dead_letters])
  );
  spec.terminate();
}

// P3 and G1. `all_for_one(3)` over `a` and `b`. `b` starts its own child `g`,
// `g` fails, and `b` decides to restart it: `b`'s current message is
// `Envelope(Failed, g)` (`dungeon/FaultHandling.scala:306`). With
// `answer_after_deciding`, `b` then answers one ordinary message, which clears
// it (`ActorCell.scala:578`). Then `a` fails. Returns `b`'s `pre_restart`
// senders, `g`'s path, and the dead-letters path.
fn sibling_after_deciding_for_its_child(answer_after_deciding: bool) -> (Vec<String>, String, String) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let supervisor =
    spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded)));
  let a = child_under(&supervisor, hooked_props(&records, RECORD));
  let b = child_under(&supervisor, hooked_props(&records, RECORD));
  let g = child_under(&b, hooked_props(&records, RECORD));
  g.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();
  if answer_after_deciding {
    ask_pong(&b);
  }

  a.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();

  let senders = senders_of(&records, &b, "pre_restart");
  spec.terminate();
  (senders, g.path().to_string(), dead_letters)
}

// R7 (P3, the control). A sibling that decided for its child and received
// nothing since still holds `Envelope(Failed, g)`, so its `pre_restart` sees
// `g`. A fix that always gives dead letters fails here.
#[test]
fn a_sibling_that_decided_for_its_child_sees_the_child_in_pre_restart() {
  let (senders, g, _) = sibling_after_deciding_for_its_child(false);
  assert_eq!(senders, vec![g]);
}

// R11 (G1, and part 1 of #413). The ordinary message after the decision
// clears the record at the head of `invoke` (`ActorCell.scala:572,578`).
#[test]
fn a_sibling_that_answered_after_deciding_for_its_child_sees_dead_letters_in_pre_restart() {
  let (senders, _, dead_letters) = sibling_after_deciding_for_its_child(true);
  assert_eq!(senders, vec![dead_letters]);
}

// R8 (P5). `one_for_one(3)` over `c`, which has a live child. `c` fails; its
// `pre_restart` stops the child and `c` itself. The restart waits for the
// child (`Recreation`), and `c` stops in between, so no `post_restart` runs.
// Pekko clears the current message at the end of the first half
// (`dungeon/FaultHandling.scala:110`), so the `post_stop` sees dead letters
// (`:254`).
#[test]
fn an_actor_stopped_while_its_restart_waits_for_children_sees_dead_letters_in_post_stop() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let sender = spec.test_actor();
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let supervisor = spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::one_for_one(3)));
  let c = child_under(
    &supervisor,
    hooked_props(&records, Script { pre_restart: PreRestart::RecordAndStopKidsAndSelf, ..RECORD }),
  );
  child_under(&c, hooked_props(&records, RECORD));
  spec.system_mut().run_until_idle();
  records.lock().expect("the hook-record lock is not poisoned").clear();

  c.tell("boom", sender.clone());
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&c), "the actor stopped itself during its restart");
  assert_eq!(hooks_of(&records, &c), vec![("pre_restart", sender.path().to_string()), ("post_stop", dead_letters)]);
  spec.terminate();
}

// S1. `all_for_one(5)` whose decider restarts on an initialization failure
// and stops on any other. `x` fails its first start and is started again;
// `y` keeps the default `post_restart`. Nothing is sent to `x`; `y` fails and
// everyone stops. Returns the records, the sender, `x`, `y`, and the
// dead-letters path.
fn retried_start_then_stop() -> (HookRecords, String, ActorRef, ActorRef, String) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let sender = spec.test_actor();
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let strategy = SupervisorStrategy::all_for_one(5, RestartWindow::Unbounded).with_decider(|_, cause| {
    if cause.kind() == FailureKind::Initialization {
      Directive::Restart
    } else {
      Directive::Stop
    }
  });
  let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
  let y = child_under(&supervisor, hooked_props(&records, RECORD));
  let x = child_under(&supervisor, hooked_props(&records, Script { fail_first_start: true, ..RECORD }));
  spec.system_mut().run_until_idle();

  y.tell("boom", sender.clone());
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&x));
  assert!(spec.system().is_actor_terminated(&y));
  spec.terminate();
  (records, sender.path().to_string(), x, y, dead_letters)
}

// R9 (S1). `x` stops before it received anything after its retried start, so
// its `post_stop` sees dead letters (`ActorCell.scala:662-666`,
// `dungeon/FaultHandling.scala:254`). `y` stops after its own failure and sees
// that message's sender.
#[test]
fn a_retried_child_stopped_before_any_message_sees_dead_letters_in_post_stop() {
  let (records, sender, x, y, dead_letters) = retried_start_then_stop();
  assert_eq!(
    (senders_of(&records, &x, "post_stop"), senders_of(&records, &y, "post_stop")),
    (vec![dead_letters], vec![sender])
  );
}

// R13 (S1). Every `pre_start` sees dead letters: `x`'s first and retried
// starts, `y`'s first start, and `y`'s second, run by the default
// `post_restart` when the initialization failure restarted it
// (`ActorCell.scala:661-676`, `dungeon/FaultHandling.scala:110,171-178,288`).
#[test]
fn first_retried_and_restarted_pre_starts_see_dead_letters() {
  let (records, _, x, y, dead_letters) = retried_start_then_stop();
  assert_eq!(
    (senders_of(&records, &x, "pre_start"), senders_of(&records, &y, "pre_start")),
    (vec![dead_letters.clone(), dead_letters.clone()], vec![dead_letters.clone(), dead_letters])
  );
}

const PRE_RESTART_EXCEPTION: &str = "PreRestartException";

// Every `PreRestartException` text read from the event stream.
type PreRestartTexts = Arc<Mutex<Vec<String>>>;

fn subscribe_pre_restart_exceptions(system: &mut ActorSystem) -> PreRestartTexts {
  let seen: PreRestartTexts = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      if error.cause_name() == Some(PRE_RESTART_EXCEPTION) {
        sink.lock().unwrap().push(String::from(error.cause_message().unwrap_or_default()));
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  seen
}

// The text of a `PreRestartException`, built as `Actor.scala:225-236` and
// `:203-204` build it, with Rust type names for the classes (as
// `pre_restart_exception_spec.rs` builds it).
fn pre_restart_text(actor: &ActorRef, original_cause: &str, message: Option<&str>) -> String {
  let message = match message {
    | Some(name) => format!("class {name}"),
    | None => String::from("None"),
  };
  format!("{}: exception in preRestart(class {original_cause}, {message})", actor.path())
}

// S4. `all_for_one(5)` over `a` and `b`, both recording `post_restart`. `b`
// fails and restarts. Nothing is sent to `b`; `a` fails and the restart takes
// `b` with it. `b`'s second `pre_restart` panics. Returns the records, the
// `PreRestartException` texts, the sender, `b`, and the dead-letters path.
fn restarted_sibling_taken_again() -> (HookRecords, Vec<String>, String, ActorRef, String) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let sender = spec.test_actor();
  let seen = subscribe_pre_restart_exceptions(spec.system_mut());
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let supervisor =
    spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::all_for_one(5, RestartWindow::Unbounded)));
  let a = child_under(&supervisor, hooked_props(&records, Script { records_post_restart: true, ..RECORD }));
  let b = child_under(
    &supervisor,
    hooked_props(
      &records,
      Script { pre_restart: PreRestart::RecordAndPanicInSecondInstance, records_post_restart: true, ..RECORD },
    ),
  );

  b.tell("boom", sender.clone());
  spec.system_mut().run_until_idle();
  a.tell("boom", sender.clone());
  spec.system_mut().run_until_idle();

  let texts = seen.lock().unwrap().clone();
  spec.terminate();
  (records, texts, sender.path().to_string(), b, dead_letters)
}

// R10 (S4, and part 1 of #413). The first half of `b`'s restart cleared its
// current message (`dungeon/FaultHandling.scala:110`), so its second
// `pre_restart` sees dead letters, and the exception it throws names no
// message (`:101,104-108`, `Actor.scala:203-204,225-236`).
#[test]
fn a_restarted_sibling_taken_again_before_any_message_sees_dead_letters_in_pre_restart() {
  let (records, texts, sender, b, dead_letters) = restarted_sibling_taken_again();
  assert_eq!(
    (senders_of(&records, &b, "pre_restart"), texts),
    (vec![sender, dead_letters], vec![pre_restart_text(&b, type_name::<&str>(), None)])
  );
}

// R14 (S4). Each `post_restart` runs after the first half cleared the current
// message (`dungeon/FaultHandling.scala:110,288`).
#[test]
fn post_restart_sees_dead_letters() {
  let (records, _, _, b, dead_letters) = restarted_sibling_taken_again();
  assert_eq!(senders_of(&records, &b, "post_restart"), vec![dead_letters.clone(), dead_letters]);
}

// PS. `one_for_one(3)` starts `c` while it handles the `Props` of an ask: the
// parent's `receive` sees the ask's temporary sender, and its `self_ref()` is
// the parent. `c` keeps the default `post_restart`. `c` fails. Returns `c`'s
// `pre_start` senders, the parent's path, and the dead-letters path.
fn child_started_by_an_ask_and_restarted() -> (Vec<String>, String, String) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let supervisor = spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::one_for_one(3)));
  let c = child_under(&supervisor, hooked_props(&records, RECORD));
  spec.system_mut().run_until_idle();

  c.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();

  let senders = senders_of(&records, &c, "pre_start");
  spec.terminate();
  (senders, supervisor.path().to_string(), dead_letters)
}

// R12 (PS). The child's `Create` is its own first system message, so its
// `pre_start` sees dead letters: neither the parent nor the ask's sender
// (`ActorCell.scala:490-555,661-676`).
#[test]
fn pre_start_of_a_child_started_from_receive_sees_dead_letters() {
  let (senders, parent, dead_letters) = child_started_by_an_ask_and_restarted();
  assert_eq!(senders.first(), Some(&dead_letters), "pre_start senders {senders:?}, parent {parent}");
}

// R15 (PS). The `pre_start` the default `post_restart` runs sees dead letters
// (`dungeon/FaultHandling.scala:110,288`, `Actor.scala:645-647`).
#[test]
fn pre_start_run_by_the_default_post_restart_sees_dead_letters() {
  let (senders, parent, dead_letters) = child_started_by_an_ask_and_restarted();
  assert_eq!(senders.len(), 2, "pre_start senders {senders:?}");
  assert_eq!(senders.get(1), Some(&dead_letters), "pre_start senders {senders:?}, parent {parent}");
}

// Starts a child on a `Props`, fails on "boom", and records the sender in
// `post_stop`, `post_restart`, and its strategy's child-terminated hook.
// When `watches` is set, the parent watches new children and unwatches them
// in the hook to withdraw queued `Terminated` messages (`dungeon/DeathWatch.scala:68-80`).
struct HookedParent {
  records: HookRecords,
  watches: bool,
  created: u32,
}

impl Actor for HookedParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "boom", "boom");
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.created);
    self.created += 1;
    let child = context.actor_of(props.clone(), &name).expect("the parent starts its child");
    if self.watches {
      context.watch(&child)?;
    }
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let records = Arc::clone(&self.records);
    let watches = self.watches;
    SupervisorStrategy::stopping_strategy().with_child_terminated(move |context, child, _| {
      record_hook(&records, context, "child_terminated");
      if watches {
        context.unwatch(child);
      }
    })
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record_hook(&self.records, context, "post_stop");
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    record_hook(&self.records, context, "post_restart");
    Ok(())
  }
}

fn hooked_parent_props(records: &HookRecords, watches: bool) -> Props {
  let records = Arc::clone(records);
  Props::new(move || HookedParent { records: Arc::clone(&records), watches, created: 0 })
}

// R16 (H). P watches its child C under a stopping strategy. C fails; P's
// current message is `Envelope(Failed, C)` (`dungeon/FaultHandling.scala:306`),
// so the child-terminated hook, which runs with P's own cell as its context
// (`:335`), sees C. The hook unwatches C; the withdrawn `Terminated` still
// passes through `invoke` and clears the current message
// (`dungeon/DeathWatch.scala:82-94`, `ActorCell.scala:572,578`). P is then
// stopped, and its `post_stop` sees dead letters.
#[test]
fn the_child_terminated_hook_sees_the_failed_child_and_a_withdrawn_terminated_clears_it() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let parent = spec.system_mut().actor_of(hooked_parent_props(&records, true));
  let child = child_under(&parent, hooked_props(&records, RECORD));
  spec.system_mut().run_until_idle();

  child.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.system_mut().stop(&parent);
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&child));
  assert!(spec.system().is_actor_terminated(&parent));
  assert_eq!(
    hooks_of(&records, &parent),
    vec![("child_terminated", child.path().to_string()), ("post_stop", dead_letters)]
  );
  spec.terminate();
}

// R17 (H2). The parent's last `invoke` succeeded, so when its child is stopped
// the child-terminated hook sees dead letters, not the parent
// (`dungeon/FaultHandling.scala:335`, `ActorCell.scala:578,615-618`).
#[test]
fn the_child_terminated_hook_of_an_idle_parent_sees_dead_letters() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let parent = spec.system_mut().actor_of(hooked_parent_props(&records, false));
  let child = child_under(&parent, hooked_props(&records, RECORD));
  spec.system_mut().run_until_idle();

  spec.system_mut().stop(&child);
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&child));
  assert_eq!(senders_of(&records, &parent, "child_terminated"), vec![dead_letters]);
  spec.terminate();
}

#[test]
fn the_child_terminated_hook_during_a_parents_restart_sees_dead_letters() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = dead_letters_path(&spec);
  let sender = spec.test_actor();
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let supervisor = spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::one_for_one(3)));
  let parent = child_under(&supervisor, hooked_parent_props(&records, false));
  let first = child_under(&parent, hooked_props(&records, RECORD));
  let second = child_under(&parent, hooked_props(&records, RECORD));
  spec.system_mut().run_until_idle();

  parent.tell("boom", sender.clone());
  spec.system_mut().run_until_idle();

  // The default pre_restart stops both children. The first half clears the
  // failed message before either termination hook (Pekko FaultHandling.scala:110,335).
  assert!(spec.system().is_actor_terminated(&first));
  assert!(spec.system().is_actor_terminated(&second));
  assert_eq!(
    hooks_of(&records, &parent),
    vec![
      ("post_stop", sender.path().to_string()),
      ("child_terminated", dead_letters.clone()),
      ("child_terminated", dead_letters.clone()),
      ("post_restart", dead_letters),
    ]
  );
  spec.terminate();
}

#[test]
fn the_child_terminated_hook_for_a_sibling_keeps_the_failed_sender() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let records: HookRecords = Arc::new(Mutex::new(Vec::new()));
  let parent = spec.system_mut().actor_of(hooked_parent_props(&records, false));
  let failed = child_under(&parent, hooked_props(&records, RECORD));
  let sibling = child_under(&parent, hooked_props(&records, RECORD));
  spec.system_mut().run_until_idle();

  failed.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();
  assert!(spec.system().is_actor_terminated(&failed));
  let failed_sender = failed.path().to_string();
  assert_eq!(senders_of(&records, &parent, "child_terminated"), vec![failed_sender.clone()]);

  // Only the sibling receives PoisonPill. The parent still holds the sender
  // from its Failed system message (Pekko FaultHandling.scala:306,335).
  sibling.tell(PoisonPill, spec.test_actor());
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&sibling));
  assert_eq!(senders_of(&records, &parent, "child_terminated"), vec![failed_sender.clone(), failed_sender]);
  spec.terminate();
}

#[test]
fn the_child_terminated_hook_keeps_the_failed_sender_while_the_failed_child_waits() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let calls = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&calls);
  let strategy = SupervisorStrategy::stopping_strategy().with_child_terminated(move |context, child, siblings| {
    let siblings: Vec<_> = siblings.iter().map(ActorRef::path).collect();
    let call = (child.path(), context.sender().path(), siblings);
    captured.lock().expect("the hook-record lock is not poisoned").push(call);
  });
  let parent = spec.system_mut().actor_of(supervisor_props(strategy));
  let worker = hooked_props(&Arc::new(Mutex::new(Vec::new())), RECORD);
  let failed = child_under(&parent, worker.clone());
  let sibling = child_under(&parent, worker.clone());
  let middle = child_under(&failed, worker);
  let sibling_to_stop = sibling.clone();
  // The leaf queues the sibling's stop before notifying `middle`. The sibling's
  // hook runs before `failed` gets the termination notice from `middle`.
  child_under(&middle, Props::new(move || StopFromHook(sibling_to_stop.clone())));
  spec.system_mut().run_until_idle();

  failed.tell("boom", spec.test_actor());
  spec.system_mut().run_until_idle();

  let failed_path = failed.path();
  assert_eq!(
    calls.lock().expect("the hook-record lock is not poisoned").as_slice(),
    &[(sibling.path(), failed_path.clone(), vec![failed_path.clone()]), (failed_path.clone(), failed_path, Vec::new())]
  );
  spec.terminate();
}

#[test]
fn an_all_for_one_without_a_maximum_or_window_restarts_all_siblings_without_limit() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::all_for_one_with_window(
    RestartLimit::unlimited(),
    RestartWindow::Unbounded,
  )));
  let failing_generations = Arc::new(AtomicUsize::new(0));
  let sibling_generations = Arc::new(AtomicUsize::new(0));
  let failing =
    child_under(&supervisor, counting_props(Arc::clone(&failing_generations), Arc::new(Mutex::new(Vec::new())), false));
  let sibling =
    child_under(&supervisor, counting_props(Arc::clone(&sibling_generations), Arc::new(Mutex::new(Vec::new())), false));

  for round in 1..=5 {
    failing.tell("boom", spec.test_actor());
    spec.system_mut().run_until_idle();
    assert!(!spec.system().is_actor_terminated(&failing));
    assert!(!spec.system().is_actor_terminated(&sibling));
    assert_eq!(failing_generations.load(Ordering::SeqCst), round + 1);
    assert_eq!(sibling_generations.load(Ordering::SeqCst), round + 1);
  }
  spec.terminate();
}

#[test]
fn an_all_for_one_with_a_finite_window_and_omitted_limit_allows_one_restart_per_window() {
  for elapsed in [10, 11] {
    let clock = Arc::new(ControlledClock(AtomicUsize::new(0)));
    let mut spec =
      FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
    let supervisor = spec.system_mut().actor_of(supervisor_props(SupervisorStrategy::all_for_one_with_window(
      RestartLimit::unlimited(),
      RestartWindow::Within(Duration::from_secs(10)),
    )));
    let failing_generations = Arc::new(AtomicUsize::new(0));
    let sibling_generations = Arc::new(AtomicUsize::new(0));
    let failing = child_under(
      &supervisor,
      counting_props(Arc::clone(&failing_generations), Arc::new(Mutex::new(Vec::new())), false),
    );
    let sibling = child_under(
      &supervisor,
      counting_props(Arc::clone(&sibling_generations), Arc::new(Mutex::new(Vec::new())), false),
    );

    failing.tell("boom", spec.test_actor());
    spec.system_mut().run_until_idle();
    assert_eq!(failing_generations.load(Ordering::SeqCst), 2);
    assert_eq!(sibling_generations.load(Ordering::SeqCst), 2);

    clock.0.store(elapsed, Ordering::SeqCst);
    failing.tell("boom", spec.test_actor());
    spec.system_mut().run_until_idle();
    assert_eq!(spec.system().is_actor_terminated(&failing), elapsed == 10);
    assert_eq!(spec.system().is_actor_terminated(&sibling), elapsed == 10);
    let expected = if elapsed == 10 { 2 } else { 3 };
    assert_eq!(failing_generations.load(Ordering::SeqCst), expected);
    assert_eq!(sibling_generations.load(Ordering::SeqCst), expected);
    spec.terminate();
  }
}
