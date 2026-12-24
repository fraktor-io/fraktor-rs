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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala
//   actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala
//   actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala

use core::any::Any;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::panic::{self, AssertUnwindSafe};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::task::{Wake, Waker};
use std::thread;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{
  blocking::TerminationWaitError, configuration::FatalErrorSettings, coordinated_shutdown::CoordinatedShutdownSettings,
  termination::TerminationFuture, ActorSystem, WeakActorSystem,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::env;
const SYSTEM_NAME: &str = "TerminationSpec";

struct DyingActor;

impl Actor for DyingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"die"), "hello");
    Ok(())
  }
}

struct IdleActor;

impl Actor for IdleActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct CountingWaker {
  wakes: AtomicUsize,
}

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }
}

fn new_system(setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup)
}

fn path(elements: &[&str]) -> ActorPath {
  let mut p = ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("root path parses");
  for element in elements {
    p = p.with_child(element);
  }
  p
}

fn root_path() -> ActorPath {
  path(&[])
}

fn tell_guardian<M: Any + Send + Sync>(system: &ActorSystem, elements: &[&str], message: M) {
  let selection = system.actor_selection(&path(elements));
  selection.tell(message, system.dead_letters());
}

fn assert_root_terminated(terminated: &Terminated) {
  assert_eq!(terminated.target().path(), root_path());
  assert!(terminated.existence_confirmed());
  assert!(terminated.address_terminated());
}

/// Starts one actor, and lets `/` fail. Nobody has driven the system since.
fn system_with_failing_root(setup: ActorSystemSetup) -> (ActorSystem, ActorRef) {
  let mut system = new_system(setup);
  let actor = system.actor_of_named(Props::new(|| IdleActor), "a").expect("actor starts");
  system.run_until_idle();
  tell_guardian(&system, &[], Kill);
  (system, actor)
}

#[test]
fn when_terminated_is_incomplete_while_system_is_running() {
  let mut system = new_system(ActorSystemSetup::empty());
  let future: TerminationFuture = system.when_terminated();

  assert!(!future.is_completed());
  assert_eq!(future.result(), None);

  system.terminate_and_run();
}

#[test]
fn terminate_and_when_terminated_complete_with_root_guardian_terminated() {
  let mut system = new_system(ActorSystemSetup::empty());
  let before = system.when_terminated();
  let returned = system.terminate_and_run();
  let after = system.when_terminated();

  assert!(before.is_completed());
  assert!(returned.is_completed());
  assert!(after.is_completed());

  let from_before = before.result().expect("completed").expect("normal termination succeeds");
  let from_returned = returned.result().expect("completed").expect("normal termination succeeds");
  let from_after = after.result().expect("completed").expect("normal termination succeeds");

  assert_root_terminated(&from_before);
  assert_root_terminated(&from_returned);
  assert_root_terminated(&from_after);
  assert_eq!(from_before, from_returned);
  assert_eq!(from_returned, from_after);
}

#[test]
fn second_terminate_call_is_idempotent_and_returns_same_terminated() {
  let mut system = new_system(ActorSystemSetup::empty());
  let first = system.terminate_and_run();
  let second = system.terminate_and_run();

  let first_result = first.result().expect("first completed").expect("first succeeds");
  let second_result = second.result().expect("second completed").expect("second succeeds");

  assert_root_terminated(&first_result);
  assert_root_terminated(&second_result);
  assert_eq!(first_result, second_result);
}

#[test]
fn drop_completes_when_terminated_acquired_before_scope_exit() {
  let future = {
    let system = new_system(ActorSystemSetup::empty());
    let f = system.when_terminated();
    assert!(!f.is_completed());
    f
  };

  assert!(future.is_completed());
  let terminated = future.result().expect("completed on drop").expect("drop terminates cleanly");
  assert_root_terminated(&terminated);
}

#[test]
fn user_guardian_kill_completes_when_terminated_with_ok() {
  let mut system = new_system(ActorSystemSetup::empty());
  let future = system.when_terminated();

  tell_guardian(&system, &["user"], Kill);
  system.run_until_idle();

  assert!(system.is_terminated());
  assert!(future.is_completed());
  let terminated = future.result().expect("completed").expect("/user Kill completes with Ok(Terminated)");
  assert_root_terminated(&terminated);
}

#[test]
fn user_guardian_escalation_completes_when_terminated_with_ok() {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(|| {
    SupervisorStrategy::default_strategy().with_decider(|_, _| panic!("hello"))
  }));
  let mut system = new_system(setup);
  let future = system.when_terminated();
  let child = system.actor_of(Props::new(|| DyingActor));

  child.tell("die", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert!(future.is_completed());
  let terminated = future.result().expect("completed").expect("/user escalation completes with Ok(Terminated)");
  assert_root_terminated(&terminated);
}

#[test]
fn system_guardian_kill_and_guardian_poison_pills_complete_with_ok() {
  let mut system_kill = new_system(ActorSystemSetup::empty());
  let future_system_kill = system_kill.when_terminated();
  tell_guardian(&system_kill, &["system"], Kill);
  system_kill.run_until_idle();
  let terminated_system_kill =
    future_system_kill.result().expect("completed").expect("/system Kill completes with Ok(Terminated)");
  assert_root_terminated(&terminated_system_kill);

  let mut user_pill = new_system(ActorSystemSetup::empty());
  let future_user_pill = user_pill.when_terminated();
  tell_guardian(&user_pill, &["user"], PoisonPill);
  user_pill.run_until_idle();
  let terminated_user_pill =
    future_user_pill.result().expect("completed").expect("/user PoisonPill completes with Ok(Terminated)");
  assert_root_terminated(&terminated_user_pill);

  let mut root_pill = new_system(ActorSystemSetup::empty());
  let future_root_pill = root_pill.when_terminated();
  tell_guardian(&root_pill, &[], PoisonPill);
  root_pill.run_until_idle();
  let terminated_root_pill =
    future_root_pill.result().expect("completed").expect("root PoisonPill completes with Ok(Terminated)");
  assert_root_terminated(&terminated_root_pill);
}

// The bubble walker keeps the failure of `/` and walks no more. So it ignores the end of
// `/`, and only that end completes the promise behind `whenTerminated`
// (`ActorRefProvider.scala:462-468`, `:483-490`).
#[test]
fn a_failure_of_the_root_guardian_leaves_when_terminated_open() {
  let (mut system, actor) = system_with_failing_root(ActorSystemSetup::empty());
  system.run_until_idle();

  assert!(system.is_actor_terminated(&actor), "every actor stops");
  assert!(!system.is_terminated());
  assert_eq!(system.when_terminated().result(), None);
}

#[test]
fn terminate_after_a_failure_of_the_root_guardian_leaves_when_terminated_open() {
  let (mut system, actor) = system_with_failing_root(ActorSystemSetup::empty());
  let before = system.when_terminated();
  assert!(system.run_one(), "the Kill reaches `/`");

  let returned = system.terminate_and_run();

  assert!(system.is_actor_terminated(&actor), "every actor stops");
  assert!(!system.is_terminated());
  assert_eq!(before.result(), None);
  assert_eq!(returned.result(), None);
}

// `close` waits for `whenTerminated` (`ActorSystem.scala:1137-1141`).
#[test]
fn close_after_a_failure_of_the_root_guardian_times_out() {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_millis(50));
  let settings = CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(limit);
  let (mut system, _) = system_with_failing_root(ActorSystemSetup::empty().with_setup(settings));

  assert_eq!(system.close(), Err(TerminationWaitError::WaitTimedOut));
}

// A system of Pekko lives as long as its process. A value frees what it owns when it is
// dropped, but the drop completes nothing either.
#[test]
fn drop_after_a_failure_of_the_root_guardian_leaves_when_terminated_open() {
  let future = {
    let (system, _) = system_with_failing_root(ActorSystemSetup::empty());
    system.when_terminated()
  };

  assert_eq!(future.result(), None);
}

#[test]
fn future_poll_registers_waker_and_wakes_on_completion() {
  let mut system = new_system(ActorSystemSetup::empty());
  let mut future = system.when_terminated();
  let counter = Arc::new(CountingWaker { wakes: AtomicUsize::new(0) });
  let waker = Waker::from(Arc::clone(&counter));
  let mut cx = Context::from_waker(&waker);

  assert!(matches!(Pin::new(&mut future).poll(&mut cx), Poll::Pending));
  assert_eq!(counter.wakes.load(Ordering::SeqCst), 0);

  system.terminate_and_run();

  assert!(counter.wakes.load(Ordering::SeqCst) >= 1, "registered waker must be woken on completion");
  match Pin::new(&mut future).poll(&mut cx) {
    | Poll::Ready(Ok(terminated)) => assert_root_terminated(&terminated),
    | Poll::Ready(Err(failure)) => panic!("unexpected termination failure: {failure}"),
    | Poll::Pending => panic!("completed future must return Poll::Ready"),
  }
}

#[test]
fn blocking_wait_times_out_when_running_and_completes_across_threads() {
  let mut system = new_system(ActorSystemSetup::empty());
  let future = system.when_terminated();

  assert_eq!(
    future.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(20))),
    Err(TerminationWaitError::WaitTimedOut)
  );

  let (ready_tx, ready_rx) = mpsc::channel();
  let waiter_future = future;
  let handle = thread::spawn(move || {
    ready_tx.send(()).expect("signal waiter ready");
    waiter_future.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(2)))
  });

  ready_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("waiter thread started");
  system.terminate_and_run();

  let terminated = handle.join().expect("waiter thread joined").expect("normal termination succeeds");
  assert_root_terminated(&terminated);
}

#[test]
fn blocking_wait_drives_system_via_wait_driver() {
  let ok_system = new_system(ActorSystemSetup::empty());
  attach_wait_driver(&ok_system);
  let ok_future = ok_system.when_terminated();
  tell_guardian(&ok_system, &["user"], Kill);

  let ok_terminated = ok_future
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(2)))
    .expect("wait driver drives termination within limit")
    .expect("/user Kill completes with Ok");
  assert_root_terminated(&ok_terminated);
}

#[test]
fn blocking_wait_times_out_after_a_failure_of_the_root_guardian() {
  let (system, _) = system_with_failing_root(ActorSystemSetup::empty());
  attach_wait_driver(&system);

  let limit = TestTimeFactor::from_env().dilated(Duration::from_millis(50));
  assert_eq!(system.when_terminated().try_await_result(limit), Err(TerminationWaitError::WaitTimedOut));
}

#[test]
fn when_terminated_completes_even_when_termination_callback_panics_without_catcher() {
  let mut system = ActorSystem::without_failure_catcher(SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
  let future = system.when_terminated();
  system
    .register_on_termination(|| {
      panic!("termination callback boom");
    })
    .expect("live system accepts termination callback");

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    system.terminate_and_run();
  }));

  assert!(outcome.is_err(), "panic must propagate when no FailureCatcher is installed");
  assert!(future.is_completed(), "when_terminated must still complete after callback unwind");
  let terminated = future.result().expect("completed after unwind").expect("normal termination succeeds");
  assert_root_terminated(&terminated);
}

struct PassThroughCatcher;

impl FailureCatcher for PassThroughCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Completed
  }
}

// Pekko v2.0.0 ConfigSpec.scala:60 and ActorSystem.scala:469.
#[test]
fn fatal_error_exit_setting_defaults_to_on_and_can_be_disabled() {
  let default_system = new_system(ActorSystemSetup::empty());
  assert!(default_system.exit_on_fatal_error());

  let mut system = new_system(ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false)));
  assert!(!system.exit_on_fatal_error());
  system.terminate_and_run();
  assert!(!system.exit_on_fatal_error());
}

// Pekko v2.0.0 ActorSystem.scala:894-896.
#[test]
fn uncaught_delivery_completes_system_termination_when_exit_is_disabled() {
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    SYSTEM_NAME,
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(PassThroughCatcher),
  );
  let child = system.actor_of(Props::new(|| DyingActor));
  system.run_until_idle();
  let future = system.when_terminated();
  child.tell("die", system.dead_letters());

  let panic = panic::catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect_err("actor panic propagated");

  assert_eq!(panic.downcast_ref::<&str>(), Some(&"hello"));
  let terminated = future.result().expect("the failing drive must terminate the system").expect("system terminated");
  assert_root_terminated(&terminated);
}

// Pekko v2.0.0 reference.conf:88-90 and ActorSystem.scala:891-896.
#[test]
fn uncaught_delivery_exits_process_by_default() {
  const CHILD_ENV: &str = "FRAKTOR_UNCAUGHT_DELIVERY_CHILD";
  if env::var_os(CHILD_ENV).is_some() {
    let mut system =
      ActorSystem::with_failure_catcher(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), Arc::new(PassThroughCatcher));
    let child = system.actor_of(Props::new(|| DyingActor));
    system.run_until_idle();
    child.tell("die", system.dead_letters());
    system.run_until_idle();
    return;
  }

  let target = match module_path!().split_once("::") {
    | Some((_, rest)) => format!("{rest}::uncaught_delivery_exits_process_by_default"),
    | None => "uncaught_delivery_exits_process_by_default".to_string(),
  };
  let output = Command::new(env::current_exe().expect("test executable"))
    .args(["--exact", &target, "--nocapture"])
    .env(CHILD_ENV, "1")
    .output()
    .expect("run fatal delivery in a child process");
  let expected = if cfg!(windows) { -1 } else { 255 };
  assert_eq!(
    output.status.code(),
    Some(expected),
    "fatal delivery should exit with -1\nchild stdout\n{}\nchild stderr\n{}",
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr),
  );
}

/// A standard boundary whose fatal error hook only counts its calls.
struct CountingExitBoundary {
  transport: ChannelBoundary,
  exits: Arc<AtomicUsize>,
}

impl CountingExitBoundary {
  fn new(exits: &Arc<AtomicUsize>) -> Self {
    Self { transport: ChannelBoundary::new(), exits: Arc::clone(exits) }
  }
}

impl ShardBoundary for CountingExitBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn exit_on_fatal_error(&self) {
    self.exits.fetch_add(1, Ordering::SeqCst);
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    self.transport.close();
  }
}

// Pekko v2.0.0 ActorSystem.scala:891-896.
#[test]
fn a_fatal_error_hook_that_returns_leaves_the_system_terminated() {
  let exits = Arc::new(AtomicUsize::new(0));
  let mut system = ActorSystem::with_failure_catcher(
    SYSTEM_NAME,
    Arc::new(CountingExitBoundary::new(&exits)),
    Arc::new(PassThroughCatcher),
  );
  let child = system.actor_of(Props::new(|| DyingActor));
  system.run_until_idle();
  let future = system.when_terminated();
  child.tell("die", system.dead_letters());

  let panic = panic::catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect_err("actor panic propagated");

  assert_eq!(panic.downcast_ref::<&str>(), Some(&"hello"));
  assert_eq!(exits.load(Ordering::SeqCst), 1);
  let terminated = future.result().expect("the failing drive must terminate the system").expect("system terminated");
  assert_root_terminated(&terminated);
}

struct DrivesAnotherSystem {
  other: WeakActorSystem,
}

impl Actor for DrivesAnotherSystem {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.other.run_until_idle();
    Ok(())
  }
}

// A system applies its own fatal policy even while its caller drives another system.
#[test]
fn a_fatal_delivery_nested_in_another_systems_drive_terminates_its_own_system() {
  let exits = Arc::new(AtomicUsize::new(0));
  let mut inner = ActorSystem::with_failure_catcher(
    "Inner",
    Arc::new(CountingExitBoundary::new(&exits)),
    Arc::new(PassThroughCatcher),
  );
  let dying = inner.actor_of(Props::new(|| DyingActor));
  inner.run_until_idle();
  let inner_future = inner.when_terminated();
  let mut outer = new_system(ActorSystemSetup::empty());
  let other = inner.downgrade();
  let driver = outer.actor_of(Props::new(move || DrivesAnotherSystem { other: other.clone() }));
  outer.run_until_idle();
  dying.tell("die", inner.dead_letters());
  driver.tell("drive", outer.dead_letters());

  outer.run_until_idle();

  assert_eq!(exits.load(Ordering::SeqCst), 1);
  assert!(inner_future.is_completed());
  assert!(inner.is_terminated());
  assert!(!outer.is_terminated());
}

/// A standard boundary whose first `close` unwinds before it closes.
struct CloseUnwindsOnce {
  transport: ChannelBoundary,
  closes: AtomicUsize,
}

impl ShardBoundary for CloseUnwindsOnce {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    assert!(self.closes.fetch_add(1, Ordering::SeqCst) != 0, "the boundary's close is interrupted");
    self.transport.close();
  }
}

// #635: a system ended only by its drop gets no later call, so the callback
// it drained before the boundary's close unwound runs once after the
// unwinding ends (Pekko runs every callback past one that throws,
// ActorSystem.scala:1354).
#[test]
fn dropping_a_system_whose_close_unwinds_runs_its_termination_callback_once() {
  let boundary = Arc::new(CloseUnwindsOnce { transport: ChannelBoundary::new(), closes: AtomicUsize::new(0) });
  let system = ActorSystem::new("DropCloseUnwinds", boundary);
  let runs = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&runs);
  system
    .register_on_termination(move || {
      counter.fetch_add(1, Ordering::SeqCst);
    })
    .expect("a running system accepts a termination callback");

  let unwound = panic::catch_unwind(AssertUnwindSafe(move || drop(system)));

  assert!(unwound.is_err(), "the boundary's panic reaches the caller");
  assert_eq!(runs.load(Ordering::SeqCst), 1);
}
