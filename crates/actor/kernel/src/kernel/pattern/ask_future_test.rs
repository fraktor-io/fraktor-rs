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

//! Unit tests for [`AskFuture`](super::AskFuture).

use crate::kernel::tests::dilated;
use alloc::vec::Vec;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::message::Message;
use crate::kernel::pattern::AskError;
use crate::kernel::pattern::NonPositiveAskTimeoutError;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::timing::timeout::Timeout;

use super::AskFuture;

mod ask_await_mbt_test;
mod ask_await_test;
mod ask_on_complete_test;
mod ask_pipe_timeout_mbt_test;
mod ask_start_mbt_test;

use alloc::boxed::Box;
use alloc::string::String;
use alloc::string::ToString;
use core::mem;
use std::panic;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::time;

use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::event::EventClass;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal};

/// An actor that ignores every message, so an `ask` it receives never replies.
struct SilentActor;

impl Actor for SilentActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Collects what a function reference receives, so a test can read it back.
#[derive(Clone, Default)]
struct Sink {
  received: Arc<Mutex<Vec<Message>>>,
}

impl Sink {
  fn record(&self, message: Message) {
    self.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(message);
  }

  fn take(&self) -> Vec<Message> {
    mem::take(&mut self.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
  }
}

/// Shares the sender an `ask` used, so a test can reply to it.
#[derive(Clone, Default)]
struct AskSender {
  sender: Arc<Mutex<Option<ActorRef>>>,
}

impl AskSender {
  fn set(&self, sender: Option<&ActorRef>) {
    *self.sender.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = sender.cloned();
  }

  fn take(&self) -> ActorRef {
    self
      .sender
      .lock()
      .unwrap_or_else(|poisoned| poisoned.into_inner())
      .clone()
      .expect("the responder should have captured the ask sender")
  }
}

struct StdThreadSpawner;

impl ThreadSpawner for StdThreadSpawner {
  fn spawn(&self, name: &str, body: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    thread::Builder::new()
      .name(String::from(name))
      .spawn(body)
      .map(|_| ())
      .map_err(|error| NoThread::new(Box::new(error)))
  }
}

struct SpawningExecutor;

impl DispatcherExecutor for SpawningExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    thread::spawn(move || task.run());
    Ok(())
  }

  fn shutdown(&self) {}
}

struct SpawningDispatcher;

impl DispatcherExecutorFactory for SpawningDispatcher {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(SpawningExecutor)
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(SpawningExecutor)
  }
}

struct ThreadedBoundary {
  inner: ChannelBoundary,
  with_dispatcher: bool,
}

impl ThreadedBoundary {
  fn new(with_dispatcher: bool) -> Self {
    Self { inner: ChannelBoundary::new(), with_dispatcher }
  }
}

impl ShardBoundary for ThreadedBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.inner.failure_catcher()
  }

  fn exit_on_fatal_error(&self) {
    self.inner.exit_on_fatal_error();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(StdThreadSpawner))
  }

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.with_dispatcher.then(|| Arc::new(SpawningDispatcher) as Arc<dyn DispatcherExecutorFactory>)
  }

  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.inner.wake_signal()
  }

  fn close(&self) {
    self.inner.close();
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("AskFutureSpec", Arc::new(ChannelBoundary::new()))
}

fn threaded_system() -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(Duration::from_millis(10)));
  ActorSystem::with_setup("AskFutureThreadedSpec", Arc::new(ThreadedBoundary::new(true)), setup)
}

#[test]
fn a_panicking_ask_watcher_does_not_stop_other_notices_or_the_reply_pipe() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  let panicking = system.function_ref("panicking", |_: Option<&ActorRef>, _: Message| panic!("watcher failure"));
  let notices = Sink::default();
  let notice_sink = notices.clone();
  let watcher =
    system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| notice_sink.record(message));
  let replies = Sink::default();
  let reply_sink = replies.clone();
  let recipient =
    system.function_ref("recipient", move |_: Option<&ActorRef>, message: Message| reply_sink.record(message));
  let future = responder.ask("question");
  future.pipe_to(recipient);
  let replier = ask_sender.take();
  for watcher in [panicking, watcher] {
    drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));
  }

  let result = panic::catch_unwind(panic::AssertUnwindSafe(|| replier.tell("answer", responder)));

  let replies = replies.take();
  assert_eq!(replies.len(), 1, "watcher panic suppressed the reply pipe");
  assert_eq!(replies[0], "answer");
  assert_eq!(notices.take().len(), 1, "watcher panic suppressed the next watcher");
  assert!(result.is_ok(), "watcher panic must stay in its own delivery");
}

#[test]
fn a_blocked_ask_watcher_does_not_delay_another_ask_deadline() {
  let mut system = threaded_system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  let (entered, blocked) = mpsc::channel();
  let (release, released) = mpsc::channel::<()>();
  let released = Mutex::new(released);
  let blocker = system.function_ref("blocker", move |_: Option<&ActorRef>, _: Message| {
    entered.send(()).unwrap();
    released
      .lock()
      .unwrap()
      .recv_timeout(dilated(Duration::from_secs(4)))
      .expect("the test releases the blocked watcher");
  });
  let notices = Sink::default();
  let sink = notices.clone();
  let quiet = system.function_ref("quiet", move |_: Option<&ActorRef>, message: Message| sink.record(message));
  let timeout = Timeout::new(dilated(Duration::from_millis(100)));
  let _first = responder.ask_with_timeout("first", timeout);
  let first = ask_sender.take();
  drop(first.send_system_message(SystemMessage::Watch { watchee: first.clone(), watcher: blocker }));
  blocked.recv_timeout(dilated(Duration::from_secs(2))).expect("the first watcher received its notice");

  let _second = responder.ask_with_timeout("second", timeout);
  let second_replier = ask_sender.take();
  drop(second_replier.send_system_message(SystemMessage::Watch { watchee: second_replier.clone(), watcher: quiet }));
  let delivered = wait_for_notices(&notices, 1, Duration::from_millis(700));
  release.send(()).expect("release the first watcher");

  assert_eq!(delivered, 1, "a blocked watcher delayed another ask's deadline notice");
}
#[test]
fn pipe_to_before_the_reply_dispatches_the_reply_once_it_arrives() {
  let mut system = system();

  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));

  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| recorder.record(message));

  let future: AskFuture = responder.ask("question");

  future.pipe_to(recipient);

  let sender = ask_sender.take();
  sender.tell("answer", sender.clone());
  system.run_until_idle();

  let received = sink.take();
  assert_eq!(received.len(), 1, "the reply should be piped exactly once");
  assert_eq!(received[0], "answer");
}

#[test]
fn pipe_to_after_the_reply_dispatches_the_reply() {
  let mut system = system();

  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));

  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| recorder.record(message));

  let future = responder.ask("question");
  let sender = ask_sender.take();
  sender.tell("answer", sender.clone());
  assert!(future.is_completed(), "the reply should have arrived before pipe_to");

  future.pipe_to(recipient);
  system.run_until_idle();

  let received = sink.take();
  assert_eq!(received.len(), 1, "the reply should be piped exactly once");
  assert_eq!(received[0], "answer");
}

// Pekko's `resolveActorRef` walks from the root guardian, which answers
// `temp` with the container of the temporary actors
// (`ActorRefProvider.scala:554-556`, `:636-664`), so the path of an ask's
// reply address resolves to it until the ask ends.
#[test]
fn the_path_of_an_ask_reply_address_resolves_to_it_until_the_ask_ends() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));

  let future = responder.ask("question");
  let replier = ask_sender.take();
  let resolved = system.resolve_actor_ref(&replier.path());
  assert_eq!(resolved, replier, "the reply address resolves by its path under /temp");

  resolved.tell("answer", responder);
  assert!(future.is_completed(), "a reply through the resolved address completes the ask");
  assert_ne!(system.resolve_actor_ref(&replier.path()), replier, "an ended ask leaves /temp");
}

#[test]
fn a_reply_to_the_piped_sender_is_dropped_and_the_result_is_unchanged() {
  let mut system = system();

  let responder_sink = Sink::default();
  let responder_recorder = responder_sink.clone();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, message: Message| {
    responder_recorder.record(message);
    captured.set(sender);
  });

  let recipient = system.function_ref("recipient", move |sender: Option<&ActorRef>, _message: Message| {
    if let Some(sender) = sender {
      sender.tell("reply-to-pipe", sender.clone());
    }
  });

  let future = responder.ask("question");
  let sender = ask_sender.take();
  sender.tell("answer", sender.clone());

  future.pipe_to(recipient);

  assert_eq!(
    responder_sink.take().len(),
    1,
    "the responder should receive only the original question, never the piped reply"
  );
  assert_eq!(future.await_result(dilated(Duration::from_secs(1))), "answer");
}

#[test]
fn an_unanswered_ask_on_a_registered_driver_times_out_within_max() {
  let mut system = system();
  // A driver is registered for this shard, so the wait drives the shard
  // instead of only blocking on the condition variable.
  system.attach_wait_driver();
  let silent = system.actor_of(Props::new(|| SilentActor));

  let max = dilated(Duration::from_millis(300));
  let started = time::Instant::now();
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| silent.ask("question").await_result(max)));
  let elapsed = started.elapsed();

  assert!(outcome.is_err(), "an unanswered ask should panic with the timeout");
  // `drive_until` spends up to `max` driving the shard; the fallback wait must
  // reuse that budget, so the total stays close to `max`, not `2 * max`.
  assert!(elapsed < max + dilated(Duration::from_millis(250)), "waited {elapsed:?}, more than about one {max:?}");
}

#[test]
fn a_reply_after_the_wait_limit_is_available_to_a_later_wait() {
  let mut system = threaded_system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  let ask = responder.ask_with_timeout("question", Timeout::new(dilated(Duration::from_secs(2))));
  let replier = ask_sender.take();
  let reply_thread = thread::spawn(move || {
    thread::sleep(dilated(Duration::from_millis(150)));
    replier.tell("question", responder);
  });

  let first = ask.try_await_result(dilated(Duration::from_millis(50)));
  assert!(matches!(first, Err(AskError::WaitTimedOut)), "{first:?}");
  reply_thread.join().expect("reply thread finishes");
  assert!(ask.is_completed(), "the reply arrived after the first wait limit");
  assert_eq!(ask.try_await_result(Duration::ZERO).expect("the reply arrived within the ask deadline"), "question");
}

#[test]
fn an_explicit_ask_deadline_is_used_instead_of_a_fixed_timeout() {
  let mut system = threaded_system();
  system.attach_wait_driver();
  let actor = system.actor_of(Props::new(|| SilentActor));
  let timeout = dilated(Duration::from_millis(40));
  let started = Instant::now();
  let ask = actor.ask_with_timeout("question", Timeout::new(timeout));

  let outcome = ask.try_await_result(dilated(Duration::from_millis(300)));
  assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "{outcome:?}");
  assert!(started.elapsed() >= timeout);
}

#[test]
fn a_timeout_beyond_the_clock_range_fails_at_start_without_sending() {
  let mut system = system();
  let received = Sink::default();
  let sink = received.clone();
  let responder = system.function_ref("responder", move |_: Option<&ActorRef>, message: Message| sink.record(message));
  let ask = responder.ask_with_timeout("question", Timeout::new(Duration::MAX));

  let outcome = ask.try_await_result(Duration::ZERO);
  assert!(
    matches!(&outcome, Err(AskError::Failed(cause)) if matches!(cause.downcast_ref::<ScheduleError>(), Some(ScheduleError::DelayTooLong(_)))),
    "expected ScheduleError::DelayTooLong, got {outcome:?}"
  );
  assert!(received.take().is_empty(), "a refused timeout must not send the question");
}

// The acceptance conditions of #948 (#931 S8): the notice that a watcher of an
// ask's temporary reply handle gets at the ask's deadline. Pekko schedules the
// deadline on a scheduler that runs on its own thread in real time
// (`AskSupport.scala:725-742`) and sends the watchers a `DeathWatchNotification`
// when the promise ends (`:663`). These tests hold that behavior whatever runs
// the deadline.

/// A boundary whose clock may not be read once armed, as `ClocklessBoundary`
/// in `tests/restart_limit_zero_no_clock.rs`. The system's own start reads
/// the clock once, for its uptime, before the test arms it. Its end puts the
/// deadline of each shutdown phase on the scheduler, which reads the clock too.
struct ClocklessBoundary {
  transport: ChannelBoundary,
  armed: AtomicBool,
}

impl ShardBoundary for ClocklessBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    if !self.armed.load(Ordering::SeqCst) {
      return None;
    }
    panic!("an ask's deadline must not read the boundary's clock");
  }

  fn post(&self, envelope: Envelope) {
    ShardBoundary::post(&self.transport, envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    ShardBoundary::poll(&self.transport)
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    ShardBoundary::poll_within(&self.transport, max)
  }

  fn has_pending(&self) -> bool {
    ShardBoundary::has_pending(&self.transport)
  }

  fn close(&self) {
    ShardBoundary::close(&self.transport);
  }
}

/// Starts an ask with `timeout` on `system` and has a function reference watch
/// its temporary reply handle. Returns the future, the reply handle, the
/// watcher's notices and the instant the ask started.
fn watched_ask(system: &mut ActorSystem, timeout: Timeout) -> (AskFuture, ActorRef, ActorRef, Sink, Instant) {
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  let notices = Sink::default();
  let sink = notices.clone();
  let watcher = system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| sink.record(message));
  let started = Instant::now();
  let future = responder.ask_with_timeout("question", timeout);
  let replier = ask_sender.take();
  drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));
  (future, replier, responder, notices, started)
}

/// Waits at most the dilated `max` for `notices` to hold at least `count` messages, and
/// returns how many it holds then.
fn wait_for_notices(notices: &Sink, count: usize, max: Duration) -> usize {
  let deadline = Instant::now() + dilated(max);
  loop {
    let held = notices.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).len();
    if held >= count || Instant::now() >= deadline {
      return held;
    }
    thread::sleep(dilated(Duration::from_millis(2)));
  }
}

#[test]
fn a_watcher_gets_its_notice_at_the_deadline_without_a_drive() {
  let mut system = threaded_system();
  let timeout = dilated(Duration::from_millis(50));
  let (_future, _replier, _responder, notices, started) = watched_ask(&mut system, Timeout::new(timeout));

  assert_eq!(wait_for_notices(&notices, 1, Duration::from_secs(2)), 1, "the notice came without a drive");
  assert!(started.elapsed() >= timeout, "the notice came before the deadline");
  thread::sleep(dilated(Duration::from_millis(100)));
  assert_eq!(notices.take().len(), 1, "the notice came once");
}

#[test]
fn a_clockless_system_refuses_a_timed_ask_without_sending() {
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new(), armed: AtomicBool::new(false) });
  let mut system = ActorSystem::new("AskFutureClockless", boundary.clone());
  let received = Sink::default();
  let sink = received.clone();
  let responder = system.function_ref("responder", move |_: Option<&ActorRef>, message: Message| sink.record(message));
  let future = responder.ask_with_timeout("question", Timeout::new(dilated(Duration::from_millis(50))));

  let outcome = future.try_await_result(Duration::ZERO);
  assert!(
    matches!(&outcome, Err(AskError::Failed(cause)) if matches!(cause.downcast_ref::<ScheduleError>(), Some(ScheduleError::SchedulerShutDown(_)))),
    "expected ScheduleError::SchedulerShutDown on clockless system, got {outcome:?}"
  );
  assert!(received.take().is_empty(), "a refused timed ask must not send the question");
}

#[test]
fn a_reply_racing_the_deadline_gives_the_watcher_one_notice() {
  for _ in 0..5 {
    let mut system = threaded_system();
    let timeout = dilated(Duration::from_millis(20));
    let (future, replier, responder, notices, _started) = watched_ask(&mut system, Timeout::new(timeout));
    let racer = thread::spawn(move || {
      thread::sleep(timeout);
      replier.tell("answer", responder);
    });
    racer.join().expect("the reply thread ends");

    assert_eq!(wait_for_notices(&notices, 1, Duration::from_secs(2)), 1);
    thread::sleep(dilated(Duration::from_millis(60)));
    assert_eq!(notices.take().len(), 1, "the reply and the deadline gave one notice together");
    assert!(matches!(future.try_await_result(Duration::ZERO), Ok(_) | Err(AskError::AskTimedOut(_))));
  }
}

#[test]
fn a_reply_before_a_long_deadline_gives_one_notice_and_cancels_the_deadline() {
  let mut system = threaded_system();
  let (future, replier, responder, notices, _started) =
    watched_ask(&mut system, Timeout::new(dilated(Duration::from_millis(300))));
  replier.tell("answer", responder);

  assert_eq!(wait_for_notices(&notices, 1, Duration::from_secs(1)), 1, "the reply ended the ask");
  thread::sleep(dilated(Duration::from_millis(500)));
  assert_eq!(notices.take().len(), 1, "the cancelled deadline gave no second notice");
  assert_eq!(future.try_await_result(Duration::ZERO).expect("the reply"), "answer");
}

#[test]
fn a_deadline_beyond_the_clock_s_range_is_refused_without_sending() {
  let mut system = threaded_system();
  let received = Sink::default();
  let sink = received.clone();
  let responder = system.function_ref("responder", move |_: Option<&ActorRef>, message: Message| sink.record(message));
  let future = responder.ask_with_timeout("question", Timeout::new(Duration::MAX));

  let outcome = future.try_await_result(Duration::ZERO);
  assert!(
    matches!(&outcome, Err(AskError::Failed(cause)) if matches!(cause.downcast_ref::<ScheduleError>(), Some(ScheduleError::DelayTooLong(_)))),
    "expected ScheduleError::DelayTooLong, got {outcome:?}"
  );
  assert!(received.take().is_empty(), "a refused deadline must not send the question");
}

#[test]
fn a_wait_that_does_not_drive_wakes_soon_after_a_reply_from_another_thread() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  let future = responder.ask("question");
  let replier = ask_sender.take();
  // The reply thread counts its delay from the moment the wait is about to
  // start, so the reply comes while the wait sleeps, not before it.
  let (waiting, wait_started) = mpsc::channel::<()>();
  let reply = thread::spawn(move || {
    wait_started.recv().expect("the wait is about to start");
    thread::sleep(dilated(Duration::from_millis(50)));
    replier.tell("answer", responder);
  });

  waiting.send(()).expect("the reply thread waits for the signal");
  let waited = Instant::now();
  let answer = future.try_await_result(dilated(Duration::from_secs(5))).expect("the reply arrives");
  let elapsed = waited.elapsed();
  reply.join().expect("the reply thread ends");

  assert_eq!(answer, "answer");
  assert!(
    elapsed < dilated(Duration::from_millis(500)),
    "the reply woke the wait at once, not after a sleep slice: {elapsed:?}"
  );
}

#[test]
fn a_selection_ask_prefixes_its_temporary_name_with_the_url_encoded_selection_path() {
  let system = system();
  let user = system.dead_letters().path().parent().with_child("user");
  let selection = system.actor_selection(&user.with_child("a b").with_child("x$1"));

  assert_eq!(selection.temp_name_prefix(), "_user_a+b_x%241");
}

#[test]
fn an_ask_to_the_root_guardian_returns_a_future_instead_of_panicking() {
  let system = system();
  let root = system.resolve_actor_ref(&system.dead_letters().path().parent());

  let ask = root.ask_with_timeout("question", Timeout::new(dilated(Duration::from_millis(10))));

  assert!(ask.try_await_result(Duration::ZERO).is_err(), "the root guardian does not answer");
}

fn ask_timed_out(outcome: Result<Message, AskError>) -> String {
  match outcome {
    | Err(AskError::AskTimedOut(cause)) => ToString::to_string(cause.message()),
    | other => panic!("expected the ask to fail with AskTimeoutException, got {other:?}"),
  }
}

#[test]
fn an_ask_to_dead_letters_fails_at_once_naming_the_recipient() {
  let system = system();
  let dead_letters = system.dead_letters();

  let future = dead_letters.ask_with_timeout(42_i32, Timeout::new(dilated(Duration::from_secs(30))));

  assert!(future.is_completed(), "an ask to dead letters completes at once");
  assert_eq!(
    ask_timed_out(future.try_await_result(Duration::ZERO)),
    alloc::format!("Recipient [{dead_letters}] had already been terminated. Message of type [i32].")
  );
  assert!(dead_letters.ask("no deadline").is_completed(), "an ask without a deadline fails at once too");
}

#[test]
fn an_ask_to_a_path_that_resolved_to_no_actor_fails_at_once() {
  let system = system();
  let unknown = system.dead_letters().path().parent().with_child("user").with_child("unknown");
  let empty = system.resolve_actor_ref(&unknown);

  let future = empty.ask_with_timeout(2.5_f64, Timeout::new(dilated(Duration::from_secs(30))));

  assert!(future.is_completed(), "an ask to an empty reference completes at once");
  assert!(ask_timed_out(future.try_await_result(Duration::ZERO)).starts_with("Recipient [Actor["));
}

#[test]
fn an_ask_to_a_stopped_actor_fails_at_once_even_with_a_zero_timeout() {
  let mut system = system();
  let actor = system.actor_of(Props::new(|| SilentActor));
  system.stop(&actor);
  system.run_until_idle();

  let future = actor.ask_with_timeout("question", Timeout::new(Duration::ZERO));

  assert_eq!(
    ask_timed_out(future.try_await_result(Duration::ZERO)),
    alloc::format!("Recipient [{actor}] had already been terminated. Message of type [&str].")
  );
}

#[test]
fn an_ask_with_a_zero_timeout_fails_as_an_illegal_argument_and_sends_nothing() {
  let mut system = system();
  let received = Sink::default();
  let sink = received.clone();
  let target = system.function_ref("target", move |_: Option<&ActorRef>, message: Message| sink.record(message));

  let future = target.ask_with_timeout("foo", Timeout::new(Duration::ZERO));
  system.run_until_idle();

  match future.try_await_result(dilated(Duration::from_secs(1))) {
    | Err(AskError::Failed(cause)) => {
      let cause = cause.downcast_ref::<NonPositiveAskTimeoutError>().expect("a NonPositiveAskTimeoutError");
      assert_eq!(
        cause.message(),
        alloc::format!("Timeout length must be positive, question not sent to [{target}]. Message of type [&str].")
      );
    },
    | other => panic!("expected the zero timeout to fail the ask, got {other:?}"),
  }
  assert!(received.take().is_empty(), "the question is not sent");
}

#[test]
fn a_selection_ask_with_a_zero_timeout_names_the_selection() {
  let mut system = system();
  let received = Sink::default();
  let sink = received.clone();
  let target = system.function_ref("target", move |_: Option<&ActorRef>, message: Message| sink.record(message));
  let selection = system.actor_selection(&target.path());

  let future = selection.ask_with_timeout("foo", Timeout::new(Duration::ZERO));
  system.run_until_idle();

  match future.try_await_result(dilated(Duration::from_secs(1))) {
    | Err(AskError::Failed(cause)) => assert_eq!(
      alloc::string::ToString::to_string(&cause),
      alloc::format!("Timeout length must be positive, question not sent to [{selection}]. Message of type [&str].")
    ),
    | other => panic!("expected the zero timeout to fail the ask, got {other:?}"),
  }
  assert!(received.take().is_empty(), "the question is not sent");
}

#[test]
fn a_selection_displays_its_anchor_and_path_as_the_original() {
  let system = system();
  let user = system.dead_letters().path().parent().with_child("user");
  let selection = system.actor_selection(&user.with_child("a").with_child("b*"));

  let shown = ToString::to_string(&selection);

  assert!(shown.starts_with("ActorSelection[Anchor("), "{shown}");
  assert!(shown.ends_with("), Path(/user/a/b*)]"), "{shown}");
  let root = ToString::to_string(&system.actor_selection(&user.parent()));
  assert!(root.ends_with("), Path(/)]"), "{root}");
}

#[test]
fn an_expired_ask_names_its_target_deadline_and_message_type() {
  let mut system = system();
  system.attach_wait_driver();
  let silent = system.actor_of_named(Props::new(|| SilentActor), "silent").expect("spawn silent");

  let timeout = dilated(Duration::from_millis(50));
  let future = silent.ask_with_timeout(17_i32, Timeout::new(timeout));
  let millis = timeout.as_millis();

  assert_eq!(
    ask_timed_out(future.try_await_result(dilated(Duration::from_secs(5)))),
    alloc::format!(
      "Ask timed out on [{silent}] after [{millis} ms]. Message of type [i32]. A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
    )
  );
  assert!(alloc::string::ToString::to_string(&silent.path()).ends_with("/user/silent"));
}

// `AskSupport.scala` L290-294 and L730-735: an ask from a sender names it
// after the question's type in each failure, as ` was sent by [<sender>]`.
#[test]
fn an_ask_from_a_sender_names_it_in_each_failure() {
  let mut system = system();
  system.attach_wait_driver();
  let sender = system.actor_of(Props::new(|| SilentActor));
  let silent = system.actor_of(Props::new(|| SilentActor));
  let target = system.function_ref("target", |_: Option<&ActorRef>, _: Message| {});
  let dead_letters = system.dead_letters();
  let timeout = dilated(Duration::from_millis(50));
  let millis = timeout.as_millis();

  let expired = silent.ask_with_sender(17_i32, Timeout::new(timeout), &sender);
  let not_sent = target.ask_with_sender("foo", Timeout::new(Duration::ZERO), &sender);
  let terminated = dead_letters.ask_with_sender(42_i32, Timeout::new(timeout), &sender);

  assert_eq!(
    ask_timed_out(expired.try_await_result(dilated(Duration::from_secs(5)))),
    alloc::format!(
      "Ask timed out on [{silent}] after [{millis} ms]. Message of type [i32] was sent by [{sender}]. A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
    )
  );
  match not_sent.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(
      ToString::to_string(&cause),
      alloc::format!(
        "Timeout length must be positive, question not sent to [{target}]. Message of type [&str] was sent by [{sender}]."
      )
    ),
    | other => panic!("expected the zero timeout to fail the ask, got {other:?}"),
  }
  assert_eq!(
    ask_timed_out(terminated.try_await_result(Duration::ZERO)),
    alloc::format!(
      "Recipient [{dead_letters}] had already been terminated. Message of type [i32] was sent by [{sender}]."
    )
  );
}

#[test]
fn a_selection_ask_from_a_sender_names_it_in_each_failure() {
  let mut system = system();
  system.attach_wait_driver();
  let sender = system.actor_of(Props::new(|| SilentActor));
  let silent = system.actor_of_named(Props::new(|| SilentActor), "silent").expect("spawn silent");
  let selection = system.actor_selection(&silent.path());
  let timeout = dilated(Duration::from_millis(50));
  let millis = timeout.as_millis();

  let expired = selection.ask_with_sender(17_i32, Timeout::new(timeout), &sender);
  let not_sent = selection.ask_with_sender("foo", Timeout::new(Duration::ZERO), &sender);

  assert_eq!(
    ask_timed_out(expired.try_await_result(dilated(Duration::from_secs(5)))),
    alloc::format!(
      "Ask timed out on [{selection}] after [{millis} ms]. Message of type [i32] was sent by [{sender}]. A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
    )
  );
  match not_sent.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(
      ToString::to_string(&cause),
      alloc::format!(
        "Timeout length must be positive, question not sent to [{selection}]. Message of type [&str] was sent by [{sender}]."
      )
    ),
    | other => panic!("expected the zero timeout to fail the ask, got {other:?}"),
  }
}

/// Replies `"answer"` to whoever sent the question and keeps that sender.
struct AnswerSender(Arc<Mutex<Option<ActorRef>>>);

impl Actor for AnswerSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    *self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(sender.clone());
    sender.tell("answer", context.self_ref());
    Ok(())
  }
}

// `AskSupport.scala` L371-380: the sender of an ask is only named in its
// failure. The question goes from the temporary reply address, and a
// recipient that has already been terminated gets it from no sender.
#[test]
fn the_sender_of_an_ask_does_not_send_the_question() {
  let mut system = system();
  system.attach_wait_driver();
  let sender = system.actor_of(Props::new(|| SilentActor));
  let seen = Arc::new(Mutex::new(None));
  let asked = system.actor_of(Props::new({
    let seen = seen.clone();
    move || AnswerSender(seen.clone())
  }));
  let dead = Sink::default();
  let letters = dead.clone();
  let listener = system.function_ref("dead-letters", move |_: Option<&ActorRef>, message: Message| {
    letters.record(message);
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));

  let answered = asked.ask_with_sender("question", Timeout::new(dilated(Duration::from_secs(5))), &sender);
  let reply = answered.try_await_result(dilated(Duration::from_secs(5))).expect("the reply address gets the answer");
  let terminated =
    system.dead_letters().ask_with_sender("lost", Timeout::new(dilated(Duration::from_secs(5))), &sender);
  system.run_until_idle();

  assert_eq!(reply.downcast_ref::<&str>(), Some(&"answer"));
  let replied_to = seen.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone().expect("the question arrived");
  assert_ne!(replied_to, sender, "the question goes from the reply address, not from the sender");
  assert!(terminated.is_completed());
  let letters = dead.take();
  let letter = letters
    .iter()
    .filter_map(|message| message.downcast_ref::<DeadLetter>())
    .find(|letter| letter.message().downcast_ref::<&str>() == Some(&"lost"))
    .expect("the question to a terminated recipient reaches dead letters");
  assert_eq!(letter.sender(), &system.dead_letters(), "it goes from no sender, not from the named sender");
}

#[test]
fn an_ask_of_a_wrapped_message_names_the_payload_type() {
  let mut system = system();
  system.attach_wait_driver();
  let silent = system.actor_of(Props::new(|| SilentActor));
  let target = system.function_ref("target", |_: Option<&ActorRef>, _: Message| {});

  let expired = silent.ask_with_timeout(Message::new(17_i32), Timeout::new(dilated(Duration::from_millis(20))));
  let not_sent = target.ask_with_timeout(Message::new(17_i32), Timeout::new(Duration::ZERO));
  let terminated = system.dead_letters().ask(Message::new(17_i32));

  assert!(ask_timed_out(expired.try_await_result(dilated(Duration::from_secs(5)))).contains("Message of type [i32]."));
  match not_sent.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => {
      assert!(alloc::string::ToString::to_string(&cause).ends_with("Message of type [i32]."), "{cause}");
    },
    | other => panic!("expected the zero timeout to fail the ask, got {other:?}"),
  }
  assert!(ask_timed_out(terminated.try_await_result(Duration::ZERO)).ends_with("Message of type [i32]."));
}

#[test]
fn an_ask_to_a_stopped_function_reference_is_sent_and_fails_at_once_even_with_a_zero_timeout() {
  let mut system = system();
  let target = system.function_ref("target", |_: Option<&ActorRef>, _: Message| {});
  system.stop(&target);
  system.run_until_idle();

  let future = target.ask_with_timeout("question", Timeout::new(Duration::ZERO));

  assert_eq!(
    ask_timed_out(future.try_await_result(Duration::ZERO)),
    alloc::format!("Recipient [{target}] had already been terminated. Message of type [&str].")
  );
}

/// Records the sender of every message it receives.
struct SenderRecorder(Arc<Mutex<Vec<ActorRef>>>);

impl Actor for SenderRecorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().push(context.sender());
    Ok(())
  }
}

// `PipeToSupport.pipeTo` defaults its sender to `Actor.noSender`, and the
// recipient of a message sent from `noSender` reads `deadLetters` as its sender
// (`ActorCell.scala:615-619`, `Envelope.apply`).
#[test]
fn a_piped_result_reaches_its_recipient_from_dead_letters() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  let senders = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&senders);
  let recipient = system.actor_of(Props::new(move || SenderRecorder(Arc::clone(&recorded))));
  system.run_until_idle();

  let piped_later = responder.ask("question");
  piped_later.pipe_to(recipient.clone());
  ask_sender.take().tell("answer", responder.clone());
  let piped_at_once = responder.ask("question");
  ask_sender.take().tell("answer", responder);
  piped_at_once.pipe_to(recipient);
  system.run_until_idle();

  assert_eq!(*senders.lock().unwrap(), alloc::vec![system.dead_letters(), system.dead_letters()]);
}

// `AskSupport.internalAsk` sends the question to a recipient that has already
// been terminated with `actorRef ! message` from `Actor.noSender`, so the dead
// letter carries `deadLetters` as its sender (`AskSupport.scala:372-374`,
// `Envelope.apply`).
#[test]
fn an_ask_to_a_stopped_actor_sends_the_question_from_dead_letters() {
  let mut system = system();
  let letters = Sink::default();
  let letter_sink = letters.clone();
  let listener =
    system.function_ref("listener", move |_: Option<&ActorRef>, message: Message| letter_sink.record(message));
  let letter_class = EventClass::of::<DeadLetter>();
  assert!(system.event_stream().subscribe(Some(listener), letter_class));
  let stopped = system.actor_of(Props::new(|| SilentActor));
  system.run_until_idle();
  system.stop(&stopped);
  system.run_until_idle();

  let _failed = stopped.ask("question");
  system.run_until_idle();

  let senders: Vec<ActorRef> = letters
    .take()
    .iter()
    .filter_map(|message| message.downcast_ref::<DeadLetter>())
    .filter(|letter| letter.message().downcast_ref::<&str>() == Some(&"question"))
    .map(|letter| letter.sender().clone())
    .collect();
  assert_eq!(senders, alloc::vec![system.dead_letters()]);
}

// A local path that resolved to no actor is Pekko's `EmptyLocalActorRef`,
// which `internalAsk` also treats as terminated and sends to from
// `Actor.noSender`; its dead letter carries `deadLetters` as its sender.
#[test]
fn an_ask_to_a_path_without_an_actor_sends_the_question_from_dead_letters() {
  let mut system = system();
  let letters = Sink::default();
  let letter_sink = letters.clone();
  let listener =
    system.function_ref("listener", move |_: Option<&ActorRef>, message: Message| letter_sink.record(message));
  let letter_class = EventClass::of::<DeadLetter>();
  assert!(system.event_stream().subscribe(Some(listener), letter_class));
  let unknown = system.dead_letters().path().parent().with_child("user").with_child("unknown");
  let empty = system.resolve_actor_ref(&unknown);

  let _failed = empty.ask("question");
  system.run_until_idle();

  let senders: Vec<ActorRef> = letters
    .take()
    .iter()
    .filter_map(|message| message.downcast_ref::<DeadLetter>())
    .filter(|letter| letter.message().downcast_ref::<&str>() == Some(&"question"))
    .map(|letter| letter.sender().clone())
    .collect();
  assert_eq!(senders, alloc::vec![system.dead_letters()]);
}

// `pipeTo` sends from `Actor.noSender`, and `FunctionRef.!` hands that `null`
// to its function as it is (`ActorRef.scala:868-873`).
#[test]
fn a_piped_result_reaches_a_function_reference_from_no_sender() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  let senders = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&senders);
  let recipient = system.function_ref("recipient", move |sender: Option<&ActorRef>, _: Message| {
    recorded.lock().unwrap().push(sender.cloned());
  });

  let piped = responder.ask("question");
  piped.pipe_to(recipient);
  ask_sender.take().tell("answer", responder);
  system.run_until_idle();

  assert_eq!(*senders.lock().unwrap(), alloc::vec![None]);
}

// A stopped `FunctionRef` hands its messages to `deadLetterMessageHandler`,
// which tells `deadLetters` with the `null` sender; the dead letter then names
// `deadLetters` as its sender (`ActorRef.scala:834-835`, `ActorRef.scala:656-661`).
#[test]
fn an_ask_to_a_stopped_function_reference_sends_the_question_from_dead_letters() {
  let mut system = system();
  let letters = Sink::default();
  let letter_sink = letters.clone();
  let listener =
    system.function_ref("listener", move |_: Option<&ActorRef>, message: Message| letter_sink.record(message));
  let letter_class = EventClass::of::<DeadLetter>();
  assert!(system.event_stream().subscribe(Some(listener), letter_class));
  let stopped = system.function_ref("stopped", |_: Option<&ActorRef>, _: Message| {});
  system.stop(&stopped);
  system.run_until_idle();

  let _failed = stopped.ask("question");
  system.run_until_idle();

  let senders: Vec<ActorRef> = letters
    .take()
    .iter()
    .filter_map(|message| message.downcast_ref::<DeadLetter>())
    .filter(|letter| letter.message().downcast_ref::<&str>() == Some(&"question"))
    .map(|letter| letter.sender().clone())
    .collect();
  assert_eq!(senders, alloc::vec![system.dead_letters()]);
}
