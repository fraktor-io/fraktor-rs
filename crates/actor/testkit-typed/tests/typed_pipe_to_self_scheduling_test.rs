// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Where `ActorContext::pipe_to_self` polls a piped future, in a running
//! system (#2468).
//!
//! Pekko runs the callback of `pipeToSelf` on the `parasitic` context
//! (`ActorContextImpl.scala:280-283`), and the callback only sends an
//! `AdaptMessage`; it never re-enters the future. A Rust future is polled,
//! so a poll that ran on the thread that wakes the future would re-enter it
//! there. These tests check that no wake polls the future on the waker's
//! call stack: a source that wakes while it holds the lock the future reads
//! is not deadlocked, a future that keeps waking itself leaves the actor
//! free to handle its other messages, a result completed after the actor
//! stopped goes to dead letters and the future is released, actors that
//! start the system's poller at once all get their results, and a wake after
//! the system terminated releases the future without panicking.

use std::{
  future::{ready, Future},
  panic::panic_any,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Barrier, Mutex, Weak,
  },
  task::{Context, Poll, Waker},
  thread::{self, ThreadId},
  time::Duration,
};

use crate::support::Promise;
use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout};
use fraktor_actor_kernel::kernel::{
  actor::{
    scheduler::{InlineTaskExecutor, TaskExecutor},
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps,
  },
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::classic::ClassicActorSystemOps,
  behavior::{Behaviors, Signal},
  context::ActorContext,
  props::Props,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestKitSettings};

/// A source whose state the future reads under the same lock.
#[derive(Default)]
struct LockedSource {
  state: Mutex<(Option<u32>, Option<Waker>)>,
}

/// Reads the value of a [`LockedSource`] under its lock.
struct Locked(Arc<LockedSource>);

impl Future for Locked {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let mut state = self.0.state.lock().unwrap();
    match state.0.take() {
      | Some(value) => Poll::Ready(Ok(value)),
      | None => {
        let previous = state.1.replace(context.waker().clone());
        drop(state);
        drop(previous);
        Poll::Pending
      },
    }
  }
}

/// Pipes a future whose source wakes it while it holds the lock the future
/// reads, from another thread, and checks that the source returns from the
/// wake and the result arrives.
fn wake_while_holding_the_lock(kit: &ActorTestKit) {
  let probe: TestProbe<u32> = kit.create_test_probe();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let source = Arc::new(LockedSource::default());
  let piped = Arc::clone(&source);
  let reply_to = probe.actor_ref().clone();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    context.pipe_to_self(Locked(Arc::clone(&piped)), |result| result.unwrap_or_default());
    piped_ref.tell("piped");
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |n| {
      reply_to.tell(n);
      Behaviors::same()
    })
  }));
  piped_probe.expect_message("piped");

  let (woken, done) = mpsc::channel();
  thread::spawn(move || {
    let mut state = source.state.lock().unwrap();
    state.0 = Some(7);
    if let Some(waker) = state.1.take() {
      waker.wake();
    }
    drop(state);
    let _sent = woken.send(());
  });
  done
    .recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(3)))
    .expect("the source returned from wake while it held its lock");
  probe.expect_message(7);
}

#[test]
fn a_source_that_wakes_while_holding_its_lock_is_not_deadlocked() {
  wake_while_holding_the_lock(&ActorTestKit::new("PipeToSelfScheduling"));
}

// A default dispatcher on an execution context that runs each task on the
// caller's stack delivers to the system's poller inside the wake; the
// poller defers the poll to a scheduler tick instead.
#[test]
fn a_source_that_wakes_while_holding_its_lock_is_not_deadlocked_on_an_inline_dispatcher() {
  let inline: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor);
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(BootstrapSetup::new().with_default_execution_context(inline));
  wake_while_holding_the_lock(&ActorTestKit::with_setup("PipeToSelfInline", setup));
}

/// Wakes itself on every poll until `released`, and gives up after `limit`
/// polls.
struct SelfWaking {
  released: Arc<AtomicBool>,
  polls: Arc<AtomicUsize>,
  limit: usize,
}

impl Future for SelfWaking {
  type Output = Result<&'static str, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let polls = self.polls.fetch_add(1, Ordering::SeqCst) + 1;
    if self.released.load(Ordering::SeqCst) {
      return Poll::Ready(Ok("released"));
    }
    if polls >= self.limit {
      return Poll::Ready(Ok("starved"));
    }
    context.waker().wake_by_ref();
    Poll::Pending
  }
}

#[derive(Debug)]
enum Command {
  Release,
  Piped(&'static str),
}

#[test]
fn a_future_that_keeps_waking_itself_leaves_the_actor_its_other_messages() {
  let kit = ActorTestKit::new("PipeToSelfScheduling");
  let probe: TestProbe<&'static str> = kit.create_test_probe();
  let released = Arc::new(AtomicBool::new(false));
  let polls = Arc::new(AtomicUsize::new(0));
  let flag = Arc::clone(&released);
  let counter = Arc::clone(&polls);
  let reply_to = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
    let future = SelfWaking { released: Arc::clone(&flag), polls: Arc::clone(&counter), limit: 100_000 };
    context.pipe_to_self(future, |result| Command::Piped(result.unwrap_or("failed")));
    let flag = Arc::clone(&flag);
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |command| {
      match command {
        | Command::Release => {
          flag.store(true, Ordering::SeqCst);
          reply_to.tell("handled release");
        },
        | Command::Piped(result) => reply_to.tell(result),
      }
      Behaviors::same()
    })
  }));

  actor.tell(Command::Release);
  probe.expect_message("handled release");
  probe.expect_message("released");
  assert!(polls.load(Ordering::SeqCst) < 100_000);
}

#[test]
fn a_result_completed_after_the_actor_stopped_is_dead_lettered_and_released() {
  let kit = ActorTestKit::new("PipeToSelfScheduling");
  let dead_letters = kit.create_dead_letter_probe();
  let mapped = Arc::new(AtomicUsize::new(0));
  let held = Arc::new(());
  let released: Weak<()> = Arc::downgrade(&held);
  let promise: Promise<Result<u32, ()>> = Promise::new();
  let piped = promise.clone();
  let counter = Arc::clone(&mapped);
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  let holder = Mutex::new(Some(held));
  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    let held = holder.lock().unwrap().take();
    let counter = Arc::clone(&counter);
    context.pipe_to_self(piped.clone(), move |result| {
      drop(held);
      counter.fetch_add(1, Ordering::SeqCst);
      result.unwrap_or_default()
    });
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: u32| Behaviors::same())
  }));
  piped_probe.expect_message("piped");
  kit.stop(&actor);

  promise.complete(Ok(1));
  let dead = dead_letters.receive_message();
  let type_name = dead.classic().message().payload_type_name();
  assert!(type_name.contains("AdaptMessage"), "{type_name:?}");
  drop(dead);
  assert_eq!(mapped.load(Ordering::SeqCst), 0, "the function ran for a stopped actor");
  assert!(released.upgrade().is_none(), "the piped future and its function were not released");
}

#[test]
fn actors_that_pipe_at_once_on_a_fresh_system_all_get_their_results() {
  const ACTORS: u32 = 16;
  let kit = ActorTestKit::new("PipeToSelfScheduling");
  let probe: TestProbe<u32> = kit.create_test_probe();
  let promises: Vec<Promise<Result<u32, ()>>> = (0..ACTORS).map(|_| Promise::new()).collect();
  for promise in &promises {
    let piped = promise.clone();
    let reply_to = probe.actor_ref().clone();
    kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
      context.pipe_to_self(piped.clone(), |result| result.unwrap_or_default());
      let reply_to = reply_to.clone();
      Behaviors::receive_message(move |n| {
        reply_to.tell(n);
        Behaviors::same()
      })
    }));
  }
  let completers: Vec<_> = promises
    .into_iter()
    .enumerate()
    .map(|(index, promise)| thread::spawn(move || promise.complete(Ok(u32::try_from(index).unwrap_or_default()))))
    .collect();
  for completer in completers {
    completer.join().expect("the completer returned");
  }
  let mut received: Vec<u32> = (0..ACTORS).map(|_| probe.receive_message()).collect();
  received.sort_unstable();
  assert_eq!(received, (0..ACTORS).collect::<Vec<_>>());
}

#[test]
fn a_wake_after_the_system_terminated_releases_the_future_without_panicking() {
  let mut kit = ActorTestKit::new("PipeToSelfScheduling");
  let held = Arc::new(());
  let released: Weak<()> = Arc::downgrade(&held);
  let holder = Mutex::new(Some(held));
  let promise: Promise<Result<u32, ()>> = Promise::new();
  let piped = promise.clone();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    let held = holder.lock().unwrap().take();
    context.pipe_to_self(piped.clone(), move |result| {
      drop(held);
      result.unwrap_or_default()
    });
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: u32| Behaviors::same())
  }));
  piped_probe.expect_message("piped");
  drop(piped_probe);
  kit.shutdown_test_kit();

  promise.complete(Ok(1));
  drop(promise);
  assert!(released.upgrade().is_none(), "the piped future was kept after the system terminated");
}

/// A control message the squatter reports by its number.
struct Control(u8);

/// Takes the poller's name first, and reports every message it receives,
/// before any conversion: a control message by its number, anything else by
/// its type.
struct Squatter {
  reports: ActorRef<String>,
}

impl Actor for Squatter {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let report = match message.downcast_ref::<Control>() {
      | Some(Control(n)) => format!("control-{n}"),
      | None => message.payload_type_name().to_owned(),
    };
    self.reports.tell(report);
    Ok(())
  }
}

#[test]
fn an_actor_that_took_the_pollers_name_first_never_gets_a_poll() {
  let kit = ActorTestKit::new("PipeToSelfScheduling");
  let reports: TestProbe<String> = kit.create_test_probe();
  let reporting = reports.actor_ref().clone();
  let squatter = kit
    .system()
    .classic()
    .downgrade()
    .system_actor_of(ClassicProps::new(move || Squatter { reports: reporting.clone() }), "pipe-to-self")
    .expect("the name is free before the first pipe");
  squatter.tell(Control(1), squatter.no_sender());
  reports.expect_message("control-1".to_owned());

  let probe: TestProbe<u32> = kit.create_test_probe();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let promise: Promise<Result<u32, ()>> = Promise::new();
  let piped = promise.clone();
  let reply_to = probe.actor_ref().clone();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    context.pipe_to_self(piped.clone(), |result| result.unwrap_or_default());
    piped_ref.tell("piped");
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |n| {
      reply_to.tell(n);
      Behaviors::same()
    })
  }));
  piped_probe.expect_message("piped");

  // A poll handed to the squatter would reach it during the wake, before
  // the second control message.
  promise.complete(Ok(9));
  squatter.tell(Control(2), squatter.no_sender());
  reports.expect_message("control-2".to_owned());
  probe.expect_message(9);
  probe.expect_no_message();
  squatter.tell(Control(3), squatter.no_sender());
  reports.expect_message("control-3".to_owned());
}

/// Keeps its waker in a shared slot it does not take it out of, and records
/// its drop.
struct KeepsItsWaker {
  waker: Arc<Mutex<Option<Waker>>>,
  _held: Arc<()>,
}

impl Future for KeepsItsWaker {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().unwrap().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

#[test]
fn a_wake_after_the_system_terminated_releases_a_future_that_keeps_its_waker() {
  let mut kit = ActorTestKit::new("PipeToSelfScheduling");
  let held = Arc::new(());
  let released: Weak<()> = Arc::downgrade(&held);
  let holder = Mutex::new(Some(held));
  let waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
  let slot = Arc::clone(&waker);
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    let held = holder.lock().unwrap().take();
    context.pipe_to_self(
      KeepsItsWaker { waker: Arc::clone(&slot), _held: held.expect("the actor starts once") },
      |result| result.unwrap_or_default(),
    );
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: u32| Behaviors::same())
  }));
  piped_probe.expect_message("piped");
  drop(piped_probe);
  kit.shutdown_test_kit();

  waker.lock().unwrap().as_ref().expect("the future registered its waker").wake_by_ref();
  assert!(released.upgrade().is_none(), "the future was kept by its own waker after the system terminated");
}

/// Keeps its waker in a [`LockedSource`] and records, when dropped, whether
/// the source's lock was free.
struct ChecksTheLockOnDrop {
  source: Arc<LockedSource>,
  lock_was_free: Arc<Mutex<Option<bool>>>,
}

impl Future for ChecksTheLockOnDrop {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.source.state.lock().unwrap().1.replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

impl Drop for ChecksTheLockOnDrop {
  fn drop(&mut self) {
    let free = self.source.state.try_lock().is_ok();
    *self.lock_was_free.lock().unwrap() = Some(free);
  }
}

#[test]
fn a_future_is_not_released_on_the_stack_of_a_wake_under_the_sources_lock_after_the_system_terminated() {
  let mut kit = ActorTestKit::new("PipeToSelfScheduling");
  let source = Arc::new(LockedSource::default());
  let lock_was_free = Arc::new(Mutex::new(None));
  let future =
    Mutex::new(Some(ChecksTheLockOnDrop { source: Arc::clone(&source), lock_was_free: Arc::clone(&lock_was_free) }));
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    let future = future.lock().unwrap().take().expect("the actor starts once");
    context.pipe_to_self(future, |result| result.unwrap_or_default());
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: u32| Behaviors::same())
  }));
  piped_probe.expect_message("piped");
  drop(piped_probe);
  let kept = source.state.lock().unwrap().1.take().expect("the pending future registered its waker");
  kit.shutdown_test_kit();

  let state = source.state.lock().unwrap();
  kept.wake();
  drop(state);
  assert_eq!(*lock_was_free.lock().unwrap(), Some(true), "the future was dropped while the source held its lock");
}

#[test]
fn a_pending_future_whose_source_keeps_its_waker_is_released_when_the_system_terminates() {
  let mut kit = ActorTestKit::new("PipeToSelfScheduling");
  let held = Arc::new(());
  let released: Weak<()> = Arc::downgrade(&held);
  let holder = Mutex::new(Some(held));
  let source = Arc::new(LockedSource::default());
  let piped = Arc::clone(&source);
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    let held = holder.lock().unwrap().take();
    context.pipe_to_self(Locked(Arc::clone(&piped)), move |result| {
      drop(held);
      result.unwrap_or_default()
    });
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: u32| Behaviors::same())
  }));
  piped_probe.expect_message("piped");
  drop(piped_probe);
  kit.shutdown_test_kit();

  assert!(source.state.lock().unwrap().1.is_some(), "the source keeps the waker");
  assert!(released.upgrade().is_none(), "the pending future was kept after the system terminated");
}

#[test]
fn with_the_pollers_name_taken_first_a_stop_releases_the_pending_future_and_a_later_wake_under_the_lock_drops_nothing()
{
  let mut kit = ActorTestKit::new("PipeToSelfScheduling");
  let reports: TestProbe<String> = kit.create_test_probe();
  let reporting = reports.actor_ref().clone();
  let squatter = kit
    .system()
    .classic()
    .downgrade()
    .system_actor_of(ClassicProps::new(move || Squatter { reports: reporting.clone() }), "pipe-to-self")
    .expect("the name is free before the first pipe");
  squatter.tell(Control(1), squatter.no_sender());
  reports.expect_message("control-1".to_owned());

  let source = Arc::new(LockedSource::default());
  let lock_was_free = Arc::new(Mutex::new(None));
  let future =
    Mutex::new(Some(ChecksTheLockOnDrop { source: Arc::clone(&source), lock_was_free: Arc::clone(&lock_was_free) }));
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    let future = future.lock().unwrap().take().expect("the actor starts once");
    context.pipe_to_self(future, |result| result.unwrap_or_default());
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: u32| Behaviors::same())
  }));
  piped_probe.expect_message("piped");

  // A run the wake hands over reaches the squatter, if at all, before the
  // second control message.
  let woken = source.state.lock().unwrap().1.take().expect("the pending future registered its waker");
  woken.wake();
  squatter.tell(Control(2), squatter.no_sender());
  reports.expect_message("control-2".to_owned());
  reports.expect_no_message();
  let kept = source.state.lock().unwrap().1.take().expect("the pending future registered its waker");
  drop(reports);
  drop(piped_probe);
  kit.shutdown_test_kit();
  assert_eq!(*lock_was_free.lock().unwrap(), Some(true), "the stop did not release the pending future");

  let state = source.state.lock().unwrap();
  kept.wake();
  drop(state);
  assert_eq!(*lock_was_free.lock().unwrap(), Some(true), "the future was dropped while the source held its lock");
}

#[test]
fn a_future_first_piped_while_the_system_terminates_is_released_and_a_later_wake_under_the_lock_drops_nothing() {
  let mut kit = ActorTestKit::new("PipeToSelfScheduling");
  let source = Arc::new(LockedSource::default());
  let lock_was_free = Arc::new(Mutex::new(None));
  let future = Arc::new(Mutex::new(Some(ChecksTheLockOnDrop {
    source: Arc::clone(&source),
    lock_was_free: Arc::clone(&lock_was_free),
  })));
  let started_probe: TestProbe<&'static str> = kit.create_test_probe();
  let started = started_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |_context: &mut dyn ActorContext<u32>| {
    started.tell("started");
    let future = Arc::clone(&future);
    Behaviors::receive_signal(move |context: &mut dyn ActorContext<u32>, signal: &Signal| {
      if matches!(signal, Signal::PostStop) {
        if let Some(future) = future.lock().unwrap().take() {
          context.pipe_to_self(future, |result| result.unwrap_or_default());
        }
      }
      Behaviors::same()
    })
  }));
  started_probe.expect_message("started");
  drop(started_probe);
  kit.shutdown_test_kit();
  assert_eq!(*lock_was_free.lock().unwrap(), Some(true), "the future piped while the system terminated was kept");

  let mut state = source.state.lock().unwrap();
  let kept = state.1.take().expect("the future piped while the system terminated registered its waker");
  kept.wake();
  drop(state);
  assert_eq!(*lock_was_free.lock().unwrap(), Some(true), "the future was dropped while the source held its lock");
}

/// Stays pending with its waker kept outside, and panics when dropped.
struct PanicsWhenDropped {
  waker: Arc<Mutex<Option<Waker>>>,
}

impl Future for PanicsWhenDropped {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().unwrap().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

impl Drop for PanicsWhenDropped {
  fn drop(&mut self) {
    panic!("the piped future panics when dropped");
  }
}

#[test]
fn a_stop_releases_every_pending_future_although_the_drop_of_one_panics() {
  let mut kit = ActorTestKit::new("PipeToSelfScheduling");
  let held = Arc::new(());
  let released: Weak<()> = Arc::downgrade(&held);
  let holder = Mutex::new(Some(held));
  let (panicking_waker, kept_waker) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(None)));
  let (panicking_slot, kept_slot) = (Arc::clone(&panicking_waker), Arc::clone(&kept_waker));
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    context.pipe_to_self(PanicsWhenDropped { waker: Arc::clone(&panicking_slot) }, |result| result.unwrap_or_default());
    let held = holder.lock().unwrap().take().expect("the actor starts once");
    context
      .pipe_to_self(KeepsItsWaker { waker: Arc::clone(&kept_slot), _held: held }, |result| result.unwrap_or_default());
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: u32| Behaviors::same())
  }));
  piped_probe.expect_message("piped");
  drop(piped_probe);
  kit.shutdown_test_kit();

  assert!(released.upgrade().is_none(), "a panic in the drop of one future kept the other after the system terminated");
  assert!(
    kept_waker.lock().unwrap().is_some() && panicking_waker.lock().unwrap().is_some(),
    "the sources keep the wakers"
  );
}

/// A panic payload that panics when it is dropped.
struct PanicsWhenItsPayloadIsDropped;

impl Drop for PanicsWhenItsPayloadIsDropped {
  fn drop(&mut self) {
    panic!("the payload panics when dropped");
  }
}

/// Stays pending with its waker kept outside, and panics with a payload that
/// panics when it is dropped.
struct PanicsWithAPanickingPayload {
  waker: Arc<Mutex<Option<Waker>>>,
}

impl Future for PanicsWithAPanickingPayload {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().unwrap().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

impl Drop for PanicsWithAPanickingPayload {
  fn drop(&mut self) {
    panic_any(PanicsWhenItsPayloadIsDropped);
  }
}

#[test]
fn a_stop_releases_every_pending_future_although_a_drop_panics_with_a_payload_that_panics_too() {
  let mut kit = ActorTestKit::new("PipeToSelfScheduling");
  let held = Arc::new(());
  let released: Weak<()> = Arc::downgrade(&held);
  let holder = Mutex::new(Some(held));
  let wakers: [Arc<Mutex<Option<Waker>>>; 3] = Default::default();
  let slots = wakers.clone();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    context.pipe_to_self(PanicsWhenDropped { waker: Arc::clone(&slots[0]) }, |result| result.unwrap_or_default());
    context
      .pipe_to_self(PanicsWithAPanickingPayload { waker: Arc::clone(&slots[1]) }, |result| result.unwrap_or_default());
    let held = holder.lock().unwrap().take().expect("the actor starts once");
    context
      .pipe_to_self(KeepsItsWaker { waker: Arc::clone(&slots[2]), _held: held }, |result| result.unwrap_or_default());
    piped_ref.tell("piped");
    Behaviors::receive_message(|_: u32| Behaviors::same())
  }));
  piped_probe.expect_message("piped");
  drop(piped_probe);
  kit.shutdown_test_kit();

  assert!(
    released.upgrade().is_none(),
    "a panicking payload of one drop kept another future after the system terminated"
  );
  assert!(wakers.iter().all(|waker| waker.lock().unwrap().is_some()), "the sources keep the wakers");
}

/// The default mailbox bounded at one message, with no wait to push.
fn bounded_default_mailbox() -> ActorSystemSetup {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox(
    "pekko.actor.default-mailbox",
    MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO),
  );
  ActorSystemSetup::empty().with_setup(settings)
}

#[test]
fn results_completed_at_once_all_arrive_although_the_default_mailbox_holds_one_message() {
  const ACTORS: usize = 4;
  let mut spec = FraktorSpec::with_setup("PipeToSelfBoundedMailbox", bounded_default_mailbox());
  let delivered = Arc::new(AtomicUsize::new(0));
  let promises: Vec<Promise<Result<u32, ()>>> = (0..ACTORS).map(|_| Promise::new()).collect();
  for promise in &promises {
    let piped = promise.clone();
    let counted = Arc::clone(&delivered);
    spec.system_mut().spawn_anonymous(
      Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
        context.pipe_to_self(piped.clone(), |result| result.unwrap_or_default());
        let counted = Arc::clone(&counted);
        Behaviors::receive_message(move |_: u32| {
          counted.fetch_add(1, Ordering::SeqCst);
          Behaviors::same()
        })
      }),
      &Props::empty(),
    );
  }
  spec.system_mut().run_until_idle();

  for promise in &promises {
    promise.complete(Ok(1));
  }
  spec.system_mut().run_until_idle();
  assert_eq!(delivered.load(Ordering::SeqCst), ACTORS, "a result was lost to the poller's full mailbox");
  spec.terminate();
}

#[test]
fn an_abrupt_system_drop_releases_the_future_so_a_wake_under_the_sources_lock_drops_nothing() {
  let mut spec = FraktorSpec::new("PipeToSelfAbruptDrop");
  let source = Arc::new(LockedSource::default());
  let lock_was_free = Arc::new(Mutex::new(None));
  let future =
    Mutex::new(Some(ChecksTheLockOnDrop { source: Arc::clone(&source), lock_was_free: Arc::clone(&lock_was_free) }));
  spec.system_mut().spawn_anonymous(
    Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
      let future = future.lock().unwrap().take().expect("the actor starts once");
      context.pipe_to_self(future, |result| result.unwrap_or_default());
      Behaviors::receive_message(|_: u32| Behaviors::same())
    }),
    &Props::empty(),
  );
  spec.system_mut().run_until_idle();
  let kept = source.state.lock().unwrap().1.take().expect("the pending future registered its waker");
  drop(spec);

  let state = source.state.lock().unwrap();
  kept.wake();
  drop(state);
  assert_eq!(
    *lock_was_free.lock().unwrap(),
    Some(true),
    "the future was dropped while the source held its lock after an abrupt system drop"
  );
}

#[test]
fn a_wake_on_an_inline_dispatcher_does_not_poll_another_queued_future_on_the_waker_stack() {
  let inline: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor);
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(BootstrapSetup::new().with_default_execution_context(inline));
  let kit = ActorTestKit::with_setup("PipeToSelfInlineOtherQueued", setup);
  let shared_source = Arc::new(LockedSource::default());
  let other_source = Arc::new(LockedSource::default());
  let first = Arc::clone(&shared_source);
  let second = Arc::clone(&other_source);
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let piped_ref = piped_probe.actor_ref().clone();
  let probe: TestProbe<u32> = kit.create_test_probe();
  let reply = probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    context.pipe_to_self(Locked(Arc::clone(&first)), |result| result.unwrap_or_default());
    context.pipe_to_self(Locked(Arc::clone(&second)), |result| result.unwrap_or_default());
    piped_ref.tell("piped");
    let reply = reply.clone();
    Behaviors::receive_message(move |value: u32| {
      reply.tell(value);
      Behaviors::same()
    })
  }));
  piped_probe.expect_message("piped");
  // Hold `shared_source`'s lock while waking `shared_source` and then
  // `other_source`: on an inline dispatcher, waking `other_source` runs the
  // poller actor on this stack, where `shared_source`'s queued run must be
  // deferred instead of polled under `shared_source`'s lock.
  {
    let mut guard = shared_source.state.lock().unwrap();
    guard.0 = Some(11);
    if let Some(waker) = guard.1.take() {
      waker.wake();
    }
    let mut other = other_source.state.lock().unwrap();
    other.0 = Some(22);
    if let Some(waker) = other.1.take() {
      waker.wake();
    }
  }
  let mut got = [probe.receive_message(), probe.receive_message()];
  got.sort_unstable();
  assert_eq!(got, [11, 22]);
}

/// Wakes itself during its first poll and panics when dropped, so an unkept
/// pipe parks a run and then panics inside `handle.release()`.
struct SelfWakingPanickingDrop {
  waker: Arc<Mutex<Option<Waker>>>,
}

impl Future for SelfWakingPanickingDrop {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().unwrap().replace(context.waker().clone());
    drop(previous);
    context.waker().wake_by_ref();
    Poll::Pending
  }
}

impl Drop for SelfWakingPanickingDrop {
  fn drop(&mut self) {
    panic!("the unkept future panics when dropped");
  }
}

#[test]
fn a_panicking_drop_of_an_unkept_future_still_closes_the_parked_run() {
  let mut spec = FraktorSpec::new("PipeToSelfUnkeptPanicDrop");
  let waker = Arc::new(Mutex::new(None));
  let slot = Arc::clone(&waker);
  // Start the poller extension by piping once, then stop `/system/pipe-to-self`
  // so the next pipe is unkept.
  let actor = spec.system_mut().spawn_anonymous(
    Behaviors::receive(move |context: &mut dyn ActorContext<u32>, message: u32| {
      if message == 1 {
        context.pipe_to_self(ready(Ok::<u32, ()>(10)), |result| result.unwrap_or_default());
      } else if message == 2 {
        context.pipe_to_self(SelfWakingPanickingDrop { waker: Arc::clone(&slot) }, |result| result.unwrap_or_default());
      }
      Behaviors::same()
    }),
    &Props::empty(),
  );
  actor.tell(1);
  spec.system_mut().run_until_idle();
  let poller_path = actor.path().root().with_child("system").with_child("pipe-to-self");
  let poller = spec.system().resolve_actor_ref(&poller_path);
  spec.system_mut().stop(&poller);
  spec.system_mut().run_until_idle();

  // The unkept pipe parks a run and then panics inside `handle.release()`;
  // `parked.close()` must still run so no `ParkedRun -> PipedRun -> PipePoller`
  // cycle remains.
  actor.tell(2);
  spec.system_mut().run_until_idle();
  assert!(waker.lock().unwrap().take().is_some(), "the future ran its first poll");
  spec.terminate();
}

type PoolTask = Box<dyn FnOnce() + Send>;
type GatePair = (mpsc::Sender<()>, mpsc::Receiver<()>);

struct GateOwnerGuard {
  owners: Arc<Mutex<Vec<ThreadId>>>,
  id: ThreadId,
}

impl GateOwnerGuard {
  fn enter(owners: Arc<Mutex<Vec<ThreadId>>>) -> Self {
    let id = thread::current().id();
    owners.lock().unwrap().push(id);
    Self { owners, id }
  }
}

impl Drop for GateOwnerGuard {
  fn drop(&mut self) {
    self.owners.lock().unwrap_or_else(|err| err.into_inner()).retain(|owner| *owner != self.id);
  }
}

/// A fixed pool of worker threads, to verify that all its workers calling
/// `pipe_to_self` at once on a wait-capable host queue without blocking one
/// another (fix E, #150).
struct SmallFixedPool {
  tx: Mutex<mpsc::Sender<PoolTask>>,
  gate_owners: Arc<Mutex<Vec<ThreadId>>>,
  gate: Mutex<Option<GatePair>>,
  timeout: Duration,
}

impl SmallFixedPool {
  fn new(worker_count: usize, gate_owners: Arc<Mutex<Vec<ThreadId>>>, gate: GatePair, timeout: Duration) -> Arc<Self> {
    let (tx, rx) = mpsc::channel::<PoolTask>();
    let rx = Arc::new(Mutex::new(rx));
    for _ in 0..worker_count {
      let rx = Arc::clone(&rx);
      thread::spawn(move || loop {
        let Ok(task) = rx.lock().unwrap().recv() else { break };
        task();
      });
    }
    Arc::new(Self { tx: Mutex::new(tx), gate_owners, gate: Mutex::new(Some(gate)), timeout })
  }
}

impl TaskExecutor for SmallFixedPool {
  fn execute(&self, task: PoolTask) {
    let current = thread::current().id();
    let gate =
      if self.gate_owners.lock().unwrap().contains(&current) { self.gate.lock().unwrap().take() } else { None };
    if let Some((entered, release)) = gate {
      let _sent = entered.send(());
      release.recv_timeout(self.timeout).expect("poller creation gate was not released");
    }
    let _sent = self.tx.lock().unwrap().send(task);
  }
}

#[test]
fn all_workers_of_a_small_fixed_pool_calling_pipe_to_self_simultaneously_queue_without_blocking() {
  let timeout = TestKitSettings::new().dilated(Duration::from_secs(10));
  let gate_owners = Arc::new(Mutex::new(Vec::new()));
  let ((entered_tx, entered_rx), (release_tx, release_rx)) = (mpsc::channel(), mpsc::channel());
  let pool = SmallFixedPool::new(2, Arc::clone(&gate_owners), (entered_tx, release_rx), timeout);
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::clone(&pool) as Arc<dyn TaskExecutor>));
  let kit = ActorTestKit::with_setup("PipeToSelfSmallPool", setup);

  // The dispatcher can hand off the poller on the thread still inside tell,
  // bypassing the worker-only gate. Join both workers after both tells return.
  let barrier = Arc::new(Barrier::new(3));
  let (ready_tx, ready_rx) = mpsc::channel();
  let (returned_tx, returned_rx) = mpsc::channel::<u32>();
  let probe: TestProbe<u32> = kit.create_test_probe();
  let piped = [101_u32, 202].map(|id| {
    let (promise, barrier, reply) = (Promise::new(), Arc::clone(&barrier), probe.actor_ref().clone());
    let (owners, returned) = (Arc::clone(&gate_owners), returned_tx.clone());
    let ready = ready_tx.clone();
    let future = promise.clone();
    let actor = kit.spawn(Behaviors::receive(move |context: &mut dyn ActorContext<u32>, msg: u32| {
      if msg == 0 {
        let guard = GateOwnerGuard::enter(Arc::clone(&owners));
        ready.send(()).expect("test stopped before both workers started");
        barrier.wait();
        let future = future.clone();
        context.pipe_to_self(async move { Ok::<u32, ()>(future.await) }, move |result| result.unwrap_or_default() + id);
        drop(guard);
        let _sent = returned.send(id);
      } else {
        reply.tell(msg);
      }
      Behaviors::same()
    }));
    (actor, promise)
  });
  for (actor, _) in &piped {
    actor.tell(0);
  }

  for _ in &piped {
    ready_rx.recv_timeout(timeout).expect("worker did not reach the startup barrier");
  }
  barrier.wait();
  entered_rx.recv_timeout(timeout).expect("poller creation did not enter the gate");
  let non_blocking_id = returned_rx
    .recv_timeout(timeout)
    .expect("the other worker blocked instead of returning before poller creation completed");
  assert!(returned_rx.try_recv().is_err(), "only the non-creating worker should return while poller creation is gated");
  release_tx.send(()).expect("poller creation gate receiver dropped");
  let creator_id = returned_rx.recv_timeout(timeout).expect("creating worker did not return after gate release");
  assert_ne!(non_blocking_id, creator_id);

  for ((_, promise), value) in piped.into_iter().zip([1, 2]) {
    promise.complete(value);
  }

  let mut received = [probe.receive_message(), probe.receive_message()];
  received.sort_unstable();
  assert_eq!(received, [102, 204]);
}
