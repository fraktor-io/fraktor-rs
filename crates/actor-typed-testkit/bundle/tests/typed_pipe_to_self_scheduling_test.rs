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

//! Scheduling and lock-safety tests for `ActorContext::pipe_to_self` in a
//! running system (#2468, #2684).
//!
//! Each piped future runs as an independent `DetachedFuture` task on the
//! actor's own dispatcher. A wake never polls the future on the waker's stack
//! while the system has a detour, so a source holding its lock during `wake`
//! or `drop` is never deadlocked, a self-waking future leaves the actor free
//! to handle its other messages, a result completed after the actor stopped
//! goes to dead letters without running `map_result`, and a threadless system
//! releases waiting futures on drop.

use std::{
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex, Weak,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use crate::support::Promise;
use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_kernel::kernel::{
  actor::{
    dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout},
    scheduler::{InlineTaskExecutor, TaskExecutor},
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps,
  },
  dispatch::{DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef, adapter::classic::ClassicActorSystemOps, behavior::Behaviors, context::ActorContext,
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

/// A control message the squatter reports by its number.
struct Control(u8);

/// Takes the old poller's name `/system/pipe-to-self` and confirms it never
/// receives any poll traffic now that `/system/pipe-to-self` is gone.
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
fn an_actor_named_pipe_to_self_under_system_never_gets_a_poll() {
  let kit = ActorTestKit::new("PipeToSelfScheduling");
  let reports: TestProbe<String> = kit.create_test_probe();
  let reporting = reports.actor_ref().clone();
  let squatter = kit
    .system()
    .classic()
    .downgrade()
    .system_actor_of(ClassicProps::new(move || Squatter { reports: reporting.clone() }), "pipe-to-self")
    .expect("the name is free because pipe_to_self has no system actor");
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

  promise.complete(Ok(9));
  squatter.tell(Control(2), squatter.no_sender());
  reports.expect_message("control-2".to_owned());
  probe.expect_message(9);
  probe.expect_no_message();
  squatter.tell(Control(3), squatter.no_sender());
  reports.expect_message("control-3".to_owned());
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
  let deadline = Instant::now() + TestKitSettings::new().dilated(Duration::from_secs(3));
  while delivered.load(Ordering::SeqCst) < ACTORS && Instant::now() < deadline {
    spec.system_mut().run_until_idle();
    thread::yield_now();
  }
  assert_eq!(delivered.load(Ordering::SeqCst), ACTORS, "a result was lost under a bounded default mailbox");
  spec.terminate();
}

/// A system without any dispatcher threads releases waiting piped futures on
/// abrupt drop, so a later wake under the source's lock drops nothing.
#[test]
fn an_abrupt_drop_of_a_threadless_system_releases_the_future_so_a_wake_under_lock_drops_nothing() {
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let inline: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor);
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(BootstrapSetup::new().with_default_execution_context(inline))
    .with_setup(settings);
  let mut spec = FraktorSpec::with_setup("PipeToSelfAbruptDrop", setup);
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
    "the future was dropped while the source held its lock after an abrupt threadless system drop"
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
