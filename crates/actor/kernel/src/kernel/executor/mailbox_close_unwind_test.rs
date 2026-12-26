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

//! A mailbox whose close unwinds out of the user's code still leaves its
//! dispatcher, as the `finally` of `MessageDispatcher.detach` does
//! (`AbstractDispatcher.scala:201-206`), and gives up the system it kept with
//! its executor (#101).

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::string::String;

use fraktor_actor_port::{Clock, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};

use super::pooled_ticket_test::{pooled_executor_with_clock, HeldPool};
use super::{Executor, FunctionRef, Props, RestOnUnwind, SharedTables};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::WeakScheduler;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxRun};
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue};
use crate::kernel::dispatch::pool::{
  DispatcherPool, ExecutorLink, LazyDispatcherExecutor, LazyDispatcherPrerequisites, SlotRunner,
};
use crate::kernel::dispatch::{MessageDispatcherInterceptor, RunLimits, Throughput};
use crate::kernel::executor::ActorCell;
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::ChannelBoundary;

const DRAIN_FAILURE: &str = "the queue fails to drain";
const CAPTURE_FAILURE: &str = "the capture fails to drop";
const UNREGISTER_FAILURE: &str = "the interceptor fails to unregister";

/// An executor that runs nothing.
struct IdleExecutor;

impl DispatcherExecutor for IdleExecutor {
  fn execute(&self, _task: Runnable) -> Result<(), RejectedExecution> {
    Ok(())
  }

  fn shutdown(&self) {}
}

struct IdleExecutors;

impl DispatcherExecutorFactory for IdleExecutors {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(IdleExecutor)
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(IdleExecutor)
  }
}

/// The way into a system that `system` stands for, which a link holds.
struct Entrance {
  system: Arc<()>,
}

impl SlotRunner<ActorCell> for Entrance {
  fn run_ticket(&self, _slot: usize) {}

  fn run_mailbox(&self, run: MailboxRun<ActorCell>, _link: &ExecutorLink<ActorCell>) {
    drop(run);
  }

  fn hold(&self) -> Option<Arc<dyn SlotRunner<ActorCell>>> {
    Some(Arc::new(Self { system: Arc::clone(&self.system) }))
  }
}

struct PanickingUnregister;

impl MessageDispatcherInterceptor for PanickingUnregister {
  fn unregister(&self, _actor: &ActorRef) {
    panic!("{UNREGISTER_FAILURE}");
  }
}

struct QuietInterceptor;

impl MessageDispatcherInterceptor for QuietInterceptor {}

/// A queue of the user whose drain, the first step of the user's code in a
/// close, panics.
struct PanickingDrain;

impl MessageQueue for PanickingDrain {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    Err(envelope.into_envelope())
  }

  fn dequeue(&self) -> Option<Envelope> {
    None
  }

  fn has_messages(&self) -> bool {
    false
  }

  fn number_of_messages(&self) -> usize {
    0
  }

  fn drain(&self) -> Vec<Envelope> {
    panic!("{DRAIN_FAILURE}");
  }
}

/// A mailbox that has been handed over once, on a pool of one dispatcher.
struct Linked {
  system: Arc<()>,
  /// The references to `system` without the one of the link.
  unlinked: usize,
  mailbox: Arc<Mailbox<ActorCell>>,
  _actor: ActorRef,
  executor: Arc<ManualExecutor<ActorCell>>,
  _interceptor: Arc<dyn MessageDispatcherInterceptor>,
}

impl Linked {
  fn new(queue: Arc<dyn MessageQueue>, interceptor: Arc<dyn MessageDispatcherInterceptor>) -> Self {
    let dispatcher = LazyDispatcherExecutor::intercepted(
      "close-unwind-dispatcher".into(),
      Arc::new(IdleExecutors),
      Duration::from_secs(1),
      LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
      Some(Arc::clone(&interceptor)),
    );
    let pool = DispatcherPool::with_dispatchers(vec![dispatcher], None, None, Box::new(|_| {}), &SpinLockFactory);
    let executor = Arc::new(ManualExecutor::<ActorCell>::new(0, None, &SpinLockFactory));
    let system = Arc::new(());
    executor.install_pool(pool, Arc::new(Entrance { system: Arc::clone(&system) }));
    let mailbox = Arc::new(mailbox_of(queue, Arc::downgrade(&executor)).with_pool_slot(Some(0)));
    let actor = actor_of(1, &mailbox);
    mailbox.attach_observer(&actor);
    mailbox.observer.notify_registered();
    let unlinked = Arc::strong_count(&system);
    assert!(executor.link(&mailbox).is_some(), "the first hand-over links the mailbox");
    assert_eq!(Arc::strong_count(&system), unlinked + 1, "the link holds the system");
    Self { system, unlinked, mailbox, _actor: actor, executor, _interceptor: interceptor }
  }

  /// Closes the mailbox, whose user code panics with `failure`, and looks at
  /// what the retained mailbox still holds.
  fn assert_gives_the_system_up(&self, failure: &str) {
    assert_eq!(panic_of(|| drop(self.mailbox.close())), failure);
    assert!(self.mailbox.is_closed());
    assert_eq!(Arc::strong_count(&self.system), self.unlinked, "a closed mailbox must not hold the system");
    let dispatcher = self.executor.pool().and_then(|pool| pool.dispatcher(0)).expect("the dispatcher of the pool");
    assert_eq!(dispatcher.inhabitants(), 0, "a closed mailbox must not keep its executor in use");
  }
}

fn mailbox_of(queue: Arc<dyn MessageQueue>, executor: Weak<ManualExecutor<ActorCell>>) -> Mailbox<ActorCell> {
  Mailbox::for_actor(queue, RunLimits::new(Throughput::new(5)), executor, Arc::new(|_| {}))
}

fn actor_of(id: u64, mailbox: &Arc<Mailbox<ActorCell>>) -> ActorRef {
  let path = ActorPath::from_string("pekko://CloseUnwind").expect("a valid path");
  ActorRef::for_mailbox(id, path, Arc::clone(mailbox))
}

/// Returns the text `step` panics with.
fn panic_of(step: impl FnOnce()) -> String {
  let payload = catch_unwind(AssertUnwindSafe(step)).expect_err("the panic of the user's code goes on to the caller");
  *payload.downcast::<String>().expect("a formatted message")
}

#[test]
fn a_panicking_unregister_does_not_keep_the_system_in_a_closed_mailbox() {
  let linked = Linked::new(Arc::new(UnboundedQueue::new(&SpinLockFactory)), Arc::new(PanickingUnregister));
  linked.assert_gives_the_system_up(UNREGISTER_FAILURE);
}

#[test]
fn a_panicking_queue_does_not_keep_the_system_in_a_closed_mailbox() {
  let linked = Linked::new(Arc::new(PanickingDrain), Arc::new(QuietInterceptor));
  linked.assert_gives_the_system_up(DRAIN_FAILURE);
}

#[test]
fn the_end_of_the_system_closes_the_mailboxes_after_one_that_panics() {
  let mailboxes: Vec<_> = (0..3).map(|_| Arc::new(mailbox_of(Arc::new(PanickingDrain), Weak::new()))).collect();
  let actors: Vec<_> = (1..).zip(&mailboxes).map(|(id, mailbox)| actor_of(id, mailbox)).collect();
  let failure = panic_of(|| drop(SharedTables::close_actor_mailboxes_for_stop_all(RestOnUnwind::mailboxes(&actors))));
  assert_eq!(failure, DRAIN_FAILURE);
  assert!(mailboxes.iter().all(|mailbox| mailbox.is_closed()), "each mailbox closes, or it keeps its link");
}

/// What a function of the user captures, whose drop panics.
struct PanickingCapture;

impl Drop for PanickingCapture {
  fn drop(&mut self) {
    panic!("{CAPTURE_FAILURE}");
  }
}

struct StoppedClock;

impl Clock for StoppedClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(10)
  }
}

/// A system on a pool with actors whose mailboxes are linked to its executor.
struct RunningSystem {
  pool: HeldPool,
  executor: Arc<Executor>,
  actors: Vec<ActorRef>,
}

impl RunningSystem {
  fn new(name: &str) -> Self {
    let pool = HeldPool::default();
    let boundary = Arc::new(ChannelBoundary::new());
    let executor =
      pooled_executor_with_clock(name, &boundary, &pool, Arc::new(SpinLockFactory), Arc::new(StoppedClock));
    let actors = (0..3).map(|_| executor.try_spawn_user(Props::empty(), None).expect("an actor")).collect();
    while pool.run_next() {}
    Self { pool, executor, actors }
  }

  /// Forces the end, which panics with the user's code, and looks at what the
  /// actors, whose references are retained, still hold.
  fn assert_is_released(self) {
    let Self { pool, executor, actors } = self;
    assert_eq!(panic_of(|| executor.force_release()), CAPTURE_FAILURE);
    assert!(actors.iter().all(ActorRef::mailbox_is_closed), "each mailbox closes, or it keeps its link");
    let tables = executor.self_shared();
    drop(executor);
    pool.tasks.lock().unwrap().clear();
    assert!(tables.upgrade().is_none(), "a retained actor must not hold the ended system");
  }
}

#[test]
fn a_panicking_function_reference_does_not_keep_the_mailboxes_open_at_a_forced_end() {
  let system = RunningSystem::new("FunctionCloseUnwind");
  let (capture, released) = (PanickingCapture, Arc::new(()));
  let (retained, still_retained) = (Arc::clone(&released), Arc::downgrade(&released));
  drop(released);
  let parent = &system.actors[0];
  let _panicking = system.executor.add_function_ref(parent, move |_, _| {
    let _capture = &capture;
  });
  let _quiet = system.executor.add_function_ref(parent, move |_, _| {
    let _retained = &retained;
  });
  system.assert_is_released();
  assert!(still_retained.upgrade().is_none(), "the function reference after the one that panics closes too");
}

#[test]
fn a_panicking_reply_deadline_does_not_keep_the_mailboxes_open_at_a_forced_end() {
  let system = RunningSystem::new("DeadlineUnwind");
  let capture = PanickingCapture;
  let armed = system.executor.arm_scatter_gather_timeout(Duration::from_secs(5), Box::new(move || drop(capture)));
  assert!(armed.is_ok(), "the deadline is armed");
  system.assert_is_released();
}

#[test]
fn a_panicking_termination_callback_does_not_keep_the_mailboxes_open_at_a_forced_end() {
  let system = RunningSystem::new("CallbackDropUnwind");
  for _ in 0..2 {
    let capture = PanickingCapture;
    let registered = Executor::register_on_termination(&system.executor, move || drop(capture));
    assert!(registered.is_ok(), "the callback is registered");
  }
  system.assert_is_released();
}

#[test]
fn a_panicking_function_reference_does_not_keep_its_watches_at_a_forced_end() {
  let system = RunningSystem::new("FunctionWatchUnwind");
  let home = RunningSystem::new("FunctionWatchUnwindTarget");
  let target = home.executor.function_ref("target", |_, _| {});
  let parent = &system.actors[0];
  let capture = PanickingCapture;
  let panicking = system.executor.add_function_ref(parent, move |_, _| {
    let _capture = &capture;
  });
  let quiet = system.executor.add_function_ref(parent, |_, _| {});
  let is_watched_by = |watcher: &FunctionRef| {
    let state = target.function_ref_state().expect("the state of a function reference");
    state.is_watched_by(&watcher.as_actor_ref())
  };
  for watcher in [&panicking, &quiet] {
    drop(system.executor.function_ref_watch(watcher, &target));
    assert!(is_watched_by(watcher), "the target lists the reference that watches it");
  }
  system.assert_is_released();
  assert!(!is_watched_by(&panicking), "the reference that panics lets its target go");
  assert!(!is_watched_by(&quiet), "the reference after it lets its target go");
}
