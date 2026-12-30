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
//! its executor (#101). A run that a close meets gives it up at its end (#2480),
//! and what comes after a run leaves no reference to the system behind.

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::string::String;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::pooled_ticket_test::{pooled_executor_with_clock, Counter, Handling, HeldPool};
use super::{ControlledClock, Executor, FunctionRef, Props, RestOnUnwind, SharedTables};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use crate::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use crate::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor, WeakScheduler,
};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext};
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::mailbox::{HandledRun, Mailbox, MailboxRun};
use crate::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, CustomQueue, MessageQueue, MessageQueueFactory, UnboundedQueue,
};
use crate::kernel::dispatch::pool::{
  DispatcherPool, ExecutorLink, LazyDispatcherExecutor, LazyDispatcherPrerequisites, SlotRunner,
};
use crate::kernel::dispatch::{MessageDispatcherInterceptor, RunLimits, Throughput};
use crate::kernel::executor::ActorCell;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{dilated, ChannelBoundary};

pub(super) const DRAIN_FAILURE: &str = "the queue fails to drain";
const CAPTURE_FAILURE: &str = "the capture fails to drop";
const UNREGISTER_FAILURE: &str = "the interceptor fails to unregister";
const SHUTDOWN_FAILURE: &str = "the scheduler fails to schedule shutdown";
const LOOK_FAILURE: &str = "the queue fails to look for messages";

/// An executor that runs nothing.
struct IdleExecutor;

impl DispatcherExecutor for IdleExecutor {
  fn execute(&self, _task: Runnable) -> Result<(), ExecutionFailure> {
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

  fn run_mailbox(&self, run: MailboxRun<ActorCell>) -> Option<HandledRun<ActorCell>> {
    drop(run);
    None
  }

  fn follow_up(&self, _again: Option<MailboxRun<ActorCell>>, _link: &ExecutorLink<ActorCell>) {
    panic!("no run is handled")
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

/// Makes a [`PanickingDrain`] for each mailbox.
pub(super) struct PanickingDrains;

impl MessageQueueFactory for PanickingDrains {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(PanickingDrain)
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

struct PanickingScheduler;

impl Scheduler for PanickingScheduler {
  fn schedule_once(
    &self,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    panic!("{SHUTDOWN_FAILURE}");
  }

  fn schedule_with_fixed_delay(
    &self,
    _: Duration,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    panic!("unexpected fixed-delay task during dispatcher shutdown")
  }

  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    panic!("unexpected fixed-rate task during dispatcher shutdown")
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

#[test]
fn a_panicking_detach_releases_the_custom_queue_and_the_pinned_slot() {
  let scheduler: Arc<dyn Scheduler> = Arc::new(PanickingScheduler);
  let dispatcher = LazyDispatcherExecutor::pinned(
    "close-unwind-pinned".into(),
    Arc::new(IdleExecutors),
    None,
    Duration::from_secs(1),
    LazyDispatcherPrerequisites {
      scheduler: WeakScheduler::custom(Arc::downgrade(&scheduler)),
      locks: &SpinLockFactory,
    },
  );
  let pool = DispatcherPool::with_dispatchers(vec![dispatcher], None, None, Box::new(|_| {}), &SpinLockFactory);
  let executor = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
  executor.install_pool(pool, Arc::new(Entrance { system: Arc::new(()) }));
  let make = |owner: &ActorRef| {
    let owner = owner.clone();
    let call = Arc::new(move |_| {
      let _keep = &owner;
    });
    Arc::new(CallingQueue { queue: UnboundedQueue::new(&SpinLockFactory), call }) as Arc<dyn MessageQueue>
  };
  let custom = Arc::new(CustomQueue::new(Box::new(make), None));
  let mailbox = mailbox_of(Arc::new(Arc::clone(&custom)), Arc::downgrade(&executor));
  let mailbox = Arc::new(mailbox.with_custom_queue(Some(custom)).with_pinned_slot(0));
  assert!(mailbox.make_queue(&actor_of(1, &mailbox)).is_ok());
  assert!(executor.link(&mailbox).is_some());
  let pool = executor.pool().expect("the pinned dispatcher pool");
  pool.park(0);
  let retained = Arc::downgrade(&mailbox);

  assert_eq!(panic_of(|| drop(mailbox.close())), SHUTDOWN_FAILURE);
  assert!(mailbox.is_closed());
  assert_eq!(mailbox.dispatcher().expect("the pinned dispatcher").inhabitants(), 0);
  drop(mailbox);
  assert!(retained.upgrade().is_none(), "the custom queue still keeps its owner and mailbox");
  assert!(!pool.has_executor(0), "the pool still keeps the pinned slot");
  assert!(!pool.has_parked(), "the pool still keeps a ticket for the closed mailbox");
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
    Self::with_clock(name, Arc::new(StoppedClock))
  }

  fn with_clock(name: &str, clock: Arc<dyn Clock>) -> Self {
    let pool = HeldPool::default();
    let boundary = Arc::new(ChannelBoundary::new());
    let executor = pooled_executor_with_clock(name, &boundary, &pool, Arc::new(SpinLockFactory), clock);
    let actors = (0..3).map(|_| executor.try_spawn_user(Props::empty(), None).expect("an actor")).collect();
    while pool.run_next() {}
    Self { pool, executor, actors }
  }

  /// Starts an actor of `props` and lets it have its first run, which puts the
  /// link back into its mailbox.
  fn start(&mut self, props: Props) -> Started {
    let actor = self.executor.try_spawn_user(props, None).expect("an actor");
    while self.pool.run_next() {}
    let mailbox = self.executor.mailbox_of(&actor).expect("the actor lives");
    let link = Arc::downgrade(&mailbox.link().expect("the first run has put the link back"));
    self.actors.push(actor.clone());
    Started { actor, mailbox, link }
  }

  /// The same with a queue that tells `call` of each [`Moment`].
  fn start_on(&mut self, call: impl Fn(Moment) + Send + Sync + 'static, props: Props) -> Started {
    let queues = CallingQueues(Arc::new(call));
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind("calling", MailboxKind::Custom(Arc::new(queues), MailboxSemantics::Unbounded));
    self.executor.set_dispatch_settings(settings);
    self.start(props.with_mailbox("calling"))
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

/// An actor that rests after its first run.
struct Started {
  actor: ActorRef,
  mailbox: Arc<Mailbox<ActorCell>>,
  /// The link that the first run has put back into the mailbox.
  link: Weak<ExecutorLink<ActorCell>>,
}

/// When a [`CallingQueue`] calls the test.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Moment {
  /// A run has found no message left.
  Empty,
  /// Somebody asks whether there are messages, as a run does once its mailbox is
  /// idle.
  Asked,
}

type Call = Arc<dyn Fn(Moment) + Send + Sync>;

/// A queue of the user that calls the test, as code from outside the kernel.
struct CallingQueue {
  queue: UnboundedQueue,
  call: Call,
}

impl MessageQueue for CallingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    let next = self.queue.dequeue();
    if next.is_none() {
      (self.call)(Moment::Empty);
    }
    next
  }

  fn has_messages(&self) -> bool {
    (self.call)(Moment::Asked);
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }
}

struct CallingQueues(Call);

impl MessageQueueFactory for CallingQueues {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(CallingQueue { queue: UnboundedQueue::new(locks), call: Arc::clone(&self.0) })
  }
}

pub(super) fn panic_on_empty(locks: &dyn LockFactory, cause: &'static str) -> Arc<dyn MessageQueue> {
  let call = Arc::new(move |moment| assert!(moment != Moment::Empty, "{cause}"));
  Arc::new(CallingQueue { queue: UnboundedQueue::new(locks), call })
}

/// How long a test waits for the other thread.
const PATIENCE: Duration = Duration::from_secs(20);

/// Stops in each message until the test lets it go on.
struct Stops {
  entered: Sender<()>,
  go_on: Arc<Mutex<Receiver<()>>>,
}

impl Actor for Stops {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.entered.send(()).expect("the test waits for the message");
    self.go_on.lock().unwrap().recv_timeout(dilated(PATIENCE)).expect("the test lets the actor go on");
    Ok(())
  }
}

/// A system on a pool with a thread that has stopped in the middle of a run.
struct StoppedRun {
  system: RunningSystem,
  mailbox: Arc<Mailbox<ActorCell>>,
  /// The link that the mailbox had before the run.
  link: Weak<ExecutorLink<ActorCell>>,
  go_on: Sender<()>,
  thread: JoinHandle<()>,
}

impl StoppedRun {
  fn new(name: &str) -> Self {
    let mut system = RunningSystem::new(name);
    let (entered, has_entered) = channel();
    let (go_on, may_go_on) = channel();
    let may_go_on = Arc::new(Mutex::new(may_go_on));
    let props = Props::new(move || Stops { entered: entered.clone(), go_on: Arc::clone(&may_go_on) });
    let Started { actor, mailbox, link } = system.start(props);
    actor.tell("message", actor.no_sender());
    let pool = system.pool.clone();
    let thread = thread::spawn(move || assert!(pool.run_next(), "the message hands the mailbox over"));
    has_entered.recv_timeout(dilated(PATIENCE)).expect("the actor gets the message");
    Self { system, mailbox, link, go_on, thread }
  }
}

fn end_of(thread: JoinHandle<()>, go_on: &Sender<()>) {
  go_on.send(()).expect("the actor waits");
  thread.join().expect("the run ends");
}

#[test]
fn a_run_takes_the_link_out_of_its_mailbox_and_puts_it_back() {
  let StoppedRun { system: _system, mailbox, link, go_on, thread } = StoppedRun::new("LinkInRun");
  assert!(mailbox.link().is_none(), "the thread has taken the link");
  assert_eq!(Weak::strong_count(&link), 1, "the thread makes no reference of its own");
  end_of(thread, &go_on);
  let kept = mailbox.link().expect("the link is back");
  assert!(Weak::ptr_eq(&Arc::downgrade(&kept), &link), "the next hand-over finds the same link");
  drop(kept);
  assert_eq!(Weak::strong_count(&link), 1, "a clone of the link leaked");
}

#[test]
fn a_close_in_the_middle_of_a_run_gives_the_link_up_when_the_run_ends() {
  let StoppedRun { system: _system, mailbox, link, go_on, thread } = StoppedRun::new("CloseInRun");
  drop(mailbox.close());
  assert_eq!(Weak::strong_count(&link), 1, "the thread still uses the link");
  end_of(thread, &go_on);
  assert!(mailbox.link().is_none(), "a closed mailbox does not take the link back");
  assert!(link.upgrade().is_none(), "the end of the run gives the link up");
}

#[test]
fn a_panicking_forced_end_in_the_middle_of_a_run_lets_the_system_go_with_the_run() {
  let StoppedRun { system, mailbox: _mailbox, link, go_on, thread } = StoppedRun::new("ForcedEndInRun");
  let RunningSystem { pool, executor, actors } = system;
  for _ in 0..2 {
    let capture = PanickingCapture;
    let registered = Executor::register_on_termination(&executor, move || drop(capture));
    assert!(registered.is_ok(), "the callback is registered");
  }
  assert_eq!(panic_of(|| executor.force_release()), CAPTURE_FAILURE);
  assert!(actors.iter().all(ActorRef::mailbox_is_closed), "each mailbox closes, or it keeps its link");
  let tables = executor.self_shared();
  drop(executor);
  pool.tasks.lock().unwrap().clear();
  assert!(tables.upgrade().is_some(), "the thread still uses the system");
  end_of(thread, &go_on);
  assert!(link.upgrade().is_none(), "the end of the run gives the link up");
  assert!(tables.upgrade().is_none(), "the end of the run lets the ended system go");
}

/// Arms the test's call with each message, so that it comes at the end of that run.
struct Arms(Arc<AtomicBool>);

impl Actor for Arms {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// A run asks the queue once more after it has made its mailbox idle
/// (`Mailbox.scala:262-272`). What escapes there reaches the thread of the
/// executor, which ends the system for it (`ActorSystem.scala:875-898`). The run
/// itself is over by then.
#[test]
fn a_queue_that_panics_after_a_run_ends_the_system() {
  let mut system = RunningSystem::new("QueueUnwindsAfterRun");
  let fails = Arc::new(AtomicBool::new(false));
  let armed = Arc::clone(&fails);
  let call = move |moment| {
    assert!(moment != Moment::Asked || !fails.swap(false, Ordering::SeqCst), "{LOOK_FAILURE}");
  };
  let Started { actor, mailbox, link } = system.start_on(call, Props::new(move || Arms(Arc::clone(&armed))));
  let RunningSystem { pool, executor, .. } = &system;
  actor.tell("message", actor.no_sender());

  let escaped = panic_of(|| {
    pool.run_next();
  });

  assert_eq!(escaped, LOOK_FAILURE);
  let kept = mailbox.link().expect("the run has put the link back before it asks the queue");
  assert!(Weak::ptr_eq(&Arc::downgrade(&kept), &link), "the mailbox has the same link");
  drop(kept);
  assert_eq!(Weak::strong_count(&link), 1, "a clone of the link leaked");
  while pool.run_next() {
    executor.run_until_idle();
  }
  assert!(executor.is_terminated(), "the panic ends the system");
  assert_eq!(executor.reservations.live(), 0, "the run has given its share up");
  assert!(link.upgrade().is_none(), "the closed mailbox keeps no link");
}

/// Counts its receive timeouts, and arms the test's call with each other message.
struct TimesOut {
  after: Duration,
  timeouts: Arc<AtomicUsize>,
  armed: Arc<AtomicBool>,
}

impl Actor for TimesOut {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(self.after));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      self.timeouts.fetch_add(1, Ordering::SeqCst);
    } else {
      self.armed.store(true, Ordering::SeqCst);
    }
    Ok(())
  }
}

/// A timer that comes due while the run ends is fired by the thread of that run,
/// which has a reference of its own to the system for it.
#[test]
fn a_receive_timeout_that_comes_due_at_the_end_of_a_run_fires_in_the_same_task() {
  const TIMEOUT: Duration = Duration::from_secs(1);
  let clock = Arc::new(ControlledClock(Mutex::new(Duration::from_secs(10))));
  let mut system = RunningSystem::with_clock("TimeoutAfterRun", Arc::clone(&clock) as Arc<dyn Clock>);
  let (timeouts, passes) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
  let (counted, armed) = (Arc::clone(&timeouts), Arc::clone(&passes));
  let call = move |moment| {
    if moment == Moment::Empty && passes.swap(false, Ordering::SeqCst) {
      *clock.0.lock().unwrap() += TIMEOUT * 2;
    }
  };
  let props =
    Props::new(move || TimesOut { after: TIMEOUT, timeouts: Arc::clone(&counted), armed: Arc::clone(&armed) });
  let Started { actor, mailbox: _mailbox, link } = system.start_on(call, props);
  let pool = &system.pool;
  actor.tell("message", actor.no_sender());

  assert!(pool.run_next(), "the message hands the mailbox over");

  assert_eq!((timeouts.load(Ordering::SeqCst), pool.held()), (0, 1), "the timeout hands the mailbox over again");
  assert_eq!(Weak::strong_count(&link), 1, "the thread has given its own reference up");
  assert!(pool.run_next(), "the timeout has a run of its own");
  assert_eq!((timeouts.load(Ordering::SeqCst), pool.held()), (1, 0));
  assert_eq!(Weak::strong_count(&link), 1, "a clone of the link leaked");
}

/// A slot keeps a ticket that its executor has refused twice. The end of a run is
/// a change of the system after which the ticket is handed over again.
#[test]
fn a_parked_ticket_is_handed_over_at_the_end_of_a_run() {
  let mut system = RunningSystem::new("ParkedAfterRun");
  let received = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&received);
  let Started { actor, mailbox: _mailbox, link } = system.start(Props::new(move || Counter(Arc::clone(&counted))));
  let RunningSystem { pool, executor, .. } = &system;
  pool.next.lock().unwrap().extend([Handling::Refuse, Handling::Refuse]);
  let listed = Envelope::new(actor.clone(), Message::new("listed"), actor.no_sender());
  let taken = executor.manual.follow_up(executor.manual.queue_envelope(listed));
  assert!(taken.is_ok(), "the list takes the envelope");
  assert_eq!((executor.manual.has_parked_tickets(), pool.held()), (true, 0), "the pool has refused the ticket twice");
  actor.tell("message", actor.no_sender());

  assert!(pool.run_next(), "the message hands the mailbox over");

  assert_eq!((received.load(Ordering::SeqCst), pool.held()), (1, 1), "the end of the run hands the ticket over");
  assert!(!executor.manual.has_parked_tickets());
  assert_eq!(Weak::strong_count(&link), 1, "the thread has given its own reference up");
  while pool.run_next() {}
  assert_eq!(received.load(Ordering::SeqCst), 2, "the ticket delivers the envelope");
}
