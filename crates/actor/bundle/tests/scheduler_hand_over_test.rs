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

//! What the scheduler's own thread leaves to a dispatcher (#2493).
//!
//! In Pekko v2.0.0 the timer thread only calls `executionContext.execute`
//! (`actor/LightArrayRevolverScheduler.scala:403-414`). The send of a receive
//! timeout runs on the dispatcher of its actor
//! (`actor/dungeon/ReceiveTimeout.scala:74-78`), so the code of a mailbox, and
//! the wait of a sender for room in it (`dispatch/Mailbox.scala:584-592`), run
//! there. The cases are not counted in the ledger.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics, PushTimeout,
};
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FsmView};
use fraktor_actor_kernel::kernel::actor::logging::Error as LogError;
use fraktor_actor_kernel::kernel::actor::receive_timeout::{
  NotInfluenceReceiveTimeout, ReceiveTimeout, ReceiveTimeoutSetting,
};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, UnboundedQueue,
};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const DELAY: Duration = Duration::from_millis(200);
const LIMIT: Duration = Duration::from_secs(3);
const MAILBOX: &str = "watched-mailbox";
const POOL: &str = "pool-dispatcher";

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

fn wait<T>(received: &Receiver<T>) -> T {
  received.recv_timeout(dilated(LIMIT)).expect("the answer arrives")
}

fn two_threads() -> ForkJoinExecutorFactory {
  ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads"))
}

/// Creates a system whose actors run on two threads and which nobody drives.
fn system(name: &str, settings: DispatchSettings) -> ActorSystem {
  system_with(name, settings, Dispatchers::with_defaults())
}

fn system_with(name: &str, settings: DispatchSettings, dispatchers: Dispatchers) -> ActorSystem {
  system_on(DEFAULT_DISPATCHER_ID, name, settings, dispatchers)
}

/// Creates a system in which the two threads run the actors of `dispatcher`.
fn system_on(dispatcher: &str, name: &str, settings: DispatchSettings, dispatchers: Dispatchers) -> ActorSystem {
  let dispatchers = dispatchers.with_executor(dispatcher, Arc::new(two_threads()), Throughput::new(5));
  let setup =
    ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers).with_setup(settings);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Runs `body` on the scheduler's own thread after `delay`.
fn on_the_schedulers_thread(system: &ActorSystem, delay: Duration, body: impl Fn() + Send + Sync + 'static) {
  let task = Arc::new(FnSchedulerTask::new(body));
  drop(system.scheduler().schedule_once(delay, task, Arc::new(InlineTaskExecutor::new())).expect("the scheduler runs"));
}

/// Sends `message` to `actor` after `delay`, as a user schedules a message.
fn send_later(system: &ActorSystem, delay: Duration, actor: &ActorRef) {
  let (actor, sender) = (actor.clone(), system.dead_letters());
  let task = Arc::new(FnSchedulerTask::new(move || actor.tell(Late, sender.clone())));
  drop(system.scheduler().schedule_once(delay, task, system.default_task_executor()).expect("the scheduler runs"));
}

/// A message that the scheduler sends.
struct Late;

/// Reports the thread that puts a message in the mailbox. The test sends none
/// of its own, so the message is the one of the scheduler.
struct WatchedQueue {
  queue: UnboundedQueue,
  senders: Sender<ThreadId>,
}

impl MessageQueue for WatchedQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.senders.send(thread::current().id()).unwrap_or(());
    ClassifiedEnvelope::new(envelope, MessagePriority::new(0))
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }
}

struct WatchedQueues(Mutex<Sender<ThreadId>>);

impl MessageQueueFactory for WatchedQueues {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let senders = self.0.lock().expect("lock the channel").clone();
    Arc::new(WatchedQueue { queue: UnboundedQueue::new(locks), senders })
  }
}

/// Keeps the thread it runs on until the test releases it, and leaves the
/// receive timeout as it is.
struct Hold;

/// Takes a place in a mailbox, and leaves the receive timeout as it is.
struct Filler;

impl NotInfluenceReceiveTimeout for Hold {}
impl NotInfluenceReceiveTimeout for Filler {}

/// What a [`Holder`] reports.
#[derive(Debug, PartialEq)]
enum Report {
  Holds,
  /// Whether it was released before it gave up.
  Released(bool),
  Got(&'static str),
}

struct Holder {
  timeout: ReceiveTimeoutSetting,
  released: Arc<Mutex<Receiver<()>>>,
  reports: Sender<Report>,
}

impl Actor for Holder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(self.timeout);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let report = if message.is::<Hold>() {
      self.reports.send(Report::Holds).unwrap_or(());
      let released = self.released.lock().expect("lock the channel").recv_timeout(dilated(LIMIT / 2));
      Report::Released(released.is_ok())
    } else if message.is::<ReceiveTimeout>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      Report::Got("timeout")
    } else if message.is::<Late>() {
      Report::Got("late")
    } else {
      return Ok(());
    };
    self.reports.send(report).unwrap_or(());
    Ok(())
  }
}

fn holder(timeout: ReceiveTimeoutSetting) -> (Props, Sender<()>, Receiver<Report>) {
  let ((release, released), (reports, reported)) = (channel(), channel());
  let released = Arc::new(Mutex::new(released));
  let props = Props::new(move || Holder { timeout, released: Arc::clone(&released), reports: reports.clone() });
  (props.with_mailbox(MAILBOX), release, reported)
}

/// A system whose [`MAILBOX`] has room for one message and lets a sender wait
/// for `push_timeout`.
fn bounded_system(name: &str, push_timeout: Duration) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  let push_timeout = PushTimeout::from_duration(dilated(push_timeout));
  settings.define_mailbox(MAILBOX, MailboxDefinition::bounded(1, 0).with_push_timeout(push_timeout));
  let system = system(name, settings);
  system.register_not_influence_receive_timeout::<Hold>();
  system.register_not_influence_receive_timeout::<Filler>();
  system
}

/// Holds `actor` in its handler with a full mailbox.
fn fill(system: &ActorSystem, actor: &ActorRef, reported: &Receiver<Report>) {
  actor.tell(Hold, system.dead_letters());
  assert_eq!(wait(reported), Report::Holds);
  actor.tell(Filler, system.dead_letters());
}

const FINITE: ReceiveTimeoutSetting = ReceiveTimeoutSetting::Finite(DELAY);

/// Creates a system whose [`MAILBOX`] reports the thread of each sender. Returns
/// it with these reports and the scheduler's own thread.
fn watched_system(dispatcher: &str) -> (ActorSystem, Receiver<ThreadId>, ThreadId) {
  let (senders, sent_on) = channel();
  let mut settings = DispatchSettings::new();
  let queues = Arc::new(WatchedQueues(Mutex::new(senders)));
  settings.set_mailbox_kind(MAILBOX, MailboxKind::Custom(queues, MailboxSemantics::Unbounded));
  let system = system_on(dispatcher, "SchedulerHandOverThread", settings, Dispatchers::with_defaults());
  let (answer, answered) = channel();
  on_the_schedulers_thread(&system, Duration::from_millis(10), move || {
    answer.send(thread::current().id()).unwrap_or(());
  });
  let timer_thread = wait(&answered);
  (system, sent_on, timer_thread)
}

/// The default dispatcher of the last case has no threads, so the test drives
/// its actors, but nobody drives the scheduler.
#[test]
fn the_schedulers_thread_does_not_put_a_message_in_a_mailbox() {
  for (by_timeout, dispatcher) in [(true, DEFAULT_DISPATCHER_ID), (false, DEFAULT_DISPATCHER_ID), (false, POOL)] {
    let (mut system, sent_on, timer_thread) = watched_system(dispatcher);
    let (props, _release, reported) = holder(if by_timeout { FINITE } else { ReceiveTimeoutSetting::Undefined });
    let actor = system.actor_of(props.with_dispatcher(dispatcher));
    if dispatcher == POOL {
      // The parent of the actor starts it on the default dispatcher.
      system.run_until_idle();
    }
    if !by_timeout {
      send_later(&system, DELAY, &actor);
    }

    assert_eq!(wait(&reported), Report::Got(if by_timeout { "timeout" } else { "late" }));
    assert_ne!(wait(&sent_on), timer_thread, "by a receive timeout: {by_timeout}, on {dispatcher}");
  }
}

/// Has the scheduler send it one message: the one of a named timer, or else its
/// state timeout.
fn machine(context: &mut ActorContext<'_>, named: bool) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  let function = |_: &mut ActorContext<'_>, _: &FsmView<u8>, _: &Message, _: &()| Ok(Some(FsmState::stay()));
  fsm.when_with_state_timeout(0, (!named).then_some(DELAY), function);
  if named {
    fsm.start_single_timer("late", Message::new(Late), DELAY).expect("the scheduler takes the timer");
  }
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

/// A machine has its timers and its state timeout sent on the dispatcher of its
/// actor (`actor/FSM.scala:138-150, 901-904`).
#[test]
fn the_schedulers_thread_does_not_put_the_message_of_a_machine_in_a_mailbox() {
  for (named, dispatcher) in
    [(true, DEFAULT_DISPATCHER_ID), (true, POOL), (false, DEFAULT_DISPATCHER_ID), (false, POOL)]
  {
    let (mut system, sent_on, timer_thread) = watched_system(dispatcher);
    let props =
      Props::with_context(move |context| machine(context, named)).with_mailbox(MAILBOX).with_dispatcher(dispatcher);
    let _machine = system.actor_of(props);
    if dispatcher == POOL {
      // The parent of the machine starts it on the default dispatcher.
      system.run_until_idle();
    }

    assert_ne!(wait(&sent_on), timer_thread, "of a named timer: {named}, on {dispatcher}");
  }
}

/// Pekko's timer thread alone takes tasks out of the wheel
/// (`actor/LightArrayRevolverScheduler.scala:267, 331-369`). The scheduler's own
/// thread is held in a task here before the send is booked. A drive leaves the
/// send to that thread, however late it is (#3044).
#[test]
fn a_drive_by_hand_leaves_a_due_task_to_the_schedulers_thread() {
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(MAILBOX, MailboxKind::Unbounded);
  let mut system = system_on(POOL, "SchedulerHandOverDrive", settings, Dispatchers::with_defaults());
  let (props, _release, reported) = holder(ReceiveTimeoutSetting::Undefined);
  let actor = system.actor_of(props);
  system.run_until_idle();
  let ((hold, held), (release, released)) = (channel(), channel::<()>());
  let released = Mutex::new(released);
  on_the_schedulers_thread(&system, Duration::from_millis(10), move || {
    hold.send(()).unwrap_or(());
    let _ended = released.lock().expect("lock the channel").recv_timeout(dilated(LIMIT * 2));
  });
  wait(&held);
  let (runs, ran) = channel();
  let sender = system.dead_letters();
  let task = Arc::new(FnSchedulerTask::new(move || {
    actor.tell(Late, sender.clone());
    runs.send(thread::current().id()).unwrap_or(());
  }));
  let booked = system.scheduler().schedule_once(DELAY, task, system.default_task_executor());
  drop(booked.expect("the scheduler runs"));

  thread::sleep(DELAY + dilated(Duration::from_millis(50)));
  system.run_until_idle();
  system.run_one();
  assert!(ran.try_recv().is_err(), "a drive took the task out");

  drop(release);
  assert_ne!(wait(&ran), thread::current().id());
  system.run_until_idle();
  assert_eq!(wait(&reported), Report::Got("late"));
}

/// The task that makes room in the mailbox is due after the message, so it
/// comes too late when the scheduler's thread waits for that room itself.
#[test]
fn a_full_mailbox_does_not_hold_up_another_task_of_the_scheduler() {
  for by_timeout in [true, false] {
    let mut system = bounded_system("SchedulerHandOverFull", LIMIT * 2);
    let (props, release, reported) = holder(if by_timeout { FINITE } else { ReceiveTimeoutSetting::Undefined });
    let actor = system.actor_of(props);
    fill(&system, &actor, &reported);
    if !by_timeout {
      send_later(&system, DELAY, &actor);
    }
    on_the_schedulers_thread(&system, DELAY * 2, move || release.send(()).unwrap_or(()));

    assert_eq!(wait(&reported), Report::Released(true), "by a receive timeout: {by_timeout}");
    assert_eq!(wait(&reported), Report::Got(if by_timeout { "timeout" } else { "late" }));
  }
}

/// Releases a [`Holder`] once a receive timeout is among the dead letters.
struct DeadTimeouts(Sender<()>);

impl Actor for DeadTimeouts {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<DeadLetter>().is_some_and(|dead| dead.message().is::<ReceiveTimeout>()) {
      self.0.send(()).unwrap_or(());
    }
    Ok(())
  }
}

#[test]
fn a_receive_timeout_that_finds_no_room_goes_to_dead_letters() {
  let mut system = bounded_system("SchedulerHandOverDead", DELAY / 2);
  let (props, release, reported) = holder(FINITE);
  let listener = system.actor_of(Props::new(move || DeadTimeouts(release.clone())));
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  let actor = system.actor_of(props);
  fill(&system, &actor, &reported);

  assert_eq!(wait(&reported), Report::Released(true));
}

const CLOSING: &str = "closing-dispatcher";

/// Threads that refuse every task once the flag is set.
struct Closing {
  threads: Box<dyn DispatcherExecutor>,
  closed: Arc<AtomicBool>,
}

impl DispatcherExecutor for Closing {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.closed.load(Ordering::SeqCst) {
      return Err(RejectedExecution::new(task).into());
    }
    self.threads.execute(task)
  }

  fn shutdown(&self) {
    self.threads.shutdown();
  }
}

struct ClosingFactory(Arc<AtomicBool>);

impl DispatcherExecutorFactory for ClosingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Closing { threads: two_threads().create(name), closed: Arc::clone(&self.0) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Pekko's timer thread reports the refusal to the dispatcher and goes on
/// (`actor/LightArrayRevolverScheduler.scala:403-414`).
#[test]
fn a_dispatcher_that_refuses_a_receive_timeout_does_not_stop_the_scheduler() {
  let closed = Arc::new(AtomicBool::new(false));
  let factory = Arc::new(ClosingFactory(Arc::clone(&closed)));
  let dispatchers = Dispatchers::with_defaults().with_executor(CLOSING, factory, Throughput::new(5));
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(MAILBOX, MailboxKind::Unbounded);
  let mut system = system_with("SchedulerHandOverRefused", settings, dispatchers);
  let (props, release, refused) = holder(ReceiveTimeoutSetting::Finite(dilated(DELAY * 4)));
  let actor = system.actor_of(props.with_dispatcher(CLOSING));
  release.send(()).expect("the actor holds the receiver");
  actor.tell(Hold, system.dead_letters());
  assert_eq!((wait(&refused), wait(&refused)), (Report::Holds, Report::Released(true)));
  closed.store(true, Ordering::SeqCst);

  let (props, _release, reported) = holder(ReceiveTimeoutSetting::Finite(dilated(DELAY * 6)));
  let _actor = system.actor_of(props);

  assert_eq!(wait(&reported), Report::Got("timeout"));
  assert!(refused.try_recv().is_err());
  // The end of the system waits for each of its actors.
  closed.store(false, Ordering::SeqCst);
}

/// Regression test for #2396: a slow task scheduled with `default_task_executor()`
/// runs on a default dispatcher thread and does not delay a second due task.
#[test]
fn default_task_executor_runs_second_task_without_waiting_for_slow_first_task() {
  let system = system("SchedulerDefaultExecutorNoDelay", DispatchSettings::new());
  let (timer_tx, timer_rx) = channel();
  on_the_schedulers_thread(&system, Duration::from_millis(5), move || {
    timer_tx.send(thread::current().id()).unwrap_or(());
  });
  let timer_thread = wait(&timer_rx);

  let ((slow_started_tx, slow_started_rx), (release_tx, release_rx)) = (channel(), channel::<()>());
  let release_rx = Mutex::new(release_rx);
  let slow_task = Arc::new(FnSchedulerTask::new(move || {
    slow_started_tx.send(thread::current().id()).unwrap_or(());
    let _ended = release_rx.lock().expect("lock release").recv_timeout(dilated(LIMIT));
  }));
  drop(
    system
      .scheduler()
      .schedule_once(Duration::from_millis(50), slow_task, system.default_task_executor())
      .expect("schedule slow task"),
  );

  let (fast_tx, fast_rx) = channel();
  let fast_task = Arc::new(FnSchedulerTask::new(move || {
    fast_tx.send(thread::current().id()).unwrap_or(());
  }));
  drop(
    system
      .scheduler()
      .schedule_once(Duration::from_millis(200), fast_task, system.default_task_executor())
      .expect("schedule fast task"),
  );

  let slow_thread = wait(&slow_started_rx);
  let fast_thread = wait(&fast_rx);
  release_tx.send(()).unwrap_or(());

  assert_ne!(slow_thread, timer_thread, "slow task must run on default dispatcher, not timer thread");
  assert_ne!(fast_thread, timer_thread, "fast task must run on default dispatcher, not timer thread");
}

struct ErrorCollector(Sender<String>);

impl Actor for ErrorCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(err) = message.downcast_ref::<LogError>() {
      let cause = err.cause_message().unwrap_or("").to_string();
      drop(self.0.send(cause));
    }
    Ok(())
  }
}

/// Regression test for #2396: a panicking task scheduled with `default_task_executor()`
/// logs exactly one `Error` with the cause of that panic.
#[test]
fn default_task_executor_logs_one_error_with_cause_on_panic() {
  let mut system = system("SchedulerDefaultExecutorPanic", DispatchSettings::new());
  let (tx, rx) = channel();
  let collector = system.actor_of(Props::new(move || ErrorCollector(tx.clone())));
  system.event_stream().subscribe(Some(collector), EventClass::of::<LogError>());

  let task = Arc::new(FnSchedulerTask::new(|| {
    panic!("scheduled task failure #2396");
  }));
  drop(
    system
      .scheduler()
      .schedule_once(Duration::from_millis(20), task, system.default_task_executor())
      .expect("schedule panicking task"),
  );

  let first = wait(&rx);
  assert_eq!(first, "scheduled task failure #2396");
  assert!(
    rx.recv_timeout(dilated(Duration::from_millis(150))).is_err(),
    "expected exactly one Error log event for a panicking scheduled task"
  );
}

struct DummyCancellable;

impl Cancellable for DummyCancellable {
  fn cancel(&self) -> bool {
    false
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

struct SharedThreadedScheduler {
  tick_thread: Arc<Mutex<Option<ThreadId>>>,
}

impl SharedThreadedScheduler {
  fn new() -> Self {
    Self { tick_thread: Arc::new(Mutex::new(None)) }
  }
}

impl Scheduler for SharedThreadedScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let tick_thread = Arc::clone(&self.tick_thread);
    thread::spawn(move || {
      // The limit of a logger's start must not pass at once.
      thread::sleep(delay);
      *tick_thread.lock().expect("lock tick_thread") = Some(thread::current().id());
      executor.execute(Box::new(move || task.run())).expect("the executor takes the task");
      *tick_thread.lock().expect("lock tick_thread") = None;
    });
    Ok(Arc::new(DummyCancellable))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn is_ticking_here(&self) -> bool {
    *self.tick_thread.lock().expect("lock tick_thread") == Some(thread::current().id())
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

/// Regression test for #2632: when the default dispatcher has no thread pool
/// and `SchedulerSetup` supplies a scheduler with its own thread, tasks submitted
/// to `default_task_executor()` are handed off to a boundary thread.
#[test]
fn supplied_threaded_scheduler_hands_off_tasks_without_default_pool() {
  let scheduler = Arc::new(SharedThreadedScheduler::new());
  let scheduler_for_setup = Arc::clone(&scheduler);
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(SchedulerSetup::new(move |_, _, _| scheduler_for_setup.clone() as Arc<dyn Scheduler>));
  let system = ActorSystem::with_setup("SuppliedThreadedScheduler", Arc::new(ChannelBoundary::new()), setup);

  let (tx, rx) = channel();
  let tick_thread_ref = Arc::clone(&scheduler.tick_thread);
  let task = Arc::new(FnSchedulerTask::new(move || {
    let ran_on = thread::current().id();
    let tick_tid = *tick_thread_ref.lock().expect("lock tick_thread");
    tx.send((ran_on, tick_tid)).unwrap_or(());
  }));
  drop(
    system
      .scheduler()
      .schedule_once(Duration::from_millis(10), task, system.default_task_executor())
      .expect("schedule task"),
  );

  let (ran_on, tick_tid) = wait(&rx);
  assert_ne!(
    Some(ran_on),
    tick_tid,
    "supplied threaded scheduler task must run on boundary executor, not on the scheduler's own thread"
  );
}

type PendingScheduledTask = (Arc<dyn SchedulerTask>, Arc<dyn TaskExecutor>);

struct HandDrivenSuppliedScheduler {
  pending: Mutex<Vec<PendingScheduledTask>>,
}

impl HandDrivenSuppliedScheduler {
  fn new() -> Self {
    Self { pending: Mutex::new(Vec::new()) }
  }

  fn drive(&self) {
    let tasks: Vec<_> = self.pending.lock().expect("lock pending").drain(..).collect();
    for (task, executor) in tasks {
      executor.execute(Box::new(move || task.run())).expect("the executor takes the task");
    }
  }
}

impl Scheduler for HandDrivenSuppliedScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.pending.lock().expect("lock pending").push((task, executor));
    Ok(Arc::new(DummyCancellable))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

/// Regression test for #2632: a supplied scheduler driven by hand still runs its
/// tasks inline before the drive returns.
#[test]
fn supplied_hand_driven_scheduler_runs_tasks_before_drive_returns() {
  let scheduler = Arc::new(HandDrivenSuppliedScheduler::new());
  let scheduler_for_setup = Arc::clone(&scheduler);
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(SchedulerSetup::new(move |_, _, _| scheduler_for_setup.clone() as Arc<dyn Scheduler>));
  let system = ActorSystem::with_setup("SuppliedHandDrivenScheduler", Arc::new(ChannelBoundary::new()), setup);

  let ran = Arc::new(AtomicBool::new(false));
  let ran_clone = Arc::clone(&ran);
  let task = Arc::new(FnSchedulerTask::new(move || {
    ran_clone.store(true, Ordering::SeqCst);
  }));
  drop(
    system
      .scheduler()
      .schedule_once(Duration::from_millis(10), task, system.default_task_executor())
      .expect("schedule task"),
  );

  assert!(!ran.load(Ordering::SeqCst));
  scheduler.drive();
  assert!(ran.load(Ordering::SeqCst), "hand-driven supplied scheduler must run tasks before drive returns");
}
