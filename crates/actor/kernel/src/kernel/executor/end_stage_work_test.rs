// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The end waits for the work that is left, wherever that work is, and goes on
//! once that work is over (#2480).

use super::pooled_ticket_test::{executor_on, Counter, HeldPool};
use super::reserved_end_waits_test::{hand_driven_executor, hand_driven_executor_on, StopPoint};
use super::*;
use crate::kernel::actor::dispatch_settings::{MailboxKind, MailboxSemantics};
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue};
use crate::kernel::dispatch::Throughput;
use crate::kernel::executor::end_stage::EndStage;
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::tests::StdLockFactory;
use fraktor_actor_port::WakeSignal;
use std::sync::mpsc::channel;

fn system_on_a_pool(name: &str) -> (Arc<Executor>, HeldPool) {
  let pool = HeldPool::default();
  let boundary = Arc::new(ChannelBoundary::new());
  let locks = Arc::new(StdLockFactory);
  (executor_on(name, &boundary, Arc::new(pool.clone()), Throughput::new(5), locks), pool)
}

fn stage_of(executor: &Executor) -> Option<EndStage> {
  executor.inner.with(|s| s.lifecycle.end().map(|end| end.stage))
}

/// Watches an actor from its start.
struct Watcher(ActorRef);

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.0);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The only actor of a user has stopped, and its `Terminated` waits in the
/// mailbox of a suspended actor. Such a notice does not hold the end back once
/// no work is left. Here another context has a piece of work that is neither in
/// the list nor in a run frame.
#[test]
fn a_stage_waits_for_work_that_another_context_has_in_hand() {
  let (executor, pool) = system_on_a_pool("WorkInHand");
  let watched = executor.try_spawn_user(Props::new(|| Counter(Arc::default())), None).unwrap();
  let watcher = executor.try_spawn_system_actor(Props::new(move || Watcher(watched.clone())), "watcher").unwrap();
  while pool.run_next() {}
  executor.mailbox_of(&watcher).unwrap().suspend();

  assert!(executor.reservations.try_acquire(), "the other context gets its work");
  executor.begin_termination();
  while pool.run_next() {}
  assert_eq!(stage_of(&executor), Some(EndStage::UserNotices), "the work may still bring a notice");

  executor.reservations.release();
  Executor::lend(&executor, |_| ());
  while pool.run_next() {}
  assert!(executor.is_terminated(), "the end goes on once the work is over");
}

/// `/system` takes the end of `/user` as a message (`ActorRefProvider.scala:346`), and
/// then stops the actors below it. A thread goes on with the end here before the pool
/// runs such an actor, which has a message.
#[test]
fn system_takes_the_end_of_user_behind_the_work_that_was_there() {
  let (executor, pool) = system_on_a_pool("TurnOfSystem");
  let handled = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&handled);
  let actor = executor.try_spawn_system_actor(Props::new(move || Counter(Arc::clone(&count))), "actor").unwrap();
  while pool.run_next() {}
  actor.tell("message", actor.no_sender());

  executor.begin_termination();
  Executor::lend(&executor, |_| ());
  assert_eq!(stage_of(&executor), Some(EndStage::UserNotices), "the end of `/user` waits behind the actor");
  while pool.run_next() {}

  assert!(executor.is_terminated());
  assert_eq!(handled.load(Ordering::SeqCst), 1, "the actor takes its message before it stops");
}

/// Sends itself another message whenever it takes one, so it always has work.
struct NeverIdle;

impl Actor for NeverIdle {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let own = context.self_ref();
    own.send_message(message, own.no_sender());
    Ok(())
  }
}

/// A boundary with a limit, as that of Embassy, drops what it is sent while it is
/// full. The end of `/user` may be such a message, and `/system` never takes it then.
#[test]
fn the_end_goes_on_when_the_boundary_drops_the_end_of_user() {
  let executor = hand_driven_executor_on("DroppedEndOfUser", Arc::new(NoOpBoundary));
  let actor = executor.try_spawn_system_actor(Props::new(|| NeverIdle), "actor").unwrap();
  executor.run_until_idle();
  actor.tell("message", actor.no_sender());

  executor.begin_termination();
  for _ in 0..100 {
    Executor::lend(&executor, |executor| executor.run_one());
  }

  assert!(executor.is_terminated(), "the system ends beside an actor that always has work");
}

/// The signal of a caller that has driven the end and waits for others now.
/// Whenever it is raised, the caller looks from a thread of its own, and it
/// sleeps again without doing anything.
struct SleepsAgain {
  executor: Weak<Executor>,
  /// The epoch of the internal tasks from before the drive of the caller.
  epoch: u64,
  own: Weak<Self>,
  found: Mutex<Option<PoolDrainDecision>>,
}

impl SleepsAgain {
  fn waits_for(executor: &Arc<Executor>) -> Arc<Self> {
    let caller = Arc::new_cyclic(|own| Self {
      executor: Arc::downgrade(executor),
      epoch: executor.pool_drain_epoch(),
      own: own.clone(),
      found: Mutex::default(),
    });
    caller.notify();
    caller
  }

  /// What the last look has found.
  fn found(&self) -> Option<PoolDrainDecision> {
    *self.found.lock().unwrap()
  }
}

impl WakeSignal for SleepsAgain {
  fn notify(&self) {
    let Some(executor) = self.executor.upgrade() else { return };
    let signal: Arc<dyn WakeSignal> = self.own.upgrade().expect("the test holds the caller");
    let epoch = self.epoch;
    let look = move || {
      executor.reservations().register(&signal);
      executor.pool_drain_decision(epoch)
    };
    *self.found.lock().unwrap() = Some(thread::spawn(look).join().expect("the caller looks"));
  }

  fn wait(&self, _max: Duration) -> bool {
    false
  }
}

/// A run waits in its mailbox until the end of the system is asked for. A caller
/// may wait before that, while the coordinated shutdown runs its phases, and it
/// looks for work in the list only. The thread that moves the end on puts the run
/// into the list, and an executor may leave it to the thread of that caller.
#[test]
fn a_run_that_the_end_takes_out_of_its_mailbox_wakes_a_waiting_caller() {
  let (executor, pool) = system_on_a_pool("RunInItsMailbox");
  let actor = executor.try_spawn_user(Props::new(|| Counter(Arc::default())), None).unwrap();
  while pool.run_next() {}
  actor.tell("message", actor.no_sender());
  assert!(pool.take_ticket(), "the executor leaves the run to the thread of the caller");

  executor.begin_termination();
  let caller = SleepsAgain::waits_for(&executor);
  assert!(pool.run_next(), "a thread of the pool moves the end on");

  assert_eq!(caller.found(), Some(PoolDrainDecision::DrainQueued), "the caller finds the run in the list");
}

/// Does a step of the test and fails.
struct Fails(Arc<Step>);

impl Actor for Fails {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    SteppedBoundary::do_once(&self.0);
    Err(ActorError::message("expected"))
  }
}

/// A failure that the user guardian decides comes into the list inside the run it
/// comes from, and nobody can take it before that run has returned. So the return
/// wakes the caller, which has slept again meanwhile.
///
/// `step` runs what the system has to do, one piece of work at a time, on another
/// thread than the caller.
fn a_failure_wakes_a_waiting_caller_when_its_run_returns(executor: &Arc<Executor>, step: impl Fn(&Executor) -> bool) {
  let during_the_run = Arc::new(Step::default());
  let in_the_actor = Arc::clone(&during_the_run);
  let actor = executor.try_spawn_user(Props::new(move || Fails(Arc::clone(&in_the_actor))), None).unwrap();
  while step(executor) {}

  let (system, (asleep, looked)) = (Arc::downgrade(executor), channel());
  *during_the_run.lock().unwrap() = Some(Box::new(move || {
    let caller = SleepsAgain::waits_for(&system.upgrade().expect("the test holds the system"));
    asleep.send((caller.found(), caller)).expect("the test holds the channel");
  }));
  actor.tell("message", actor.no_sender());
  assert!(step(executor), "the actor runs, and nothing else");

  let (first, caller) = looked.try_recv().expect("the caller has looked during the run");
  assert_eq!(first, Some(PoolDrainDecision::WaitForWorkers), "the caller sleeps while the actor runs");
  assert_eq!(caller.found(), Some(PoolDrainDecision::DrainQueued), "the caller finds the failure in the list");
}

#[test]
fn a_failure_in_a_system_on_a_pool_wakes_a_waiting_caller() {
  let (executor, pool) = system_on_a_pool("FailureOnAPool");
  a_failure_wakes_a_waiting_caller_when_its_run_returns(&executor, |_| pool.run_next());
}

#[test]
fn a_failure_in_a_system_without_a_pool_wakes_a_waiting_caller() {
  let executor = hand_driven_executor("FailureByHand");
  a_failure_wakes_a_waiting_caller_when_its_run_returns(&executor, |executor| executor.run_one());
}

/// A guardian takes what it is sent one at a time. So nobody can take the second
/// message before the delivery of the first one is over, and a caller that took it
/// for work of its own would look for it over and over.
fn the_end_of_a_delivery_wakes_a_waiting_caller(executor: &Arc<Executor>, guardian: &ActorRef) {
  for message in ["first", "second"] {
    guardian.tell(message, guardian.no_sender());
    executor.take_one_from_boundary();
  }

  let first = ManualExecutor::pop_any(&executor.manual).expect("a thread of the pool takes the first message");
  let caller = SleepsAgain::waits_for(executor);
  assert_eq!(caller.found(), Some(PoolDrainDecision::WaitForWorkers), "the caller sleeps during the delivery");
  executor.run_task(first, None);

  assert_eq!(caller.found(), Some(PoolDrainDecision::DrainQueued), "the caller finds the second message");
}

#[test]
fn the_end_of_a_delivery_to_the_user_guardian_wakes_a_waiting_caller() {
  let (executor, _pool) = system_on_a_pool("NextTurnOfUser");
  the_end_of_a_delivery_wakes_a_waiting_caller(&executor, executor.user_guardian());
}

#[test]
fn the_end_of_a_delivery_to_the_system_guardian_wakes_a_waiting_caller() {
  let (executor, _pool) = system_on_a_pool("NextTurnOfSystem");
  the_end_of_a_delivery_wakes_a_waiting_caller(&executor, &executor.system_guardian);
}

/// Without a pool only the callers of a system run its actors.
#[test]
fn a_message_in_a_system_without_a_pool_wakes_a_waiting_caller() {
  let executor = hand_driven_executor("MessageByHand");
  let actor = executor.try_spawn_user(Props::new(|| Counter(Arc::default())), None).unwrap();
  executor.run_until_idle();

  assert!(executor.reservations.try_acquire(), "another thread has a piece of work in hand");
  let caller = SleepsAgain::waits_for(&executor);
  assert_eq!(caller.found(), Some(PoolDrainDecision::WaitForWorkers), "the caller sleeps during that work");
  actor.tell("message", actor.no_sender());

  assert_eq!(caller.found(), Some(PoolDrainDecision::DrainQueued), "the caller finds the run of the actor");
  executor.reservations.release();
}

/// An internal task, such as a step of the coordinated shutdown, is in no list of
/// runs, and it does not count as live work.
#[test]
fn an_internal_task_wakes_a_waiting_caller_when_it_comes_and_when_it_ends() {
  let (executor, _pool) = system_on_a_pool("InternalTask");
  assert!(executor.reservations.try_acquire(), "another thread has a piece of work in hand");
  let caller = SleepsAgain::waits_for(&executor);
  assert_eq!(caller.found(), Some(PoolDrainDecision::WaitForWorkers), "the caller sleeps during that work");

  executor.internal_task_executor.execute(Box::new(|| {}));
  assert_eq!(caller.found(), Some(PoolDrainDecision::DrainQueued), "the caller finds the task");
  executor.reservations.release();

  executor.internal_task_executor.drain();
  assert_eq!(caller.found(), Some(PoolDrainDecision::Redrive), "the end may go on after the task");
}

/// An actor of the calling-thread dispatcher stops inside the call that asks it.
/// The drive of the end that makes this call has no other sign of the stop, so it
/// looks at the stage once more. Here nobody has asked the actor before.
#[test]
fn a_stage_sees_an_actor_that_stops_inside_its_drive() {
  let executor = hand_driven_executor("StopsInside");
  executor.try_spawn_user(Props::new(|| Counter(Arc::default())).with_dispatcher("calling-thread"), None).unwrap();
  executor.run_until_idle();

  executor.begin_termination();
  executor.inner.with(|s| {
    let order = s.lifecycle.termination_order();
    s.lifecycle.start_end(EndStage::UserBranch, order);
    s.lifecycle.enter_stage();
  });
  executor.advance_termination();
  assert_eq!(stage_of(&executor), Some(EndStage::Finish), "the drive goes on past the branch");

  Executor::lend(&executor, |_| ());
  assert!(executor.is_terminated());
}

/// Each piece of work counts from its place in the list until its frame is
/// left, also one that is no run of a mailbox.
#[test]
fn a_task_of_a_guardian_counts_until_its_frame_is_left() {
  let executor = hand_driven_executor("GuardianTask");
  executor.run_until_idle();
  let guardian = executor.user_guardian().clone();
  let live = || executor.reservations.live();
  assert_eq!(live(), 0);

  guardian.tell("message", guardian.no_sender());
  executor.take_one_from_boundary();
  assert!(!executor.manual.is_empty(), "the message for the guardian waits in the list");
  assert_eq!(live(), 1, "in the list");

  let task = ManualExecutor::pop(&executor.manual).expect("the caller takes the task");
  assert!(executor.manual.is_empty());
  assert_eq!(live(), 1, "in the hands of the caller");

  executor.run_task(task, None);
  assert_eq!(live(), 0, "done");
}

type Step = Mutex<Option<Box<dyn FnOnce() + Send>>>;

/// A boundary that does a step of the test once, behind a look that finds
/// nothing or behind a poll that has taken an envelope.
struct SteppedBoundary {
  channel: ChannelBoundary,
  behind_a_look: Step,
  behind_a_poll: Step,
}

impl SteppedBoundary {
  /// A system that its callers drive by hand, behind such a boundary.
  fn with_system(name: &str) -> (Arc<Self>, Arc<Executor>) {
    let own = Self { channel: ChannelBoundary::new(), behind_a_look: Step::default(), behind_a_poll: Step::default() };
    let own = Arc::new(own);
    let executor = hand_driven_executor_on(name, Arc::clone(&own) as Arc<dyn ShardBoundary>);
    (own, executor)
  }

  fn do_once(step: &Step) {
    let step = step.lock().unwrap().take();
    if let Some(step) = step {
      step();
    }
  }
}

impl ShardBoundary for SteppedBoundary {
  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    let envelope = self.channel.poll();
    if envelope.is_some() {
      Self::do_once(&self.behind_a_poll);
    }
    envelope
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    let pending = self.channel.has_pending();
    if !pending {
      Self::do_once(&self.behind_a_look);
    }
    pending
  }

  fn close(&self) {
    self.channel.close();
  }
}

/// Passes each message on to `/user`. A message for a guardian goes to the
/// boundary.
struct TellsUser(Weak<Executor>);

impl Actor for TellsUser {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let guardian = self.0.upgrade().expect("the thread runs its system").user_guardian().clone();
    guardian.send_message(message, guardian.no_sender());
    Ok(())
  }
}

/// An actor has a message for `/user`. A stage looks for work, and another thread
/// runs the actor as soon as the look has found nothing at the boundary.
#[test]
fn a_message_that_a_run_leaves_at_the_boundary_during_a_look_is_work() {
  let (boundary, executor) = SteppedBoundary::with_system("PostBehindTheLook");
  let system = Arc::downgrade(&executor);
  let actor = executor.try_spawn_user(Props::new(move || TellsUser(system.clone())), None).unwrap();
  executor.run_until_idle();
  assert!(executor.end_has_no_work());
  actor.tell("message", actor.no_sender());

  let other = Arc::clone(&executor);
  let run_the_actor = move || assert!(other.run_one_without_poll(), "the actor passes its message on");
  *boundary.behind_a_look.lock().unwrap() =
    Some(Box::new(move || thread::spawn(run_the_actor).join().expect("the other thread runs the actor")));

  assert!(!executor.end_has_no_work(), "the actor or its message is left");
}

/// A thread has taken a message for `/user` from the boundary, and it is not in
/// the list yet. A stage looks for work on another thread meanwhile.
#[test]
fn a_message_on_its_way_from_the_boundary_into_the_list_is_work() {
  let (boundary, executor) = SteppedBoundary::with_system("PollDuringTheLook");
  executor.run_until_idle();
  let guardian = executor.user_guardian().clone();
  guardian.tell("message", guardian.no_sender());

  let ((looking, looks), (answer, answered)) = (channel(), channel());
  let other = Arc::clone(&executor);
  let look = move || {
    StopPoint::arm(|| true, move || looking.send(()).expect("the test waits for the look"));
    let no_work = other.end_has_no_work();
    answer.send(no_work).expect("the test waits for the answer");
  };
  *boundary.behind_a_poll.lock().unwrap() = Some(Box::new(move || {
    thread::spawn(look);
    looks.recv().expect("the other thread looks for work");
  }));
  assert!(executor.take_one_from_boundary(), "the message waits at the boundary");

  assert!(!answered.recv().expect("the other thread has looked"), "the message is in the hands of a thread");
}

/// The mailbox with a [`WatchedQueue`].
const WATCHED: &str = "watched";

/// Makes the queue of the one actor that has it.
struct WatchedQueues(Arc<Step>);

impl MessageQueueFactory for WatchedQueues {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    Arc::new(WatchedQueue { queue: UnboundedQueue::new(locks), after_a_look: Arc::clone(&self.0) })
  }
}

/// A queue that does a step of the test once, after a context has looked for a
/// message. A sender looks before it tries for the bit of the mailbox.
struct WatchedQueue {
  queue: UnboundedQueue,
  after_a_look: Arc<Step>,
}

impl MessageQueue for WatchedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    let has_messages = self.queue.has_messages();
    SteppedBoundary::do_once(&self.after_a_look);
    has_messages
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.queue.closes_on_drain()
  }
}

/// The end of a system is reserved, and a sender looks at the mailbox of an
/// actor. The actor stops before the sender tries for the bit, so the sender
/// loses it and gives its place in the count back. Another piece of work stands
/// for that place: the drive of the system finds it and leaves the end to it.
///
/// `drive` runs what the system has to do, on another thread than the sender.
fn a_sender_loses_the_bit_beside_a_reserved_end(executor: &Arc<Executor>, drive: impl Fn(&Executor) + Send + 'static) {
  let after_a_look = Arc::new(Step::default());
  let queues = MailboxKind::Custom(Arc::new(WatchedQueues(Arc::clone(&after_a_look))), MailboxSemantics::Unbounded);
  executor.inner.with(|s| {
    s.dispatch_settings.set_mailbox_kind(WATCHED, queues);
  });
  let props = Props::new(|| Counter(Arc::default())).with_mailbox(WATCHED);
  let actor = executor.try_spawn_user(props, None).unwrap();
  drive(executor);
  assert!(executor.reservations.try_acquire(), "the place of the sender counts");
  executor.reserve_termination();

  let (system, stopping) = (Arc::clone(executor), actor.clone());
  *after_a_look.lock().unwrap() = Some(Box::new(move || {
    let driver = thread::spawn(move || {
      system.stop(&stopping);
      drive(&system);
      assert!(system.is_actor_terminated(&stopping), "the actor stops");
      assert_eq!(stage_of(&system), None, "the end waits for the place");
      system.reservations.release();
    });
    driver.join().expect("the other thread drives the system");
  }));
  actor.tell("late", actor.no_sender());

  assert!(after_a_look.lock().unwrap().is_none(), "the sender has looked at the mailbox");
  assert_eq!(executor.reservations.live(), 0, "the sender has given its place back");
}

#[test]
fn a_thread_of_the_pool_starts_the_end_that_was_left_to_a_sender() {
  let (executor, pool) = system_on_a_pool("LostBitOnAPool");
  let threads = pool.clone();
  a_sender_loses_the_bit_beside_a_reserved_end(&executor, move |_| while threads.run_next() {});

  while pool.run_next() {}

  assert!(executor.is_terminated(), "the sender hands the end on");
}

#[test]
fn a_caller_that_waits_for_work_hears_of_the_end_that_was_left_to_a_sender() {
  let executor = hand_driven_executor("LostBitByHand");
  a_sender_loses_the_bit_beside_a_reserved_end(&executor, |executor| executor.run_until_idle());

  assert!(executor.await_envelope(Duration::ZERO), "the caller is told to drive the system");
  Executor::lend(&executor, |executor| executor.run_until_idle());

  assert!(executor.is_terminated(), "the caller goes on with the end");
}
