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
use crate::kernel::tests::StdLockFactory;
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
