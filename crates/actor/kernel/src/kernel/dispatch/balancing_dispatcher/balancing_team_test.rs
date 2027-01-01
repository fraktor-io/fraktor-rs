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

//! The queue a balancing team shares, who is a member, and who is woken (#70).

use alloc::{boxed::Box, vec, vec::Vec};
use core::{cell::Cell, mem, result, time::Duration};
use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    mpsc::{channel, Receiver, Sender},
    Condvar, Mutex,
  },
  thread,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::{
  sync::{LockFactory, RawLock},
  DispatcherExecutor, ExecutionFailure, Runnable, WakeSignal,
};
use portable_atomic::{AtomicBool, Ordering};

use super::BalancingTeam;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::tests::NoSystem;
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{next_actor_ref, ActorRef},
    dispatch_settings::PushTimeout,
  },
  dispatch::{
    calling_thread::{ManualExecutor, ManualTask},
    mailbox::{Mailbox, MailboxCell, MailboxRun, Next, Refused, RefusedRoute, RunOutcome},
    message_queue::{
      BlockingBoundedQueue, BoundedQueue, ClassifiedEnvelope, MessageQueue, RoomSignal, UnboundedQueue, UnstartedQueue,
    },
    pool::DispatcherPool,
    RunLimits, SystemMessage, Throughput,
  },
  executor::FunctionBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory},
  tests::{dilated, finishes_within},
};

// The replay of specs/balancing_team.qnt.
mod balancing_team_mbt_test;
mod member_start_test;

#[derive(Default)]
struct Worker {
  handled: Vec<u32>,
}

impl MailboxCell for Worker {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    self.handled.push(number(&envelope));
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, message: SystemMessage) {
    match message {
      | SystemMessage::Suspend => {
        mailbox.suspend();
      },
      | SystemMessage::Terminate => panic!("the actor fails while it stops (expected)"),
      | _ => {},
    }
  }
}

/// An executor that runs nothing and says that it is full when told so.
struct Threads {
  full: Arc<AtomicBool>,
}

impl DispatcherExecutor for Threads {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    drop(task);
    Ok(())
  }

  fn is_at_full_throttle(&self) -> bool {
    self.full.load(Ordering::SeqCst)
  }

  fn shutdown(&self) {}
}

/// A team on an executor whose runs the test drives.
struct Bench {
  executor: Arc<ManualExecutor<Worker>>,
  team: Arc<BalancingTeam<Worker>>,
  full: Arc<AtomicBool>,
}

impl Bench {
  fn new(queue: Arc<dyn MessageQueue>, attempt_teamwork: bool) -> Self {
    Self::with_locks(queue, attempt_teamwork, &SpinLockFactory)
  }

  fn with_locks(queue: Arc<dyn MessageQueue>, attempt_teamwork: bool, locks: &dyn LockFactory) -> Self {
    let full = Arc::new(AtomicBool::new(false));
    let executor = Arc::new(ManualExecutor::new(70, None, &SpinLockFactory));
    let pool = DispatcherPool::with_dispatchers(Vec::new(), None, None, Box::new(|_| {}), &SpinLockFactory);
    pool.add(Arc::new(Threads { full: Arc::clone(&full) }));
    executor.install_pool(pool, Arc::new(NoSystem));
    Self { executor, team: Arc::new(BalancingTeam::new(queue, attempt_teamwork, locks)), full }
  }

  fn unbounded() -> Self {
    Self::new(Arc::new(UnboundedQueue::new(&SpinLockFactory)), true)
  }

  fn mailbox(&self, queue: Arc<dyn MessageQueue>) -> Mailbox<Worker> {
    self.mailbox_with(queue, Arc::new(|_: Envelope, _| {}))
  }

  /// A mailbox that hands what is refused to `route`.
  fn mailbox_with(&self, queue: Arc<dyn MessageQueue>, route: Arc<RefusedRoute>) -> Mailbox<Worker> {
    let mailbox = Mailbox::for_actor(queue, RunLimits::new(Throughput::new(5)), Arc::downgrade(&self.executor), route)
      .with_team(Some(Arc::clone(&self.team)))
      .with_pool_slot(Some(0));
    mailbox.install_cell(Worker::default());
    mailbox
  }

  /// A member that has started and has nothing to do.
  fn member(&self) -> Arc<Mailbox<Worker>> {
    let mailbox = Arc::new(self.mailbox(Arc::clone(self.team.queue())));
    Mailbox::attach(&mailbox);
    mailbox
  }

  fn run_of(&self, mailbox: &Mailbox<Worker>) -> Option<MailboxRun<Worker>> {
    match self.executor.take_runs_of(mailbox).pop()?.into_task() {
      | ManualTask::Run(run) => Some(run),
      | _ => panic!("a task that is no run"),
    }
  }

  fn member_count(&self) -> usize {
    self.team.members.with(|members| members.len())
  }
}

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "balancing-team-test"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn number(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

fn numbers(envelopes: &[Envelope]) -> Vec<u32> {
  envelopes.iter().map(number).collect()
}

fn send(mailbox: &Arc<Mailbox<Worker>>, value: u32) {
  assert!(Mailbox::send(mailbox, envelope(value)).is_ok(), "the team takes {value}");
}

/// Runs a mailbox until it has nothing left, and returns what it handled.
fn run_until_idle(mut run: MailboxRun<Worker>) -> Vec<u32> {
  let mailbox = Arc::clone(run.mailbox());
  while let RunOutcome::Again(again) = run.run(&mut (), None).outcome {
    run = again;
  }
  let mut worker = mailbox.take_cell();
  let handled = mem::take(&mut worker.handled);
  mailbox.put_back_cell(worker);
  handled
}

#[test]
fn a_message_for_a_busy_member_wakes_the_first_idle_one() {
  let bench = Bench::unbounded();
  let [first, second, third] = [bench.member(), bench.member(), bench.member()];
  send(&first, 1);
  assert!(bench.run_of(&first).is_some(), "the addressee is asked first");

  send(&first, 2);

  assert!(bench.run_of(&second).is_some(), "the idle member that joined first takes over");
  assert!(bench.run_of(&third).is_none(), "one member is enough for one message");
}

#[test]
fn nobody_is_woken_when_the_executor_is_full() {
  let bench = Bench::unbounded();
  let [first, second] = [bench.member(), bench.member()];
  send(&first, 1);
  bench.full.store(true, Ordering::SeqCst);

  send(&first, 2);
  assert!(bench.run_of(&second).is_none(), "the walk stops at a full executor");

  bench.full.store(false, Ordering::SeqCst);
  send(&first, 3);
  assert!(bench.run_of(&second).is_some(), "the walk goes on once a thread is idle");
}

#[test]
fn the_addressee_is_reserved_even_when_the_executor_is_full() {
  let bench = Bench::unbounded();
  let first = bench.member();
  bench.full.store(true, Ordering::SeqCst);

  send(&first, 1);

  assert!(bench.run_of(&first).is_some());
}

#[test]
fn nobody_is_woken_without_teamwork() {
  let bench = Bench::new(Arc::new(UnboundedQueue::new(&SpinLockFactory)), false);
  let [first, second] = [bench.member(), bench.member()];
  send(&first, 1);
  send(&first, 2);

  assert!(bench.run_of(&second).is_none());
  assert_eq!(run_until_idle(bench.run_of(&first).expect("the addressee")), [1, 2]);
}

#[test]
fn a_message_for_a_closed_member_goes_to_another_one() {
  let bench = Bench::unbounded();
  let [first, second] = [bench.member(), bench.member()];
  assert!(first.close().messages.is_empty());

  send(&first, 1);

  assert_eq!(run_until_idle(bench.run_of(&second).expect("the open member")), [1]);
}

#[test]
fn a_mailbox_that_closed_before_it_joined_is_no_member() {
  let bench = Bench::unbounded();
  let mailbox = Arc::new(bench.mailbox(Arc::clone(bench.team.queue())));
  drop(mailbox.close());

  Mailbox::attach(&mailbox);

  assert_eq!(bench.member_count(), 0);
}

type IntruderHook = Box<dyn FnOnce() + Send>;

/// Runs what a test has armed once, before the next section of the lock.
#[derive(Clone, Default)]
struct Intruder(Arc<Mutex<Option<IntruderHook>>>);

struct IntrudedLock {
  lock: Box<dyn RawLock>,
  intruder: Intruder,
}

impl LockFactory for Intruder {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(IntrudedLock { lock: SpinLockFactory.new_lock(), intruder: self.clone() })
  }
}

impl IntrudedLock {
  fn let_in(&self) {
    let armed = self.intruder.0.lock().unwrap().take();
    if let Some(armed) = armed {
      armed();
    }
  }
}

// SAFETY: every section runs inside the wrapped lock.
unsafe impl RawLock for IntrudedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.lock.lock(section);
    self.let_in();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let entered = self.lock.try_lock(section);
    if entered {
      self.let_in();
    }
    entered
  }
}

/// The close has left the team and has not closed the mailbox yet, when the
/// attach comes in right after the first `team.leave` unlocks.
#[test]
fn a_mailbox_that_joins_in_the_middle_of_its_close_does_not_stay_a_member() {
  let intruder = Intruder::default();
  let bench = Bench::with_locks(Arc::new(UnboundedQueue::new(&SpinLockFactory)), true, &intruder);
  let mailbox = Arc::new(bench.mailbox(Arc::clone(bench.team.queue())));
  let (joining, team) = (Arc::clone(&mailbox), Arc::clone(&bench.team));
  let joined = Arc::new(AtomicBool::new(false));
  let saw = Arc::clone(&joined);
  *intruder.0.lock().unwrap() = Some(Box::new(move || {
    assert!(!joining.is_closed(), "the close has not happened yet");
    Mailbox::attach(&joining);
    saw.store(team.members.with(|members| members.len()) == 1, Ordering::SeqCst);
  }));

  drop(mailbox.close());

  assert!(joined.load(Ordering::SeqCst), "the mailbox joined in the middle");
  assert!(mailbox.is_closed());
  assert_eq!(bench.member_count(), 0);
}

#[test]
fn a_mailbox_that_has_not_started_is_not_woken() {
  let bench = Bench::unbounded();
  let first = bench.member();
  let waiting = Arc::new(bench.mailbox(Arc::clone(bench.team.queue())).with_deferred_start(true));
  send(&first, 1);

  send(&first, 2);
  assert!(bench.run_of(&waiting).is_none(), "it has no `Create` yet");
  assert_eq!(bench.member_count(), 1);

  Mailbox::start(&waiting, || {}, |mailbox| assert!(Mailbox::schedule(mailbox).is_none()));
  assert_eq!(bench.member_count(), 2);
  assert!(bench.run_of(&waiting).is_some());
}

#[test]
fn a_member_that_was_dropped_unclosed_is_skipped() {
  let bench = Bench::unbounded();
  drop(bench.member());
  let [busy, idle] = [bench.member(), bench.member()];
  send(&busy, 1);

  send(&busy, 2);

  assert!(bench.run_of(&idle).is_some());
}

/// An attached actor: it keeps what is sent until its guardian starts it.
fn attached(bench: &Bench) -> Arc<Mailbox<Worker>> {
  attached_with(bench, Arc::new(|_: Envelope, _| {}))
}

/// The same with a `route` for what is refused.
fn attached_with(bench: &Bench, route: Arc<RefusedRoute>) -> Arc<Mailbox<Worker>> {
  let unstarted = Arc::new(UnstartedQueue::shared(Arc::clone(bench.team.queue()), &SpinLockFactory));
  let mailbox = bench.mailbox_with(Arc::new(Arc::clone(&unstarted)), route);
  Arc::new(mailbox.with_unstarted_queue(unstarted).with_deferred_start(true))
}

/// Starts an attached member as its guardian does. Nobody runs it meanwhile.
fn start(mailbox: &Arc<Mailbox<Worker>>) {
  assert!(mailbox.make_unstarted_queue(&ActorRef::ignore()).is_none(), "the queue of the team is there");
  let hand_on = |mailbox: &_| assert!(Mailbox::schedule_for_message(mailbox).is_none());
  let replace = || {
    let moved = Mailbox::hand_on_kept(mailbox, hand_on, |_| panic!("the team refuses nothing"), |_| {});
    assert!(moved.is_ok(), "no send fails");
  };
  assert!(Mailbox::start(mailbox, replace, hand_on));
}

#[test]
fn what_an_attached_member_kept_reaches_the_team_in_order() {
  let bench = Bench::unbounded();
  let mailbox = attached(&bench);
  send(&mailbox, 1);
  send(&mailbox, 2);
  assert!(!bench.team.queue().has_messages(), "the kept messages wait in the mailbox");

  start(&mailbox);
  send(&mailbox, 3);

  assert_eq!(run_until_idle(bench.run_of(&mailbox).expect("its first run")), [1, 2, 3]);
}

#[test]
fn what_an_attached_member_kept_wakes_as_many_members() {
  let bench = Bench::unbounded();
  let [first, second, third] = [bench.member(), bench.member(), bench.member()];
  let mailbox = attached(&bench);
  send(&mailbox, 1);
  send(&mailbox, 2);

  start(&mailbox);

  assert!(bench.run_of(&mailbox).is_some(), "its first run");
  let woken = [&first, &second, &third].map(|member| bench.run_of(member).is_some());
  assert_eq!(woken, [true, true, false]);
}

/// The start asks for a run of each system message that waited, whatever its team has left on
/// the queue (`RepointableActorRef.scala:227-240`).
#[test]
fn a_system_message_that_an_attached_member_kept_gets_its_run_beside_a_busy_team() {
  let bench = Bench::unbounded();
  let member = bench.member();
  (1..=3).for_each(|value| send(&member, value));
  let mailbox = attached(&bench);
  assert!(Mailbox::system_send(&mailbox, SystemMessage::Suspend).is_ok(), "the member is open");
  let handed_on = Cell::new(0);

  assert!(mailbox.make_unstarted_queue(&ActorRef::ignore()).is_none(), "the queue of the team is there");
  assert!(Mailbox::start(&mailbox, || {}, |_| handed_on.set(handed_on.get() + 1)));

  assert_eq!(handed_on.get(), 1);
}

#[test]
fn an_attached_member_that_closes_early_leaves_the_team_its_queue() {
  let bench = Bench::unbounded();
  let member = bench.member();
  let mailbox = attached(&bench);
  send(&member, 1);
  send(&mailbox, 2);

  assert_eq!(numbers(&mailbox.close().messages), [2], "only what it kept itself");
  assert!(mailbox.build_unstarted_queue(&ActorRef::ignore(), |_| {}, |_| {}).creation_failure.is_none());

  send(&member, 3);
  send(&mailbox, 4);
  assert_eq!(run_until_idle(bench.run_of(&member).expect("the open member")), [1, 3, 4]);
}

#[test]
fn an_attached_member_that_closes_early_on_non_blocking_host_refuses_pre_build_sends() {
  finishes_within(dilated(Duration::from_secs(2)), "early-closed non-blocking balancing member send", || {
    let bench = Bench::unbounded();
    let member = bench.member();
    let unstarted =
      Arc::new(UnstartedQueue::shared(Arc::clone(bench.team.queue()), &SpinLockFactory).without_blocking_host());
    let mailbox = Arc::new(
      bench.mailbox(Arc::new(Arc::clone(&unstarted))).with_unstarted_queue(unstarted).with_deferred_start(true),
    );
    send(&member, 1);
    send(&mailbox, 2);

    assert_eq!(numbers(&mailbox.close().messages), [2], "only what it kept itself");

    let refused = Mailbox::send(&mailbox, envelope(3)).expect_err("pre-build send to early-closed member is refused");
    assert_eq!(numbers(&refused.into_vec()), [3]);

    assert!(mailbox.build_unstarted_queue(&ActorRef::ignore(), |_| {}, |_| {}).creation_failure.is_none());

    send(&member, 4);
    send(&mailbox, 5);
    assert_eq!(run_until_idle(bench.run_of(&member).expect("the open member")), [1, 4, 5]);
  });
}

#[test]
fn an_ended_team_hands_back_what_it_held_and_takes_nothing() {
  for queue in [
    Arc::new(UnboundedQueue::new(&SpinLockFactory)) as Arc<dyn MessageQueue>,
    // This queue takes an envelope also after its drain.
    Arc::new(BoundedQueue::new(5, &SpinLockFactory)),
  ] {
    let bench = Bench::new(queue, true);
    let member = bench.member();
    send(&member, 1);

    assert_eq!(numbers(&bench.team.end()), [1]);

    let refused = Mailbox::send(&member, envelope(2)).expect_err("the system has ended");
    assert_eq!(numbers(&refused.into_vec()), [2]);
    let refused = Mailbox::send_first(&member, vec![envelope(3)]).expect_err("the system has ended");
    assert_eq!(numbers(&refused), [3]);
    assert!(!bench.team.queue().has_messages());
  }
}

/// A queue that, once armed, ends its team from inside a call, and then holds
/// what it was given and a late message of another member. It may panic then.
struct EndsItsTeam {
  inner: BoundedQueue,
  end: Mutex<Option<(Arc<BalancingTeam<Worker>>, Envelope)>>,
  panics: bool,
}

impl EndsItsTeam {
  fn armed(panics: bool, late: Envelope) -> (Bench, Arc<Self>) {
    let queue = Arc::new(Self { inner: BoundedQueue::new(5, &SpinLockFactory), end: Mutex::new(None), panics });
    let bench = Bench::new(Arc::from(Box::new(Arc::clone(&queue)) as Box<dyn MessageQueue>), true);
    *queue.end.lock().unwrap() = Some((Arc::clone(&bench.team), late));
    (bench, queue)
  }

  fn end_team(&self) {
    let Some((team, late)) = self.end.lock().unwrap().take() else { return };
    assert!(team.end().is_empty());
    assert!(self.inner.enqueue(late).is_ok());
  }
}

impl MessageQueue for EndsItsTeam {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.end_team();
    let put = self.inner.enqueue_classified(envelope);
    assert!(!self.panics, "the queue panics once it holds the message");
    put
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> result::Result<(), Vec<Envelope>> {
    self.end_team();
    let put = self.inner.enqueue_first(envelopes);
    assert!(!self.panics, "the queue panics once it holds the messages");
    put
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }
}

fn actor() -> ActorRef {
  let root = RootActorPath::new(Address::new("fraktor", "balancing-team-test"));
  next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()))
}

/// How a message gets on the queue of the team.
#[derive(Clone, Copy, Debug)]
enum Way {
  Send,
  Unstash,
  Startup,
}

/// Sends 1 to a member while the queue ends the team and takes the late 2 of
/// another member. Returns who got which dead letter.
fn dead_letters_of_an_ending_team(way: Way, panics: bool) -> [bool; 2] {
  let [own, other] = [actor(), actor()];
  let without = |value: u32| Envelope::without_recipient(Message::new(value), own.clone());
  let (bench, queue) = EndsItsTeam::armed(panics, without(2).with_recipient(other.clone()));
  let letters = Arc::new(Mutex::new(Vec::new()));
  let route = {
    let letters = Arc::clone(&letters);
    Arc::from(Box::new(move |envelope, _| letters.lock().unwrap().push(envelope)) as Box<RefusedRoute>)
  };
  let unstarted = Arc::new(UnstartedQueue::shared(Arc::clone(bench.team.queue()), &SpinLockFactory));
  let queue_of_member: Arc<dyn MessageQueue> = match way {
    | Way::Startup => Arc::from(Box::new(Arc::clone(&unstarted)) as Box<dyn MessageQueue>),
    | Way::Send | Way::Unstash => Arc::clone(bench.team.queue()),
  };
  let mut mailbox =
    Mailbox::for_actor(queue_of_member, RunLimits::new(Throughput::new(5)), Arc::downgrade(&bench.executor), route)
      .with_team(Some(Arc::clone(&bench.team)));
  if matches!(way, Way::Startup) {
    mailbox = mailbox.with_unstarted_queue(unstarted).with_deferred_start(true);
  }
  let mailbox = Arc::new(mailbox);
  let envelope = mailbox.addressed(without(1), &own);
  let mut failed_sends = 0;
  let sent = catch_unwind(AssertUnwindSafe(|| {
    mailbox.refuse_late_on_unwind(&own, || match way {
      | Way::Send => {
        if let Err(refused) = Mailbox::send(&mailbox, envelope) {
          mailbox.route_refused_all(refused, &own);
        }
      },
      | Way::Unstash => {
        if let Err(refused) = Mailbox::send_first(&mailbox, vec![envelope]) {
          mailbox.route_refused_all(Refused::Late(DropOneByOne(refused)), &own);
        }
      },
      | Way::Startup => {
        assert!(Mailbox::send(&mailbox, envelope).is_ok(), "the member keeps it until it starts");
        assert!(mailbox
          .build_unstarted_queue(
            &ActorRef::ignore(),
            |late| mailbox.route_refused_all(late, &own),
            |_| failed_sends += 1
          )
          .creation_failure
          .is_none());
      },
    });
  }));
  // The start reports the panic for the message, and a sender gets it
  // (`RepointableActorRef.scala:242-243`, `dungeon/Dispatch.scala:172-179`).
  let is_startup = matches!(way, Way::Startup);
  assert_eq!(sent.is_err(), panics && !is_startup, "{way:?}: the panic goes on to the sender");
  assert_eq!(failed_sends, i32::from(panics && is_startup), "{way:?}: the failed sends of the start");
  assert!(!queue.has_messages(), "{way:?}: the queue of the ended team keeps nothing");
  let letters: Vec<_> =
    letters.lock().unwrap().drain(..).map(|letter| (number(&letter), letter.into_parts().0)).collect();
  assert_eq!(letters.len(), 2, "{way:?}: every message is one dead letter");
  [(1, own), (2, other)].map(|(value, recipient)| letters.contains(&(value, Some(recipient))))
}

#[test]
fn a_late_message_of_another_member_keeps_its_recipient() {
  for way in [Way::Send, Way::Unstash, Way::Startup] {
    assert_eq!(dead_letters_of_an_ending_team(way, false), [true, true], "{way:?}");
  }
}

#[test]
fn a_queue_that_panics_after_the_end_of_its_team_leaves_nothing_behind() {
  for way in [Way::Send, Way::Unstash, Way::Startup] {
    assert_eq!(dead_letters_of_an_ending_team(way, true), [true, true], "{way:?}");
  }
}

/// How long a test waits before it gives up a thread that hangs.
const HUNG: Duration = Duration::from_secs(30);

/// Keeps a wake-up until the sender looks for it.
#[derive(Default)]
struct Notified {
  raised: Mutex<bool>,
  changed: Condvar,
}

impl WakeSignal for Notified {
  fn notify(&self) {
    *self.raised.lock().expect("the signal") = true;
    self.changed.notify_all();
  }

  fn wait(&self, max: Duration) -> bool {
    let raised = self.raised.lock().expect("the signal");
    let (mut raised, _) = self.changed.wait_timeout_while(raised, max, |raised| !*raised).expect("the signal");
    mem::take(&mut *raised)
  }
}

/// A full queue that tells the test when a sender is among its waiters. Only a
/// wake-up from the queue lets that sender go on.
struct WatchedQueue {
  queue: BlockingBoundedQueue,
  waiting: Mutex<Sender<()>>,
}

impl WatchedQueue {
  /// A queue with room for one envelope, and the reports of its waiters.
  fn new() -> (Arc<Self>, Receiver<()>) {
    let (waiting, reports) = channel();
    let queue = BlockingBoundedQueue::with_push_timeout(1, PushTimeout::Infinite, &SpinLockFactory);
    (Arc::new(Self { queue, waiting: Mutex::new(waiting) }), reports)
  }
}

impl MessageQueue for WatchedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)
  }

  fn wait_for_room(&self, _spent: &mut Duration) -> bool {
    let signal: RoomSignal = Arc::new(Box::new(Notified::default()));
    assert!(self.queue.wait_on(&signal), "the queue stays full until the test has the report");
    self.waiting.lock().expect("the reports").send(()).expect("the test reads the report");
    assert!(signal.wait(dilated(HUNG)), "nobody woke the sender that waits for room");
    true
  }

  fn wake_waiting_senders(&self) {
    self.queue.wake_waiting_senders();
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

#[test]
fn a_sender_waits_for_room_in_the_shared_queue() {
  let (queue, waiting) = WatchedQueue::new();
  let bench = Bench::new(queue, true);
  let member = bench.member();
  send(&member, 1);
  let sender = {
    let member = Arc::clone(&member);
    thread::spawn(move || Mailbox::send(&member, envelope(2)).is_ok())
  };
  waiting.recv_timeout(dilated(HUNG)).expect("the sender finds the queue full and waits");

  let mut handled = run_until_idle(bench.run_of(&member).expect("the member"));
  assert!(sender.join().expect("the sender"), "the queue has room again");
  handled.extend(bench.run_of(&member).map(run_until_idle).unwrap_or_default());

  assert_eq!(handled, [1, 2]);
}

#[test]
fn a_sender_to_a_closed_member_still_waits_for_room_in_the_shared_queue() {
  let (queue, waiting) = WatchedQueue::new();
  let bench = Bench::new(queue, true);
  let closed_member = bench.member();
  let live_member = bench.member();
  assert!(closed_member.close().messages.is_empty());

  send(&live_member, 1);
  let sender = {
    let closed_member = Arc::clone(&closed_member);
    thread::spawn(move || Mailbox::send(&closed_member, envelope(2)).is_ok())
  };
  waiting.recv_timeout(dilated(HUNG)).expect("the sender finds the shared queue full and waits");

  let mut handled = run_until_idle(bench.run_of(&live_member).expect("the live member"));
  assert!(sender.join().expect("the sender"), "the shared queue has room again");
  handled.extend(bench.run_of(&live_member).map(run_until_idle).unwrap_or_default());

  assert_eq!(handled, [1, 2]);
}

#[test]
fn the_end_of_the_team_wakes_a_sender_that_waits_for_room() {
  let (queue, waiting) = WatchedQueue::new();
  let bench = Bench::new(queue, true);
  let member = bench.member();
  send(&member, 1);
  let sender = {
    let member = Arc::clone(&member);
    thread::spawn(move || Mailbox::send(&member, envelope(2)).map_err(|refused| numbers(&refused.into_vec())))
  };
  waiting.recv_timeout(dilated(HUNG)).expect("the sender finds the queue full and waits");

  assert_eq!(numbers(&bench.team.end()), [1]);

  assert_eq!(sender.join().expect("the sender").err(), Some(vec![2]));
}
