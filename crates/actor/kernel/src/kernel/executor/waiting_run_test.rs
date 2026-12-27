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

//! The run of an actor whose dispatcher has an executor (#105): it waits in
//! its mailbox and passes the shared manual list by.

use super::pooled_ticket_test::{pooled_executor, Counter, Handling, HeldPool};
use super::*;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::pool::{DispatcherPool, SecondRefusal};
use crate::kernel::dispatch::{RunLimits, Throughput};
use crate::kernel::executor::settle_attention::SettleAttention;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::tests::{NoSystem, SectionLocks, StdLockFactory};
use fraktor_actor_port::{DispatcherExecutor, RejectedExecution, Runnable};
use std::sync::Barrier;

/// A system whose actors run on a pool that keeps each ticket until the test
/// runs it.
struct Bench {
  pool: HeldPool,
  executor: Arc<Executor>,
  received: Arc<AtomicUsize>,
}

impl Bench {
  fn new(name: &str) -> Self {
    Self::with_locks(name, Arc::new(StdLockFactory))
  }

  fn with_locks(name: &str, locks: Arc<dyn LockFactory>) -> Self {
    let pool = HeldPool::default();
    let executor = pooled_executor(name, &Arc::new(ChannelBoundary::new()), &pool, locks);
    Self { pool, executor, received: Arc::new(AtomicUsize::new(0)) }
  }

  /// Asks for an actor that counts what it receives.
  fn spawn(&self) -> ActorRef {
    let received = Arc::clone(&self.received);
    self.executor.try_spawn_user(Props::new(move || Counter(Arc::clone(&received))), None).unwrap()
  }

  /// An actor that has started and waits for messages.
  fn idle_actor(&self) -> ActorRef {
    let actor = self.spawn();
    self.run_all();
    actor
  }

  fn run_all(&self) {
    while self.pool.run_next() {}
  }

  fn received(&self) -> usize {
    self.received.load(Ordering::SeqCst)
  }

  /// Returns whether the run of `actor` waits in its mailbox.
  fn waits_in_mailbox(&self, actor: &ActorRef) -> bool {
    self.executor.mailbox_of(actor).expect("the actor lives").has_waiting_run()
  }
}

fn send(actor: &ActorRef) {
  actor.tell("message", actor.no_sender());
}

/// The list of waiting work is shared by all actors of the system. A message
/// to an actor on an executor passes it by, on the way in and on the way out.
#[test]
fn a_message_takes_no_section_of_the_list_every_actor_shares() {
  let locks = Arc::new(SectionLocks::default());
  let bench = Bench::with_locks("NoList", Arc::clone(&locks) as Arc<dyn LockFactory>);
  let actor = bench.idle_actor();
  let list = locks.taken_by(|| assert!(bench.executor.manual.is_empty()));

  let before = list.count();
  send(&actor);
  assert!(bench.pool.run_next(), "the message hands the pool a ticket");

  assert_eq!(bench.received(), 1, "the ticket delivers the message");
  assert_eq!(list.count() - before, 0, "sections of the shared list");
}

/// The system closes by force while a ticket is still on its way. The late
/// ticket finds nothing to run.
#[test]
fn a_ticket_that_comes_after_the_close_finds_no_run() {
  let bench = Bench::new("LateTicket");
  let actor = bench.idle_actor();
  send(&actor);

  bench.executor.force_release();

  assert!(bench.executor.is_terminated(), "forced release closes the system before the ticket runs");
  bench.run_all();
  assert_eq!(bench.received(), 0, "the closed system runs nothing");
}

/// A pool that refuses a run twice leaves the mailbox idle and its message
/// queued. The next message schedules the mailbox again, and both arrive.
#[test]
fn a_run_the_pool_refuses_twice_is_taken_back_from_its_mailbox() {
  let bench = Bench::new("RefusedRun");
  let actor = bench.idle_actor();
  bench.pool.next.lock().unwrap().extend([Handling::Refuse, Handling::Refuse]);

  send(&actor);
  assert!(!bench.waits_in_mailbox(&actor), "the refused run is taken back");
  assert!(!bench.pool.run_next(), "the pool holds no ticket");

  send(&actor);
  bench.run_all();
  assert_eq!(bench.received(), 2);
}

/// The actor of a mailbox that no test runs.
struct NeverRun;

impl MailboxCell for NeverRun {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

/// An executor that takes every ticket, or refuses every one.
struct Answering(bool);

impl DispatcherExecutor for Answering {
  fn execute(&self, ticket: Runnable) -> Result<(), RejectedExecution> {
    if self.0 {
      Ok(())
    } else {
      Err(RejectedExecution::new(ticket))
    }
  }

  fn shutdown(&self) {}
}

/// The parts of a system that a run passes on its way to the executor, and
/// nothing else, so that Miri gets through many schedules of two threads.
struct HandOver {
  manual: Arc<ManualExecutor<NeverRun>>,
  reservations: Arc<ReservationTracker>,
  mailbox: Arc<Mailbox<NeverRun>>,
}

impl HandOver {
  fn new(accepts: bool) -> Self {
    Self::on(Arc::new(Answering(accepts)), Box::new(|_| {}))
  }

  /// The runs go to `executor`, and `rejected` hears of its refusals.
  fn on(executor: Arc<dyn DispatcherExecutor>, rejected: Box<dyn Fn(Option<SecondRefusal>) + Send + Sync>) -> Self {
    let attention = Arc::new(SettleAttention::new());
    let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    let pool = DispatcherPool::new(vec![executor], None, rejected, &SpinLockFactory);
    manual.install_pool(pool, Arc::new(NoSystem));
    let reservations = Arc::new(ReservationTracker::new(&SpinLockFactory, attention));
    let mailbox = Mailbox::for_actor(
      Arc::new(UnboundedQueue::new(&SpinLockFactory)),
      RunLimits::new(Throughput::new(5)),
      Arc::downgrade(&manual),
      Mailbox::<NeverRun>::recording_refused_route(),
    )
    .with_pool_slot(Some(0))
    .with_reservations(Arc::clone(&reservations));
    mailbox.enter_table();
    Self { manual, reservations, mailbox: Arc::new(mailbox) }
  }

  /// Wins a run, as a message to an idle mailbox does.
  fn reserve(&self) -> MailboxRun<NeverRun> {
    assert!(self.reservations.try_acquire() && self.mailbox.status_for_replay().set_as_scheduled());
    MailboxRun::new(Arc::clone(&self.mailbox))
  }

  /// Closes the mailbox as a stop does.
  fn close(&self) {
    drop(self.mailbox.close());
    drop(self.manual.take_runs_of(&self.mailbox));
  }

  /// Lets a sender hand over the run it has won while `other` goes on.
  fn race(&self, other: impl Fn(&Self)) {
    let (run, start) = (self.reserve(), &Barrier::new(2));
    thread::scope(|scope| {
      scope.spawn(move || {
        start.wait();
        self.manual.submit(ManualTask::Run(run));
      });
      start.wait();
      other(self);
    });
  }

  fn listed(&self) -> usize {
    self.manual.list_for_replay().expect("the list is open").len()
  }
}

/// An executor that runs what the test gives it, once, and refuses every
/// ticket.
#[derive(Default)]
struct RefusesAfter(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl DispatcherExecutor for RefusesAfter {
  fn execute(&self, ticket: Runnable) -> Result<(), RejectedExecution> {
    let first = self.0.lock().unwrap().take();
    if let Some(first) = first {
      first();
    }
    Err(RejectedExecution::new(ticket))
  }

  fn shutdown(&self) {}
}

/// The mailbox, or the whole system, may close while the executor thinks about
/// a ticket. Nothing is left to run then, so the refusal is not reported, and
/// the sender does not learn of it either: it would report its receiver. The
/// end of a system closes a mailbox, which gives its executor up, before it
/// closes the list.
#[test]
fn a_refusal_is_reported_unless_the_mailbox_or_the_system_has_closed() {
  let refused_after = |close: fn(&HandOver)| {
    let (executor, reports) = (Arc::new(RefusesAfter::default()), Arc::new(Mutex::new(Vec::new())));
    let heard = Arc::clone(&reports);
    let record = Box::new(move |refusal: Option<SecondRefusal>| heard.lock().unwrap().push(refusal.is_some()));
    let system = Arc::new(HandOver::on(Arc::clone(&executor) as Arc<dyn DispatcherExecutor>, record));
    let closing = Arc::clone(&system);
    *executor.0.lock().unwrap() = Some(Box::new(move || close(&closing)));
    let dispatched = system.manual.submit(ManualTask::Run(system.reserve())).is_none();
    let reports = reports.lock().unwrap();
    (reports.clone(), dispatched)
  };

  assert_eq!(refused_after(|_| ()), (vec![true], false), "both are open");
  assert_eq!(refused_after(HandOver::close), (vec![false], true), "the mailbox has closed");
  assert_eq!(refused_after(|system| drop(system.manual.close())), (vec![false], true), "the system has closed");
}

const RACES: usize = if cfg!(miri) { 1 } else { 2_000 };

/// A close and a sender that leaves its run look for each other: the close
/// marks the mailbox and then looks for a run, the sender leaves the run and
/// then looks at the mark. One of them finds the other.
#[test]
fn a_close_and_a_sender_leave_no_run_behind() {
  for _ in 0..RACES {
    let system = HandOver::new(true);
    system.race(HandOver::close);
    assert!(!system.mailbox.has_waiting_run(), "no run waits in the closed mailbox");
    assert_eq!((system.listed(), system.reservations.live()), (0, 0));
  }
}
