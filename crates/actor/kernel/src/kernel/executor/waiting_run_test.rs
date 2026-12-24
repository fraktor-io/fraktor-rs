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
//! its mailbox while the system runs, and in the list of the system once the
//! end has been asked for.

use super::pooled_ticket_test::{pooled_executor, pooled_executor_with_clock, Counter, Handling, HeldPool};
use super::*;
use crate::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::pool::DispatcherPool;
use crate::kernel::dispatch::{RunLimits, Throughput};
use crate::kernel::executor::settle_attention::SettleAttention;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::tests::{SectionLocks, StdLockFactory};
use core::iter;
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

  fn with_clock(name: &str, clock: Arc<dyn Clock>) -> Self {
    let pool = HeldPool::default();
    let executor =
      pooled_executor_with_clock(name, &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StdLockFactory), clock);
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

  /// Settles the end of the system as the end of a run does.
  fn settle(&self) {
    self.executor.settle_after_run();
  }

  fn end_has_begun(&self) -> bool {
    self.executor.inner.with(|s| s.lifecycle.end().is_some())
  }

  /// The executor loses every ticket it holds.
  fn lose_tickets(&self) {
    let lost = mem::take(&mut *self.pool.tasks.lock().unwrap());
    drop(lost);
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

/// A guardian that stops reserves the end, and the end starts once the work
/// queued before it has run. A run that waits in its mailbox is such work,
/// whoever settles first and however many contexts settle at once.
#[test]
fn a_reserved_end_starts_after_the_runs_that_wait_in_their_mailboxes() {
  let bench = Bench::new("ReservedEnd");
  let actors = [bench.idle_actor(), bench.idle_actor(), bench.idle_actor()];
  actors.iter().for_each(send);
  assert!(actors.iter().all(|actor| bench.waits_in_mailbox(actor)), "each run waits in its mailbox");

  bench.executor.reserve_termination();
  thread::scope(|scope| {
    for _ in 0..2 {
      scope.spawn(|| bench.settle());
    }
  });

  assert!(!bench.end_has_begun(), "the end waits for the messages");
  assert!(!actors.iter().any(|actor| bench.waits_in_mailbox(actor)), "the end has moved the runs into the list");
  bench.run_all();
  assert_eq!(bench.received(), 3, "every message is delivered");
  assert!(bench.executor.termination_future().is_completed(), "then the system ends");
}

/// Once the end has been asked for, a new run goes to the list, where the end
/// looks for work.
#[test]
fn a_message_sent_while_the_end_is_asked_for_waits_in_the_list() {
  let bench = Bench::new("SentAtTheEnd");
  let actor = bench.idle_actor();
  bench.executor.reserve_termination();

  send(&actor);
  bench.settle();

  assert!(!bench.waits_in_mailbox(&actor), "the run is in the list");
  assert!(!bench.end_has_begun(), "the end waits for the message");
  bench.run_all();
  assert_eq!(bench.received(), 1, "the message is delivered");
  assert!(bench.executor.termination_future().is_completed(), "then the system ends");
}

/// The termination callbacks raise the attention too. They ask for no end, so
/// the runs stay in their mailboxes and new ones still go there.
#[test]
fn a_settle_that_only_the_callbacks_ask_for_moves_no_run() {
  let bench = Bench::new("CallbacksOnly");
  let (waiting, later) = (bench.idle_actor(), bench.idle_actor());
  send(&waiting);
  bench.executor.inner.with(|s| s.lifecycle.begin_callbacks(None));

  bench.settle();
  send(&later);

  assert!(bench.waits_in_mailbox(&waiting), "the settle leaves the run where it waits");
  assert!(bench.waits_in_mailbox(&later), "a new run waits in its mailbox too");
}

/// The system closes while a ticket is still on its way. The completion of
/// the end waits for no ticket, and the late ticket finds nothing to run.
#[test]
fn a_ticket_that_comes_after_the_close_finds_no_run() {
  let bench = Bench::new("LateTicket");
  let actor = bench.idle_actor();
  send(&actor);

  bench.executor.mark_fatal();
  bench.executor.finish_fatal_if_idle();
  Executor::lend(&bench.executor, |_| ());

  assert!(bench.executor.termination_future().is_completed(), "the end is complete before the ticket runs");
  bench.run_all();
  assert_eq!(bench.received(), 0, "the closed system runs nothing");
}

/// The boundary of a function reference that fails to close. A stop closes the
/// function references after it has taken the actors out of their table and
/// before it closes their mailboxes.
struct FailsToClose;

impl ShardBoundary for FailsToClose {
  fn post(&self, _: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {
    panic!("the reference fails to close (expected)");
  }
}

/// A close takes the actors out of the table before it closes their
/// mailboxes. When it unwinds in between, the next drive finds no mailbox to
/// close. The runs were in the list by then, so the end completes even if the
/// executor loses the tickets.
#[test]
fn a_close_that_unwinds_before_the_mailboxes_close_leaves_no_run_behind() {
  let bench = Bench::new("UnwoundClose");
  let actor = bench.idle_actor();
  let path = bench.executor.system_guardian.path().with_child("failsToClose");
  let reference = next_actor_ref(path, Arc::new(FailsToClose));
  assert!(bench.executor.system_children.add_function_ref(reference).is_ok());
  send(&actor);

  bench.executor.mark_fatal();
  let unwound = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| bench.executor.finish_fatal_if_idle()));
  assert!(unwound.is_err(), "the close unwinds before it closes the mailboxes");
  bench.lose_tickets();
  Executor::lend(&bench.executor, |_| ());

  assert!(bench.executor.is_terminated());
  assert!(bench.executor.termination_future().is_completed(), "the next drive completes the end");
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

/// The pool refuses the last run that the end of the system waits for, and the
/// mailbox of that run has closed meanwhile. Nobody has to come by any more, so
/// the refused sender looks after the end, although it reports no refusal.
#[test]
fn a_sender_the_pool_refuses_looks_after_the_end() {
  let bench = Bench::new("RefusedLast");
  let actor = bench.idle_actor();
  let (executor, mailbox) = (Arc::clone(&bench.executor), bench.executor.mailbox_of(&actor).expect("the actor lives"));
  let closes = Box::new(move || {
    drop(mailbox.close());
    drop(executor.manual.take_runs_of(&mailbox));
    executor.reserve_termination();
  });
  bench.pool.next.lock().unwrap().extend([Handling::Refuse, Handling::RefuseAfter(closes)]);

  send(&actor);

  assert!(bench.end_has_begun(), "nothing is left that the end waits for");
}

/// The executor unwinds into a sender whose run is the last work that the end of
/// the system waits for. The sender takes the run back, and nobody reports the
/// failure, so the sender hands the end on.
#[test]
fn a_sender_whose_executor_unwinds_hands_the_end_on() {
  let bench = Bench::new("UnwoundLast");
  let actor = bench.idle_actor();
  let executor = Arc::clone(&bench.executor);
  let unwinds = Box::new(move || {
    executor.reserve_termination();
    executor.settle_after_run();
    panic!("the pool fails (expected)");
  });
  bench.pool.next.lock().unwrap().push_back(Handling::Call(unwinds));

  drop(std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| send(&actor))));

  assert!(!bench.end_has_begun(), "the end has found the run and left itself to it");
  bench.run_all();
  assert!(bench.end_has_begun(), "a thread of the pool starts the end");
}

/// The pool refuses the work of the user guardian twice, and the slot keeps
/// the ticket it is owed. From then on the system only sends messages, whose
/// runs pass the list by. A message whose ticket the pool takes hands the kept
/// ticket over too.
#[test]
fn a_message_hands_over_the_ticket_the_pool_refused_the_guardian() {
  let bench = Bench::new("RefusedGuardian");
  let actor = bench.idle_actor();
  bench.pool.next.lock().unwrap().extend([Handling::Refuse, Handling::Refuse]);
  let received = Arc::clone(&bench.received);
  let late = bench.executor.try_attach_user(Props::new(move || Counter(Arc::clone(&received))), None).unwrap();
  assert!(!bench.pool.run_next(), "the guardian's turn has no ticket");
  send(&late);

  send(&actor);
  bench.run_all();

  assert_eq!(bench.received(), 2, "the guardian has started the new actor, which has received its message");
}

/// An actor whose receive timeout is far away, so that the system looks at
/// its clock wherever a timer could be due.
struct WaitsForHours;

impl Actor for WaitsForHours {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_secs(3600)));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A hook invoked whenever [`WatchedClock`] is read.
type ClockHook = Arc<Mutex<Option<Box<dyn Fn() + Send + Sync>>>>;

/// A clock that stands still and calls the test hook whenever it is read.
struct WatchedClock(ClockHook);

impl Clock for WatchedClock {
  fn monotonic(&self) -> Duration {
    if let Some(hook) = self.0.lock().unwrap().as_ref() {
      hook();
    }
    Duration::ZERO
  }
}

/// A ticket enters its frame before it takes the run, so one that finds the
/// system closed leaves the run to the close. It looks for due timers in
/// between, which lets the test look there.
#[test]
fn a_ticket_takes_its_run_inside_its_run_frame() {
  let hook: ClockHook = Arc::new(Mutex::new(None));
  let bench = Bench::with_clock("FrameFirst", Arc::new(WatchedClock(Arc::clone(&hook))));
  bench.executor.try_spawn_user(Props::new(|| WaitsForHours), None).unwrap();
  let actor = bench.idle_actor();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let (system, mailbox, saw) =
    (Arc::downgrade(&bench.executor), bench.executor.mailbox_of(&actor).unwrap(), Arc::clone(&seen));
  let look = move || {
    let system = system.upgrade().expect("the system reads its clock");
    saw.lock().unwrap().push((system.inner.with(|s| s.active_runs), mailbox.has_waiting_run()));
  };
  *hook.lock().unwrap() = Some(Box::new(look));
  send(&actor);
  seen.lock().unwrap().clear();

  assert!(bench.pool.run_next(), "the message hands the pool a ticket");

  assert_eq!(seen.lock().unwrap().first(), Some(&(1, true)), "the run waits until its ticket is in its frame");
  assert_eq!(bench.received(), 1);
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
  attention: Arc<SettleAttention>,
  reservations: Arc<ReservationTracker>,
  mailbox: Arc<Mailbox<NeverRun>>,
}

impl HandOver {
  fn new(accepts: bool) -> Self {
    Self::on(Arc::new(Answering(accepts)), Box::new(|_| {}))
  }

  /// The runs go to `executor`, and `rejected` hears of its refusals.
  fn on(executor: Arc<dyn DispatcherExecutor>, rejected: Box<dyn Fn(bool) + Send + Sync>) -> Self {
    let attention = Arc::new(SettleAttention::new());
    let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory).with_attention(Arc::clone(&attention)));
    let pool = DispatcherPool::new(vec![executor], None, rejected);
    manual.install_pool(pool, Box::new(|_, _| Runnable::new(|| {})));
    let reservations = Arc::new(ReservationTracker::new(&SpinLockFactory, Arc::clone(&attention)));
    let mailbox = Mailbox::for_actor(
      Arc::new(UnboundedQueue::new(&SpinLockFactory)),
      RunLimits::new(Throughput::new(5)),
      Arc::downgrade(&manual),
      Mailbox::<NeverRun>::recording_refused_route(),
    )
    .with_pool_slot(Some(0))
    .with_reservations(Arc::clone(&reservations));
    mailbox.enter_table();
    Self { manual, attention, reservations, mailbox: Arc::new(mailbox) }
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

  /// Asks for the end and moves the waiting run, as its first decision does.
  fn end(&self) {
    self.attention.raise_end();
    drop(self.manual.gather(iter::once(&self.mailbox)));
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

  fn parked(&self) -> usize {
    self.manual.pool().expect("the pool is installed").parked_counts().iter().map(|(_, kept)| kept).sum()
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
    let record = Box::new(move |report| heard.lock().unwrap().push(report));
    let system = Arc::new(HandOver::on(Arc::clone(&executor) as Arc<dyn DispatcherExecutor>, record));
    let closing = Arc::clone(&system);
    *executor.0.lock().unwrap() = Some(Box::new(move || close(&closing)));
    let dispatched = system.manual.submit(ManualTask::Run(system.reserve()));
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

/// The end and a sender look for each other in the same way. The run waits in
/// the list in the end, and only there.
#[test]
fn the_end_finds_the_run_of_a_sender_that_did_not_see_it() {
  for _ in 0..RACES {
    let system = HandOver::new(true);
    system.race(HandOver::end);
    assert!(!system.mailbox.has_waiting_run(), "no run waits where the end does not look");
    assert_eq!((system.listed(), system.reservations.live()), (1, 1));
  }
}

/// The end begins after the first look of a sender, and moves the waiting runs
/// before the sender leaves its own. The runs are moved only once, so the
/// sender takes its run back for the list, where the end looks. The race above
/// seldom goes this way.
#[test]
fn a_sender_that_missed_the_end_takes_its_run_back() {
  let system = HandOver::new(true);
  let run = system.reserve();
  system.end();
  let Ok(named) = run.leave_in_mailbox() else {
    panic!("the actor is in the table");
  };

  assert!(system.manual.look_again_for_replay(named).is_err(), "the run goes to the list");
  assert!(!system.mailbox.has_waiting_run());
}

/// The executor refuses the sender while the end moves the run. Either the
/// sender takes the run back and the mailbox is idle, or the run waits in the
/// list and the slot keeps a ticket for it.
#[test]
fn a_refused_run_is_taken_back_or_keeps_a_ticket() {
  for _ in 0..RACES {
    let system = HandOver::new(false);
    system.race(HandOver::end);
    let scheduled = system.mailbox.status_for_replay().is_scheduled();
    assert!(!system.mailbox.has_waiting_run());
    assert_eq!((system.listed(), system.parked()), if scheduled { (1, 1) } else { (0, 0) });
    assert_eq!(system.reservations.live(), usize::from(scheduled));
  }
}
