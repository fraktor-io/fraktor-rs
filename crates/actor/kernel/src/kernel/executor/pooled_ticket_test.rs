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

//! What a ticket of the pool does around the work it runs (#94): the
//! sections of the executor's tables it takes, and what it owes once it has
//! left its run frame.
//!
//! Every actor of the system meets at that one lock, so each section a ticket
//! takes there for nothing holds the other threads of the pool up. The locks
//! come from the factory the setup names, which counts the sections of each.

use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::tests::{CondvarSignal, StdLockFactory, UnwindCatcher};
use alloc::boxed::Box;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::RawLock;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, WakeSignal, WakeSignalFactory,
};

/// Makes locks that count their sections.
#[derive(Default)]
pub(super) struct CountingLocks {
  counts: Mutex<Vec<Arc<AtomicUsize>>>,
}

impl CountingLocks {
  fn sections(&self) -> Vec<usize> {
    self.counts.lock().unwrap().iter().map(|count| count.load(Ordering::SeqCst)).collect()
  }

  /// Returns the count of the one lock that `section` takes.
  pub(super) fn count_of(&self, section: impl FnOnce()) -> Arc<AtomicUsize> {
    let before = self.sections();
    section();
    let after = self.sections();
    let taken: Vec<usize> = (0..before.len()).filter(|&lock| after[lock] != before[lock]).collect();
    assert_eq!(taken.len(), 1, "the section takes one lock");
    Arc::clone(&self.counts.lock().unwrap()[taken[0]])
  }
}

impl LockFactory for CountingLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    let sections = Arc::new(AtomicUsize::new(0));
    self.counts.lock().unwrap().push(Arc::clone(&sections));
    Box::new(CountingLock { lock: StdLockFactory.new_lock(), sections })
  }
}

struct CountingLock {
  lock: Box<dyn RawLock>,
  sections: Arc<AtomicUsize>,
}

// SAFETY: `lock` keeps the contract; the count never touches the section.
unsafe impl RawLock for CountingLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.sections.fetch_add(1, Ordering::SeqCst);
    self.lock.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let ran = self.lock.try_lock(section);
    if ran {
      self.sections.fetch_add(1, Ordering::SeqCst);
    }
    ran
  }
}

type Tasks = Arc<Mutex<VecDeque<Box<dyn FnOnce() + Send>>>>;

/// What a [`HeldPool`] does with a ticket it does not keep.
pub(super) enum Handling {
  Refuse,
  RunAtOnce,
  /// Drops the ticket and calls the test back.
  Call(Box<dyn FnOnce() + Send>),
}

/// A pool without threads: it keeps each ticket until the test runs it,
/// except the next ones when the test says what to do with them.
#[derive(Clone, Default)]
pub(super) struct HeldPool {
  pub(super) tasks: Tasks,
  pub(super) next: Arc<Mutex<VecDeque<Handling>>>,
}

impl HeldPool {
  /// Returns how many tickets the pool holds.
  pub(super) fn held(&self) -> usize {
    self.tasks.lock().unwrap().len()
  }

  /// Takes one ticket without running it, for a test that does its work.
  pub(super) fn take_ticket(&self) -> bool {
    self.tasks.lock().unwrap().pop_front().is_some()
  }

  pub(super) fn run_next(&self) -> bool {
    let task = self.tasks.lock().unwrap().pop_front();
    task.map(|task| task()).is_some()
  }
}

impl DispatcherExecutor for HeldPool {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    let handling = self.next.lock().unwrap().pop_front();
    match handling {
      | None => self.tasks.lock().unwrap().push_back(task),
      | Some(Handling::Refuse) => return Err(RejectedExecution::new(task)),
      | Some(Handling::RunAtOnce) => task(),
      | Some(Handling::Call(call)) => call(),
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for HeldPool {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

pub(super) struct Counter(pub(super) Arc<AtomicUsize>);

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// An executor whose default dispatcher runs on `pool`.
pub(super) fn pooled_executor(
  name: &str,
  boundary: &Arc<ChannelBoundary>,
  pool: &HeldPool,
  locks: Arc<dyn LockFactory>,
) -> Arc<Executor> {
  executor_on(name, boundary, Arc::new(pool.clone()), Throughput::new(5), locks)
}

/// An executor whose default dispatcher runs on the pools `factory` makes and
/// handles `throughput` messages in one run.
pub(super) fn executor_on(
  name: &str,
  boundary: &Arc<ChannelBoundary>,
  factory: Arc<dyn DispatcherExecutorFactory>,
  throughput: Throughput,
  locks: Arc<dyn LockFactory>,
) -> Arc<Executor> {
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignals)).with_lock_factory(locks);
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, throughput);
  let setup = ActorSystemSetup::empty().with_setup(prerequisites).with_setup(dispatchers);
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", name)));
  let shard = Arc::clone(boundary) as Arc<dyn ShardBoundary>;
  let catcher: Arc<dyn FailureCatcher> = Arc::new(UnwindCatcher);
  let scheduler = SystemScheduler::new(&setup, &shard, Some(Arc::clone(&catcher)));
  Arc::new_cyclic(|own| {
    let fatal = FatalErrorSettings::new(false);
    Executor::new_for_system(root, shard, scheduler, Some(catcher), fatal, &setup, None, own.clone(), None)
  })
}

/// While nobody has asked for the end of the system, a ticket that delivers a
/// message takes the lock of the tables to enter its run frame and to leave it.
#[test]
fn a_ticket_takes_the_lock_of_the_tables_only_for_its_run_frame() {
  let (pool, locks) = (HeldPool::default(), Arc::new(CountingLocks::default()));
  let factory = Arc::clone(&locks) as Arc<dyn LockFactory>;
  let executor = pooled_executor("TicketLocks", &Arc::new(ChannelBoundary::new()), &pool, factory);
  let received = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&received);
  let actor = executor.try_spawn_user(Props::new(move || Counter(Arc::clone(&counter))), None).unwrap();
  while pool.run_next() {}
  let tables = locks.count_of(|| executor.inner.with(|_| ()));

  actor.tell("message", actor.no_sender());
  let before = tables.load(Ordering::SeqCst);
  assert!(pool.run_next(), "the message hands the pool a ticket");

  assert_eq!(received.load(Ordering::SeqCst), 1, "the ticket delivers the message");
  assert_eq!(tables.load(Ordering::SeqCst) - before, 2, "one section enters the run frame and one leaves it");
}

/// `/system` takes the `Supervise` of a child in its own turn. While a thread
/// delivers a message to it, neither a ticket nor the caller that finishes the
/// end takes the `Supervise`, and while one supervises, neither takes a
/// message. A guardian of Pekko runs its mailbox on one thread at a time
/// (`Mailbox.scala:226-275`).
#[test]
fn a_supervise_and_a_message_for_the_system_guardian_run_one_at_a_time() {
  let pool = HeldPool::default();
  let executor = pooled_executor("SuperviseTurn", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StdLockFactory));
  while pool.run_next() {}
  let slot = executor.manual.pool().and_then(|pool| pool.default_slot()).expect("the default dispatcher has a slot");
  let guardian = executor.system_guardian.clone();
  let run = |ready| executor.run_ticket_task(InRunGuard::try_enter(&executor).expect("the system runs"), ready);
  let nothing_runs =
    || ManualExecutor::pop_for(&executor.manual, slot).is_none() && ManualExecutor::pop_any(&executor.manual).is_none();

  guardian.tell("first", guardian.no_sender());
  let delivery = ManualExecutor::pop_for(&executor.manual, slot).expect("the message can run");
  let received = Arc::new(AtomicUsize::new(0));
  executor.try_spawn_system_actor(Props::new(move || Counter(Arc::clone(&received))), "child").unwrap();
  assert!(nothing_runs(), "the `Supervise` waits for the delivery");
  run(delivery);

  let supervise = ManualExecutor::pop_for(&executor.manual, slot).expect("the `Supervise` can run");
  assert!(matches!(supervise.0, ManualTask::SystemGuardianSupervise(_)));
  guardian.tell("second", guardian.no_sender());
  assert!(nothing_runs(), "the message waits for the `Supervise`");
  run(supervise);
  assert!(!nothing_runs(), "the end of the turn lets the message run");
}

/// Asks for the end of its system inside its run, as an actor that calls
/// `terminate` does.
struct EndsTheSystem(Weak<Executor>);

impl Actor for EndsTheSystem {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.upgrade().expect("the system runs its actor").begin_termination();
    Ok(())
  }
}

/// The end cannot start while the run that asked for it counts. The ticket
/// starts it, so it settles after it has left its frame. The internal task
/// that could start the end too still waits in the pool.
#[test]
fn a_ticket_starts_the_end_its_own_run_asked_for() {
  let pool = HeldPool::default();
  let executor = pooled_executor("EndInsideRun", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StdLockFactory));
  let system = Arc::downgrade(&executor);
  let actor = executor.try_spawn_user(Props::new(move || EndsTheSystem(Weak::clone(&system))), None).unwrap();
  while pool.run_next() {}

  actor.tell("end", actor.no_sender());
  assert!(pool.run_next(), "the message hands the pool a ticket");

  assert!(executor.inner.with(|s| s.lifecycle.end().is_some()), "the ticket starts the end once it has left its frame");
}

struct Fails;

impl Actor for Fails {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("the actor fails (expected)");
  }
}

/// The failure of a top-level actor waits for the end of its run. Its own
/// ticket runs first here and is kept, so the run hands that ticket over
/// again when it ends. A pool that unwinds then ends the system, as a
/// delivery that escapes its run does.
#[test]
fn a_hand_over_that_unwinds_at_the_end_of_a_run_ends_the_system() {
  let pool = HeldPool::default();
  let executor = pooled_executor("HandOverUnwinds", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StdLockFactory));
  let actor = executor.try_spawn_user(Props::new(|| Fails), None).unwrap();
  while pool.run_next() {}

  actor.tell("fail", actor.no_sender());
  let mailbox = executor.mailbox_of(&actor).unwrap();
  let run_is_over = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&run_is_over);
  let unwind = Handling::Call(Box::new(move || {
    seen.store(mailbox.has_cell(), Ordering::SeqCst);
    panic!("the pool fails (expected)");
  }));
  pool.next.lock().unwrap().extend([Handling::RunAtOnce, unwind]);
  let escaped = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| pool.run_next()));
  while pool.run_next() {}

  assert!(run_is_over.load(Ordering::SeqCst), "the pool gets one ticket inside the run and fails on the next one");
  assert!(escaped.is_err(), "the failure of the pool reaches its thread");
  assert!(executor.is_terminated(), "the system ends");
}

/// Another thread calls into the system after a delivery has escaped its run
/// and before the call that ran it handles the failure. That call closes the
/// system although nobody asked for the end. The close raises the attention,
/// so the end of a call, which looks for what a close left only while it is
/// raised, misses no close.
#[test]
fn a_close_nobody_asked_for_raises_the_attention_and_completes_the_end() {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "EscapedDelivery")));
  let executor = Arc::new(Executor::new(root, Arc::new(ChannelBoundary::new())));
  let other = Arc::clone(&executor);

  let escaped = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
    Executor::lend(&executor, |executor| {
      drop(FatalOnUnwind::delivery(executor));
      thread::spawn(move || Executor::lend(&other, |_| ())).join().unwrap();
      panic!("the delivery escapes");
    })
  }));

  assert!(escaped.is_err(), "the failure reaches the caller");
  assert!(executor.is_terminated(), "the other thread's call closes the system");
  assert!(executor.settle_attention.needs_settle(), "the close raises the attention");
  assert!(executor.termination_future().is_completed(), "the end is complete");
}
