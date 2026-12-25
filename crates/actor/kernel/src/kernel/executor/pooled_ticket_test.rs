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
use crate::kernel::actor::fsm::{Fsm, FsmState, FsmView, StateTimeout};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::tests::{CondvarSignal, SectionLocks, StdLockFactory, UnwindCatcher};
use alloc::boxed::Box;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};

type Tasks = Arc<Mutex<VecDeque<Runnable>>>;

/// What a [`HeldPool`] does with a ticket it does not keep.
pub(super) enum Handling {
  Refuse,
  /// Calls the test back and refuses the ticket.
  RefuseAfter(Box<dyn FnOnce() + Send>),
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
  pub(super) shutdowns: Arc<AtomicUsize>,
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
    task.map(Runnable::run).is_some()
  }
}

impl DispatcherExecutor for HeldPool {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    let handling = self.next.lock().unwrap().pop_front();
    match handling {
      | None => self.tasks.lock().unwrap().push_back(task),
      | Some(Handling::Refuse) => return Err(RejectedExecution::new(task)),
      | Some(Handling::RefuseAfter(call)) => {
        call();
        return Err(RejectedExecution::new(task));
      },
      | Some(Handling::RunAtOnce) => task.run(),
      | Some(Handling::Call(call)) => call(),
    }
    Ok(())
  }

  fn shutdown(&self) {
    self.shutdowns.fetch_add(1, Ordering::SeqCst);
  }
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

/// An executor whose default dispatcher runs on `pool` with a fixed `clock`.
pub(super) fn pooled_executor_with_clock(
  name: &str,
  boundary: &Arc<ChannelBoundary>,
  pool: &HeldPool,
  locks: Arc<dyn LockFactory>,
  clock: Arc<dyn Clock>,
) -> Arc<Executor> {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(ClockSetup::new(clock));
  executor_set_up(None, name, boundary, setup, locks)
}

/// An executor whose default dispatcher runs on the pools `factory` makes and
/// handles `throughput` messages in one run.
pub(super) fn executor_on<B: ShardBoundary + 'static>(
  name: &str,
  boundary: &Arc<B>,
  factory: Arc<dyn DispatcherExecutorFactory>,
  throughput: Throughput,
  locks: Arc<dyn LockFactory>,
) -> Arc<Executor> {
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, throughput);
  executor_with(name, boundary, dispatchers, locks)
}

pub(super) fn executor_with<B: ShardBoundary + 'static>(
  name: &str,
  boundary: &Arc<B>,
  dispatchers: Dispatchers,
  locks: Arc<dyn LockFactory>,
) -> Arc<Executor> {
  executor_under(None, name, boundary, dispatchers, locks)
}

/// The same with `guardian` as `/user`, if there is one.
pub(super) fn executor_under<B: ShardBoundary + 'static>(
  guardian: Option<Props>,
  name: &str,
  boundary: &Arc<B>,
  dispatchers: Dispatchers,
  locks: Arc<dyn LockFactory>,
) -> Arc<Executor> {
  executor_set_up(guardian, name, boundary, ActorSystemSetup::empty().with_setup(dispatchers), locks)
}

/// The same with all parts of `setup`.
pub(super) fn executor_set_up<B: ShardBoundary + 'static>(
  guardian: Option<Props>,
  name: &str,
  boundary: &Arc<B>,
  setup: ActorSystemSetup,
  locks: Arc<dyn LockFactory>,
) -> Arc<Executor> {
  let executor = executor_not_started(guardian, name, boundary, setup, locks);
  executor.start_user_guardian();
  executor
}

/// The same before `guardian` starts.
pub(super) fn executor_not_started<B: ShardBoundary + 'static>(
  guardian: Option<Props>,
  name: &str,
  boundary: &Arc<B>,
  setup: ActorSystemSetup,
  locks: Arc<dyn LockFactory>,
) -> Arc<Executor> {
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignals)).with_lock_factory(locks);
  let setup = setup.with_setup(prerequisites);
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", name)));
  let shard = Arc::clone(boundary) as Arc<dyn ShardBoundary>;
  let catcher: Arc<dyn FailureCatcher> = Arc::new(UnwindCatcher);
  let parts = SystemParts::new(name, &shard, &setup, Some(Arc::clone(&catcher)));
  Arc::new_cyclic(|own| {
    let fatal = FatalErrorSettings::new(false);
    Executor::new_for_system(root, shard, parts, Some(catcher), fatal, &setup, guardian, own.clone(), None)
  })
}

/// While nobody has asked for the end of the system, a ticket that delivers a
/// message takes the lock of the tables to enter its run frame and to leave it.
#[test]
fn a_ticket_takes_the_lock_of_the_tables_only_for_its_run_frame() {
  let (pool, locks) = (HeldPool::default(), Arc::new(SectionLocks::default()));
  let factory = Arc::clone(&locks) as Arc<dyn LockFactory>;
  let executor = pooled_executor("TicketLocks", &Arc::new(ChannelBoundary::new()), &pool, factory);
  let received = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&received);
  let actor = executor.try_spawn_user(Props::new(move || Counter(Arc::clone(&counter))), None).unwrap();
  while pool.run_next() {}
  let tables = locks.taken_by(|| executor.inner.with(|_| ()));

  actor.tell("message", actor.no_sender());
  let before = tables.count();
  assert!(pool.run_next(), "the message hands the pool a ticket");

  assert_eq!(received.load(Ordering::SeqCst), 1, "the ticket delivers the message");
  assert_eq!(tables.count() - before, 2, "one section enters the run frame and one leaves it");
}

/// How often who heard what, by the time in milliseconds.
type Heard = Arc<Mutex<BTreeMap<(u128, &'static str, &'static str), usize>>>;

/// A machine that waits 50 ms for a message. Besides, `named` timers ring once
/// after 90 ms. It takes a text as the name of a timer to cancel.
fn timed_machine(who: &'static str, named: usize, clock: &Arc<ControlledClock>, heard: &Heard) -> Props {
  let (clock, heard) = (Arc::clone(clock), Arc::clone(heard));
  Props::with_context(move |context| {
    let (clock, heard) = (Arc::clone(&clock), Arc::clone(&heard));
    let mut machine = Fsm::new(context);
    machine.start_with((), ());
    machine.when_with_state_timeout(
      (),
      Some(Duration::from_millis(50)),
      move |_: &mut ActorContext<'_>, view: &FsmView<'_, ()>, event: &Message, (): &()| {
        let what = match event.downcast_ref::<&str>() {
          | Some(name) => {
            view.cancel_timer(name);
            "text"
          },
          | None if event.is::<StateTimeout>() => "state timeout",
          | None => "named timer",
        };
        *heard.lock().unwrap().entry((clock.monotonic().as_millis(), who, what)).or_default() += 1;
        Some(FsmState::stay())
      },
    );
    for name in 0..named {
      machine.start_single_timer(&format!("{name}"), Message::new(()), Duration::from_millis(90));
    }
    machine.initialize(context);
    machine
  })
}

/// A machine holds its timers itself. A ticket that ends its state timer, arms
/// the next one and cancels a named timer takes the lock of the tables no more
/// often than any other ticket, so the timers of other actors cost it nothing
/// (#1163).
#[test]
fn a_machine_ends_and_arms_its_timers_without_the_lock_of_the_tables() {
  let (pool, locks) = (HeldPool::default(), Arc::new(SectionLocks::default()));
  let factory = Arc::clone(&locks) as Arc<dyn LockFactory>;
  let clock = Arc::new(ControlledClock(Mutex::new(Duration::ZERO)));
  let executor = pooled_executor_with_clock(
    "TimerLocks",
    &Arc::new(ChannelBoundary::new()),
    &pool,
    factory,
    Arc::clone(&clock) as Arc<dyn Clock>,
  );
  let drive_at = |millis: u64| {
    *clock.0.lock().unwrap() = Duration::from_millis(millis);
    executor.fire_due_tasks_around(|| while pool.run_next() {});
  };
  let heard = Heard::default();
  let machine = executor.try_spawn_user(timed_machine("it", 8, &clock, &heard), None).unwrap();
  for _ in 0..8 {
    executor.try_spawn_user(timed_machine("another", 1, &clock, &heard), None).unwrap();
  }
  [0, 20].into_iter().for_each(drive_at);
  let tables = locks.taken_by(|| executor.inner.with(|_| ()));

  machine.tell("0", machine.no_sender());
  let before = tables.count();
  assert!(pool.run_next(), "the message hands the pool a ticket");
  assert_eq!(tables.count() - before, 2, "one section enters the run frame and one leaves it");

  [60, 80, 100].into_iter().for_each(drive_at);
  let expected = BTreeMap::from([
    ((20, "it", "text"), 1),
    ((60, "another", "state timeout"), 8),
    ((80, "it", "state timeout"), 1),
    ((100, "another", "named timer"), 8),
    ((100, "it", "named timer"), 7),
  ]);
  assert_eq!(*heard.lock().unwrap(), expected, "only the timers it ended are silent");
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
  assert!(matches!(&*supervise.0, ManualTask::SystemGuardianSupervise(_)));
  guardian.tell("second", guardian.no_sender());
  assert!(nothing_runs(), "the message waits for the `Supervise`");
  run(supervise);
  assert!(!nothing_runs(), "the end of the turn lets the message run");
}

/// A system message takes none of the system's locks on its way to the list of
/// its mailbox, and the run it asks for takes none on its way to the pool, as
/// in Pekko's `systemDispatch` (`Dispatcher.scala:94-98`).
#[test]
fn a_system_message_takes_no_lock() {
  let (pool, locks) = (HeldPool::default(), Arc::new(SectionLocks::default()));
  let factory = Arc::clone(&locks) as Arc<dyn LockFactory>;
  let executor = pooled_executor("SystemMessageLocks", &Arc::new(ChannelBoundary::new()), &pool, factory);
  let actor = executor.try_spawn_user(Props::new(|| Counter(Arc::default())), None).unwrap();
  while pool.run_next() {}
  let mailbox = executor.mailbox_of(&actor).unwrap();

  let before = locks.count();
  assert!(Mailbox::system_send(&mailbox, SystemMessage::Suspend).is_ok());
  assert!(Mailbox::system_send(&mailbox, SystemMessage::Suspend).is_ok());
  assert_eq!(locks.count(), before, "sections of each lock of the system");

  assert!(pool.run_next(), "the first message hands the pool a ticket");
  assert_eq!(mailbox.suspend_count(), 2, "one run handles both messages");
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

/// Another thread calls into the system after a non-delivery fatal unwind has
/// left every call (`480-fatal-unwind-callback.yaml`). That call closes the
/// system although nobody asked for the end. The close raises the attention,
/// so the end of a call, which looks for what a close left only while it is
/// raised, misses no close.
#[cfg(feature = "test-support")]
#[test]
fn a_close_nobody_asked_for_raises_the_attention_and_completes_the_end() {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "EscapedDelivery")));
  let executor = Arc::new(Executor::new(root, Arc::new(ChannelBoundary::new())));
  let other = Arc::clone(&executor);

  let escaped = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
    Executor::lend(&executor, |executor| {
      drop(FatalOnUnwind::new(executor));
      thread::spawn(move || Executor::lend(&other, |_| ())).join().unwrap();
      panic!("the non-delivery unwind escapes");
    })
  }));

  assert!(escaped.is_err(), "the failure reaches the caller");
  assert!(executor.is_terminated(), "the other thread's call closes the system");
  assert!(executor.settle_attention.needs_settle(), "the close raises the attention");
  assert!(executor.termination_future().is_completed(), "the end is complete");
}

// #2612: A call of another thread between an escaped fatal delivery and its
// handler in `Executor::lend` must not close the system early without running
// `post_stop` on other actors and termination callbacks.
#[test]
fn other_thread_call_between_fatal_delivery_and_handler_preserves_post_stop_and_callbacks() {
  struct PostStopCounter(Arc<AtomicUsize>);
  impl Actor for PostStopCounter {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.0.fetch_add(1, Ordering::AcqRel);
      Ok(())
    }
  }

  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "EscapedDeliveryConcurrentCall")));
  let boundary: Arc<dyn ShardBoundary> = Arc::new(ChannelBoundary::new());
  let setup = ActorSystemSetup::empty();
  let parts = SystemParts::new("EscapedDeliveryConcurrentCall", &boundary, &setup, None);
  let executor = Arc::new_cyclic(|own| {
    let fatal = FatalErrorSettings::new(false);
    Executor::new_for_system(root, boundary, parts, None, fatal, &setup, None, own.clone(), None)
  });
  let post_stops = Arc::new(AtomicUsize::new(0));
  let callbacks = Arc::new(AtomicUsize::new(0));
  let ps = Arc::clone(&post_stops);
  let _other_actor = executor.try_spawn_user(Props::new(move || PostStopCounter(Arc::clone(&ps))), None).unwrap();
  executor.run_until_idle();
  let cb = Arc::clone(&callbacks);
  Executor::register_on_termination(&executor, move || {
    cb.fetch_add(1, Ordering::AcqRel);
  })
  .expect("callback registered");

  let other = Arc::clone(&executor);
  let other_saw_closed = Arc::new(AtomicBool::new(true));
  let other_closed = Arc::clone(&other_saw_closed);
  let escaped = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
    Executor::lend(&executor, |executor| {
      drop(FatalOnUnwind::delivery(executor));
      thread::spawn(move || {
        Executor::lend(&other, |e| {
          other_closed.store(e.is_terminated(), Ordering::Release);
        });
      })
      .join()
      .unwrap();
      panic!("the delivery escapes");
    })
  }));

  assert!(escaped.is_err(), "the failure reaches the caller");
  assert!(!other_saw_closed.load(Ordering::Acquire), "other thread must not shortcut-close before handler");
  assert!(executor.is_terminated(), "handler completes fatal shutdown");
  assert_eq!(post_stops.load(Ordering::Acquire), 1, "other actor must run post_stop");
  assert_eq!(callbacks.load(Ordering::Acquire), 1, "termination callback must run once");
}
