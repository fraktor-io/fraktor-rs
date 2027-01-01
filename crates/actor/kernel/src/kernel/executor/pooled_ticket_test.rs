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
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::pool::DispatcherPool;
use crate::kernel::dispatch::RunLimits;
use crate::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use crate::kernel::tests::{CondvarSignal, SectionLocks, StdLockFactory, UnwindCatcher};
use alloc::boxed::Box;
use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, WakeSignal,
  WakeSignalFactory,
};

type Tasks = Arc<Mutex<VecDeque<Runnable>>>;

/// What a [`HeldPool`] does with its next ticket.
pub(super) enum Handling {
  Keep,
  Refuse,
  /// Calls the test back and refuses the ticket then.
  RefuseAfter(Box<dyn FnOnce() + Send>),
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
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let handling = self.next.lock().unwrap().pop_front();
    match handling {
      | None | Some(Handling::Keep) => self.tasks.lock().unwrap().push_back(task),
      | Some(Handling::Refuse) => return Err(RejectedExecution::new(task).into()),
      | Some(Handling::RefuseAfter(call)) => {
        call();
        return Err(RejectedExecution::new(task).into());
      },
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

/// A run that waits in the list of the system and not in its mailbox, because
/// its actor is not in the table of the system yet. The default dispatcher's
/// executor is owed a ticket for it. The mailbox has no cell, so it must close
/// before the run is taken.
pub(super) fn listed_run(tables: &SharedTables) -> (Arc<Mailbox<ActorCell>>, ManualTask<ActorCell>) {
  let slot = tables.manual.pool().and_then(DispatcherPool::default_slot);
  assert!(slot.is_some(), "the default dispatcher runs on a pool");
  let (limits, manual) = (RunLimits::new(Throughput::new(1)), Arc::downgrade(&tables.manual));
  let queue = Arc::new(UnboundedQueue::new(&StdLockFactory));
  let mailbox = Arc::new(
    Mailbox::for_actor(queue, limits, manual, Arc::new(|_, _| {}))
      .with_pool_slot(slot)
      .with_reservations(Arc::clone(&tables.reservations)),
  );
  assert!(tables.reservations.try_acquire(), "the system accepts a listed run");
  let run = MailboxRun::new(Arc::clone(&mailbox));
  (mailbox, ManualTask::Run(run))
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
  executor.start_guardians();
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
    Executor::new_for_system(
      SystemProvider::local(root),
      shard,
      parts,
      Some(catcher),
      fatal,
      &setup,
      guardian,
      own.clone(),
      None,
    )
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
  assert_eq!(tables.count() - before, 0, "a normal mailbox turn takes no executor-table lock");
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
        Ok(Some(FsmState::stay()))
      },
    );
    for name in 0..named {
      machine
        .start_single_timer(&format!("{name}"), Message::new(()), Duration::from_millis(90))
        .expect("the scheduler takes the timer");
    }
    machine.initialize(context).expect("the machine enters its first state");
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
  assert_eq!(tables.count() - before, 0, "timer arms and cancels take no executor-table lock");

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

/// `/system` is an actor with its own mailbox on the internal dispatcher.
/// While a thread runs its mailbox turn, both a `Supervise` system message and
/// an ordinary message wait in that mailbox and run one at a time
/// (`Mailbox.scala:226-275`, `ActorRefProvider.scala:320-378`).
#[test]
fn a_supervise_and_a_message_for_the_system_guardian_run_one_at_a_time() {
  let pool = HeldPool::default();
  let internal = HeldPool::default();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(internal.clone()), Throughput::new(5));
  let executor =
    executor_with("SuperviseTurn", &Arc::new(ChannelBoundary::new()), dispatchers, Arc::new(StdLockFactory));
  while internal.run_next() || pool.run_next() {}
  let guardian = executor.system_guardian.clone();
  let mailbox = executor.mailbox_of(&guardian).expect("/system has a mailbox");

  guardian.tell("first", guardian.no_sender());
  assert_eq!(internal.held(), 1, "the ordinary message schedules /system on internal-dispatcher");
  let received = Arc::new(AtomicUsize::new(0));
  executor.try_spawn_system_actor(Props::new(move || Counter(Arc::clone(&received))), "child").unwrap();
  // `/system` is already scheduled, so `Supervise` queues in its system queue without double-scheduling.
  assert_eq!(internal.held(), 1, "the Supervise shares the scheduled mailbox run");
  assert!(
    mailbox.queued_system_messages().iter().any(|msg| matches!(msg, SystemMessage::Supervise { .. })),
    "Supervise waits in /system's system queue"
  );
  assert!(internal.run_next(), "one mailbox turn handles Supervise and the ordinary message in order");
  assert!(mailbox.queued_system_messages().is_empty(), "Supervise was processed");
  assert_eq!(mailbox.number_of_messages(), 0, "the ordinary message was processed");
}

/// A system message takes none of the system's locks on its way to the list of
/// its mailbox, as in Pekko's `systemDispatch` (`Dispatcher.scala:94-98`). The run
/// that the first one asks for takes none either, because the mailbox knows its
/// executor since its first hand-over (`Dispatcher.scala:62-65, 146-171`, #101).
#[test]
fn a_system_message_takes_no_lock_of_the_system() {
  let (pool, locks) = (HeldPool::default(), Arc::new(SectionLocks::default()));
  let factory = Arc::clone(&locks) as Arc<dyn LockFactory>;
  let executor = pooled_executor("SystemMessageLocks", &Arc::new(ChannelBoundary::new()), &pool, factory);
  let actor = executor.try_spawn_user(Props::new(|| Counter(Arc::default())), None).unwrap();
  while pool.run_next() {}
  let mailbox = executor.mailbox_of(&actor).unwrap();

  let before = locks.count();
  assert!(Mailbox::system_send(&mailbox, SystemMessage::Suspend).is_ok());
  assert_eq!(locks.count(), before, "the mailbox knows its executor");
  let before = locks.count();
  assert!(Mailbox::system_send(&mailbox, SystemMessage::Suspend).is_ok());
  assert_eq!(locks.count(), before, "a message to a mailbox whose run waits");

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

/// Calling `begin_termination` inside a receive sends `Terminate` to `/user`,
/// so termination cascades through the guardians once the internal dispatcher
/// runs.
#[test]
fn a_ticket_starts_the_end_its_own_run_asked_for() {
  let pool = HeldPool::default();
  let executor = pooled_executor("EndInsideRun", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StdLockFactory));
  let system = Arc::downgrade(&executor);
  let actor = executor.try_spawn_user(Props::new(move || EndsTheSystem(Weak::clone(&system))), None).unwrap();
  while pool.run_next() {}

  actor.tell("end", actor.no_sender());
  assert!(pool.run_next(), "the message hands the pool a ticket");

  assert!(executor.settle_attention.is_end_raised(), "the actor asked for the end of the system");
}

/// Observe the last wake before the worker returns to the pool, at the point
/// where the caller can finish dropping the system.
#[derive(Clone)]
struct LastWake {
  executor: Weak<Executor>,
  owners: Arc<AtomicUsize>,
}

impl LastWake {
  fn new(executor: &Arc<Executor>) -> Self {
    Self { executor: Arc::downgrade(executor), owners: Arc::new(AtomicUsize::new(0)) }
  }

  fn register(&self) {
    let executor = self.executor.upgrade().expect("the caller still holds the executor");
    executor.reservations().register(&(Arc::new(self.clone()) as Arc<dyn WakeSignal>));
  }

  fn assert_released(&self) {
    assert_eq!(self.owners.load(Ordering::SeqCst), 1, "the pool still holds the executor at the last wake");
  }
}

impl WakeSignal for LastWake {
  fn notify(&self) {
    let executor = self.executor.upgrade().expect("the caller still holds the executor");
    if executor.reservations().live() == 0 {
      drop(executor);
      self.owners.store(self.executor.strong_count(), Ordering::SeqCst);
    } else {
      self.register();
    }
  }

  fn wait(&self, _: Duration) -> bool {
    panic!("the caller observes the wake without sleeping")
  }
}

#[test]
fn the_last_wake_leaves_only_the_caller_holding_the_executor() {
  let pool = HeldPool::default();
  let executor = pooled_executor("LastWake", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StdLockFactory));
  while pool.run_next() {}
  let wake = LastWake::new(&executor);
  let callback = wake.clone();
  Executor::register_on_termination(&executor, move || callback.register()).expect("register termination callback");

  // Let the pool finish termination while a shutdown continuation is still on the stack.
  let tickets = pool.clone();
  executor
    .internal_task_executor()
    .execute(Box::new(move || while tickets.run_next() {}))
    .expect("the internal dispatcher accepts the continuation");
  executor.begin_termination();
  while pool.run_next() {}
  assert!(executor.termination_future().is_completed());
  wake.assert_released();
}

#[test]
fn a_mailbox_closed_during_its_run_releases_the_link_before_the_last_wake() {
  struct ForceClose(LastWake);

  impl Actor for ForceClose {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      self.0.register();
      self.0.executor.upgrade().expect("the actor is running").force_release();
      Ok(())
    }
  }

  let pool = HeldPool::default();
  let executor = pooled_executor("CloseInRun", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StdLockFactory));
  let wake = LastWake::new(&executor);
  let on_close = wake.clone();
  let actor = executor.try_spawn_user(Props::new(move || ForceClose(on_close.clone())), None).unwrap();
  while pool.run_next() {}
  actor.tell("close", actor.no_sender());
  while pool.run_next() {}
  assert!(executor.termination_future().is_completed());
  wake.assert_released();
}

/// When a mailbox finishes one run with more messages waiting (`RunOutcome::Again`),
/// it puts its cell back first and then hands the next ticket to the pool. A pool
/// that unwinds on that hand-over reaches its thread with the cell already returned.
#[test]
fn a_hand_over_that_unwinds_at_the_end_of_a_run_ends_the_system() {
  let pool = HeldPool::default();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(1))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(1));
  let executor =
    executor_with("HandOverUnwinds", &Arc::new(ChannelBoundary::new()), dispatchers, Arc::new(StdLockFactory));
  let actor = executor.try_spawn_user(Props::new(|| Counter(Arc::default())), None).unwrap();
  while pool.run_next() {}

  actor.tell("first", actor.no_sender());
  actor.tell("second", actor.no_sender());
  let mailbox = executor.mailbox_of(&actor).unwrap();
  let run_is_over = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&run_is_over);
  let unwind = Handling::Call(Box::new(move || {
    seen.store(mailbox.has_cell(), Ordering::SeqCst);
    panic!("the pool fails (expected)");
  }));
  pool.next.lock().unwrap().push_back(unwind);
  let escaped = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| pool.run_next()));
  while pool.run_next() {}

  assert!(run_is_over.load(Ordering::SeqCst), "the cell is back in the mailbox before the next ticket unwinds");
  assert!(escaped.is_err(), "the failure of the pool reaches its thread");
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
    Executor::new_for_system(SystemProvider::local(root), boundary, parts, None, fatal, &setup, None, own.clone(), None)
  });
  executor.start_guardians();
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
      drop(FatalTerminateOnUnwind::new(executor));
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
  executor.run_until_idle();
  assert!(executor.is_terminated(), "the next drive completes the fatal shutdown");
  assert_eq!(post_stops.load(Ordering::Acquire), 1, "other actor must run post_stop");
  assert_eq!(callbacks.load(Ordering::Acquire), 1, "termination callback must run once");
}
