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

//! A reserved end waits for a task that a caller's drive has taken from the
//! run list (#2322), and for the next run that a thread has in hand when it
//! runs an actor of the calling-thread dispatcher (#2532). A fatal shutdown
//! waits for neither, because the thread that drives it can be the one that
//! holds the run back.
//!
//! Two threads drive a system without an executor. Its locks come from a
//! factory of this file, which stops a thread at the first moment when it holds
//! none of them and has done what the test waits for ([`StopPoint`]). Another
//! thread can look at the system only at such a moment.

use super::pooled_ticket_test::HeldPool;
use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue};
use crate::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use crate::kernel::tests::{CondvarSignal, StdLockFactory, UnwindCatcher};
use alloc::rc::Rc;
use core::cell::{Cell, RefCell};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::RawLock;
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::channel;

/// Where a thread stops once: at the first moment when it holds no lock of the
/// system and `due` holds. It runs `stop` there.
pub(super) struct StopPoint {
  due: Box<dyn Fn() -> bool>,
  stop: Box<dyn FnOnce()>,
}

impl StopPoint {
  /// Arms the stop of the calling thread, in place of the one it had.
  pub(super) fn arm(due: impl Fn() -> bool + 'static, stop: impl FnOnce() + 'static) {
    STOP.set(Some(Self { due: Box::new(due), stop: Box::new(stop) }));
  }

  /// Gives up the stop of the calling thread, if it has not come to it.
  pub(super) fn disarm() {
    drop(STOP.take());
  }
}

thread_local! {
  static STOP: RefCell<Option<StopPoint>> = const { RefCell::new(None) };
  /// The locks this thread holds, and the sections it has entered.
  static HELD: Cell<usize> = const { Cell::new(0) };
  static SECTIONS: Cell<usize> = const { Cell::new(0) };
}

struct WatchedLocks;

impl LockFactory for WatchedLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(WatchedLock(StdLockFactory.new_lock()))
  }
}

struct WatchedLock(Box<dyn RawLock>);

impl WatchedLock {
  fn enter() {
    HELD.set(HELD.get() + 1);
    SECTIONS.set(SECTIONS.get() + 1);
  }

  fn leave() {
    HELD.set(HELD.get() - 1);
    // The point is out of its slot while `due` runs, which takes locks too.
    let Some(point) = (HELD.get() == 0).then(|| STOP.take()).flatten() else {
      return;
    };
    if (point.due)() {
      (point.stop)();
    } else {
      STOP.set(Some(point));
    }
  }
}

// SAFETY: the inner lock keeps the contract. `enter` and `leave` run outside
// its section and never touch it.
unsafe impl RawLock for WatchedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    Self::enter();
    self.0.lock(section);
    Self::leave();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    Self::enter();
    let ran = self.0.try_lock(section);
    Self::leave();
    ran
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// The dispatcher that runs an actor on the thread that sends to it, and the
/// mailbox with a [`QueueThatTells`].
pub(super) const CALLING_THREAD: &str = "calling-thread";
const TELLS_WHEN_EMPTY: &str = "tells-when-empty";

thread_local! {
  /// What this thread does once its run of an actor finds a [`QueueThatTells`]
  /// empty.
  static WHEN_EMPTY: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// Lets the calling thread run `step` once its run of an actor
/// [`on the calling thread`](on_the_calling_thread) has looked for a message
/// for the last time, before the run gives the mailbox back.
pub(super) fn after_the_last_look(step: impl FnOnce() + 'static) {
  WHEN_EMPTY.set(Some(Box::new(step)));
}

struct QueuesThatTell;

impl MessageQueueFactory for QueuesThatTell {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    Arc::new(QueueThatTells(UnboundedQueue::new(locks)))
  }
}

struct QueueThatTells(UnboundedQueue);

impl MessageQueue for QueueThatTells {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.0.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    let envelope = self.0.dequeue();
    if let Some(step) = envelope.is_none().then(|| WHEN_EMPTY.take()).flatten() {
      step();
    }
    envelope
  }

  fn has_messages(&self) -> bool {
    self.0.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.0.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.0.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.0.closes_on_drain()
  }
}

/// `props` for an actor that runs on the thread that sends to it.
pub(super) fn on_the_calling_thread(props: Props) -> Props {
  props.with_dispatcher(CALLING_THREAD).with_mailbox(TELLS_WHEN_EMPTY)
}

struct Counter(Arc<AtomicUsize>);

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A system without an executor, so its callers drive it by hand. Its locks
/// stop a thread at its [`StopPoint`].
pub(super) fn hand_driven_executor(name: &str) -> Arc<Executor> {
  hand_driven_executor_on(name, Arc::new(ChannelBoundary::new()))
}

/// Such a system behind `boundary`.
pub(super) fn hand_driven_executor_on(name: &str, boundary: Arc<dyn ShardBoundary>) -> Arc<Executor> {
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignals)).with_lock_factory(Arc::new(WatchedLocks));
  let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
  let mut settings = DispatchSettings::new();
  settings
    .set_mailbox_kind(TELLS_WHEN_EMPTY, MailboxKind::Custom(Arc::new(QueuesThatTell), MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty()
    .with_setup(prerequisites)
    .with_setup(Dispatchers::new(vec![calling_thread]))
    .with_setup(settings);
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", name)));
  let catcher: Arc<dyn FailureCatcher> = Arc::new(UnwindCatcher);
  let parts = SystemParts::new(name, &boundary, &setup, Some(Arc::clone(&catcher)));
  Arc::new_cyclic(|own| {
    let fatal = FatalErrorSettings::new(false);
    Executor::new_for_system(root, boundary, parts, Some(catcher), fatal, &setup, None, own.clone(), None)
  })
}

/// A system without a failure catcher, so that a panic leaves its run as a fatal
/// error leaves Pekko's. Its default dispatcher runs on `pool`, or by hand.
pub(super) fn executor_without_catcher(name: &str, pool: Option<&HeldPool>) -> Arc<Executor> {
  executor_with_boundary(name, pool, Arc::new(ChannelBoundary::new()))
}

fn executor_with_boundary(name: &str, pool: Option<&HeldPool>, boundary: Arc<dyn ShardBoundary>) -> Arc<Executor> {
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignals)).with_lock_factory(Arc::new(WatchedLocks));
  let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
  let mut dispatchers = Dispatchers::new(vec![calling_thread]);
  if let Some(pool) = pool {
    dispatchers = dispatchers.with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
  }
  let setup = ActorSystemSetup::empty().with_setup(prerequisites).with_setup(dispatchers);
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", name)));
  let parts = SystemParts::new(name, &boundary, &setup, None);
  Arc::new_cyclic(|own| {
    let fatal = FatalErrorSettings::new(false);
    Executor::new_for_system(root, boundary, parts, None, fatal, &setup, None, own.clone(), None)
  })
}

pub(super) fn end_has_started(executor: &Executor) -> bool {
  executor.is_terminated() || executor.inner.with(|s| s.lifecycle.end().is_some())
}

/// Returns whether the calling thread is in a run frame.
pub(super) fn in_a_run_frame(executor: &Executor) -> bool {
  let context = executor.effective_context_key();
  executor.inner.with(|s| s.run_frames.iter().any(|(frame, _)| *frame == context))
}

/// A system that its callers drive by hand, and what its actors received.
struct Bench {
  executor: Arc<Executor>,
  received: Arc<AtomicUsize>,
}

impl Bench {
  fn new(name: &str) -> Self {
    Self { executor: hand_driven_executor(name), received: Arc::new(AtomicUsize::new(0)) }
  }

  /// Starts an actor below `/user` that counts its messages.
  fn actor(&self) -> ActorRef {
    self.start(|props| props)
  }

  /// Starts such an actor that runs on the thread that sends to it.
  fn actor_on_the_calling_thread(&self) -> ActorRef {
    self.start(on_the_calling_thread)
  }

  fn start(&self, placed: fn(Props) -> Props) -> ActorRef {
    let received = Arc::clone(&self.received);
    let props = Props::new(move || Counter(Arc::clone(&received)));
    let actor = self.executor.try_spawn_user(placed(props), None).unwrap();
    self.executor.run_until_idle();
    actor
  }

  fn received(&self) -> usize {
    self.received.load(Ordering::SeqCst)
  }
}

/// A message waits for an actor, and the end is reserved. One thread takes the
/// message's task with `drive` and stops. Another thread then drives the
/// system and finds the list empty.
fn the_end_waits_for_the_task_taken_by(name: &str, drive: fn(&Executor)) {
  let bench = Bench::new(name);
  let actor = bench.actor();
  actor.tell("message", actor.no_sender());
  bench.executor.reserve_termination();

  let (reached, stopped) = channel();
  let (release, go_on) = channel();
  let first = {
    let executor = Arc::clone(&bench.executor);
    thread::spawn(move || {
      let list = Arc::clone(&executor);
      StopPoint::arm(
        move || list.manual.is_empty(),
        move || {
          reached.send(()).expect("the test waits for the stop");
          go_on.recv().expect("the test lets the thread go on");
        },
      );
      drive(&executor);
    })
  };
  stopped.recv().expect("the first thread takes the last task");
  bench.executor.run_until_idle();
  let started_early = end_has_started(&bench.executor);
  release.send(()).expect("the first thread is stopped");
  let first = first.join();

  assert!(!started_early, "the end waits for the task the first thread has taken");
  first.expect("the first thread runs its task");
  assert_eq!(bench.received(), 1, "the actor handles the message that was queued before the end");
  assert!(end_has_started(&bench.executor), "the end starts after the task");
}

#[test]
fn a_reserved_end_waits_for_a_task_that_run_until_idle_has_taken() {
  the_end_waits_for_the_task_taken_by("RunUntilIdle", |executor| executor.run_until_idle());
}

#[test]
fn a_reserved_end_waits_for_a_task_that_run_end_until_idle_has_taken() {
  the_end_waits_for_the_task_taken_by("RunEndUntilIdle", |executor| executor.run_end_until_idle());
}

#[test]
fn a_reserved_end_waits_for_a_task_that_run_one_has_taken() {
  the_end_waits_for_the_task_taken_by("RunOne", |executor| assert!(executor.run_one(), "the thread runs the message"));
}

/// Notes each message, and whether the end of the system had started then.
struct Notes {
  executor: Weak<Executor>,
  handled: Arc<spin::Mutex<Vec<(&'static str, bool)>>>,
}

impl Actor for Notes {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text = message.downcast_ref::<&'static str>().expect("the test sends text");
    let started = end_has_started(&self.executor.upgrade().expect("the thread runs its system"));
    self.handled.lock().push((text, started));
    Ok(())
  }
}

/// One thread runs an actor of the calling-thread dispatcher. Its run has
/// looked for a message for the last time when it enqueues another message for
/// itself (giving it a next run in hand under per-thread calling-thread queues,
/// #2613) while another thread stops `/user`. The first thread takes the next
/// run by itself, and is in no run frame between the two (#2532).
#[test]
fn a_reserved_end_waits_for_the_next_run_that_a_calling_thread_has_in_hand() {
  let executor = hand_driven_executor("CallingThreadRun");
  let handled = Arc::new(spin::Mutex::new(Vec::new()));
  let (system, notes) = (Arc::downgrade(&executor), Arc::clone(&handled));
  let props = Props::new(move || Notes { executor: system.clone(), handled: Arc::clone(&notes) });
  let actor = executor.try_spawn_system_actor(on_the_calling_thread(props), "notes").unwrap();
  executor.run_until_idle();

  let (other_system, late) = (Arc::clone(&executor), actor.clone());
  after_the_last_look(move || {
    late.tell("late", late.no_sender());
    let other_thread = thread::spawn(move || {
      Executor::lend(&other_system, |executor| executor.stop(&executor.user_guardian().clone()));
      assert!(!end_has_started(&other_system), "the first thread runs the actor");
    });
    other_thread.join().expect("the other thread stops `/user`");
  });
  actor.tell("first", actor.no_sender());

  assert_eq!(*handled.lock(), [("first", false), ("late", false)], "both messages come before the end");
  Executor::lend(&executor, |executor| executor.run_until_idle());
  assert!(executor.is_terminated(), "the end follows the last run");
}

/// Sends to `actor`, which is [`on the calling thread`](on_the_calling_thread),
/// and lets its mailbox fail when the actor has handled the message. The failure
/// asks for a fatal shutdown, and the send catches it, as `sendMessage` does
/// (`actor/dungeon/Dispatch.scala:136-148,172-179`).
pub(super) fn fail_a_delivery(executor: &Executor, actor: &ActorRef) {
  after_the_last_look(|| panic::resume_unwind(Box::new("the mailbox fails on purpose")));
  let sent = panic::catch_unwind(AssertUnwindSafe(|| {
    Executor::lend(executor, |e| {
      let _frame = InRunGuard::try_enter(e);
      actor.tell("message", actor.no_sender());
    });
  }));
  assert!(sent.is_ok(), "the failure of the mailbox does not reach the sender");
}

/// Lets another thread [fail a delivery](fail_a_delivery) to `actor`.
fn fail_a_delivery_on_another_thread(executor: &Arc<Executor>, actor: &ActorRef) {
  let (executor, actor) = (Arc::clone(executor), actor.clone());
  thread::spawn(move || fail_a_delivery(&executor, &actor)).join().expect("the other thread sends its message");
}

/// Lets the calling thread give up the fatal shutdown that it drives, once the
/// drive has taken far more lock sections than it needs. Returns whether the
/// thread has given up.
fn give_up_an_endless_drive() -> Rc<Cell<bool>> {
  let (limit, given_up) = (SECTIONS.get() + 10_000, Rc::new(Cell::new(false)));
  let note = Rc::clone(&given_up);
  StopPoint::arm(
    move || SECTIONS.get() > limit,
    move || {
      note.set(true);
      panic!("the drive of the fatal shutdown does not end");
    },
  );
  given_up
}

/// A delivery fails on another thread while this one runs an actor of the
/// calling-thread dispatcher, so this thread drives the fatal shutdown when it
/// has left its frame. It has the next run of the actor in hand then, and only
/// this run can stop the actor.
#[test]
fn a_fatal_shutdown_does_not_wait_for_the_next_run_that_its_driver_has_in_hand() {
  let bench = Bench::new("FatalNextRun");
  let (own, failing) = (bench.actor_on_the_calling_thread(), bench.actor_on_the_calling_thread());

  let given_up = Rc::new(RefCell::new(None));
  let (executor, late, note) = (Arc::clone(&bench.executor), own.clone(), Rc::clone(&given_up));
  after_the_last_look(move || {
    late.tell("late", late.no_sender());
    fail_a_delivery_on_another_thread(&executor, &failing);
    assert!(!end_has_started(&executor), "the shutdown waits for the run of this thread");
    note.replace(Some(give_up_an_endless_drive()));
  });
  own.tell("first", own.no_sender());
  StopPoint::disarm();

  let given_up = given_up.take().expect("the run looks for the last time");
  assert!(!given_up.get(), "the driver waits for the run it has in hand itself");
  assert_eq!(bench.received(), 2, "the actor stops before it gets the late message");
  assert!(bench.executor.is_terminated(), "the end follows the last run");
}

/// The thread that drives the fatal shutdown has left the last run of its
/// actor, and still holds the lock of the actor's mailbox. Another thread has
/// sent to the actor, and waits for that lock with the run it has won.
#[test]
fn a_fatal_shutdown_does_not_wait_for_a_run_that_waits_for_its_driver() {
  let bench = Bench::new("FatalLockedMailbox");
  let (own, failing) = (bench.actor_on_the_calling_thread(), bench.actor_on_the_calling_thread());

  let waiting = Rc::new(RefCell::new(None));
  let (frames, executor, late, note) =
    (Arc::clone(&bench.executor), Arc::clone(&bench.executor), own.clone(), Rc::clone(&waiting));
  after_the_last_look(move || {
    fail_a_delivery_on_another_thread(&executor, &failing);
    StopPoint::arm(
      move || !in_a_run_frame(&frames),
      move || {
        assert_eq!(executor.reservations.live(), 0, "the run of this thread is over");
        let sender = thread::spawn(move || late.tell("late", late.no_sender()));
        while executor.reservations.live() == 0 {
          thread::yield_now();
        }
        note.replace(Some((sender, give_up_an_endless_drive())));
      },
    );
  });
  own.tell("first", own.no_sender());
  StopPoint::disarm();

  let (sender, given_up) = waiting.take().expect("the thread leaves the frame of its run");
  sender.join().expect("the other thread sends its message");
  assert!(!given_up.get(), "the driver waits for a run that waits for the driver");
  assert_eq!(bench.received(), 2, "the actor stops before it gets the late message");
  assert!(bench.executor.is_terminated(), "the end follows the last run");
}

/// The lock sections of one drive that runs one task for each of `actors`.
fn sections_of_a_drive_with(actors: usize) -> usize {
  let bench = Bench::new("DriveSections");
  let actors: Vec<_> = (0..actors).map(|_| bench.actor()).collect();
  for actor in &actors {
    actor.tell("message", actor.no_sender());
  }

  let before = SECTIONS.get();
  bench.executor.run_until_idle();
  let sections = SECTIONS.get() - before;

  assert_eq!(bench.received(), actors.len(), "the drive runs every task");
  sections
}

/// One driving thread pays nothing for the other one that is not there: a task
/// took 8 lock sections before the end waited for one that a drive has taken.
#[test]
fn a_task_of_a_single_driver_takes_no_more_lock_sections_than_before() {
  let per_task = sections_of_a_drive_with(2) - sections_of_a_drive_with(1);

  assert!(per_task <= 8, "{per_task} lock sections for a task");
}

// #2611: Messages waiting at the shard boundary for `/user` when a hand-driven
// system ends via `stop(&user)` or `terminate()`, or sent from `post_stop` of
// the last child of `/user`, must reach a `DeadLetter` subscriber below
// `/system`.
#[test]
fn hand_driven_user_boundary_messages_reach_system_dead_letter_subscriber() {
  use crate::kernel::actor::actor_system::ActorSystem;
  use crate::kernel::actor::dead_letter::DeadLetter;
  use crate::kernel::actor::supervision::FailureCause;
  use crate::kernel::event::EventClass;

  struct DeadLetterCounter(Arc<AtomicUsize>);
  impl Actor for DeadLetterCounter {
    fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.downcast_ref::<DeadLetter>().is_some() {
        self.0.fetch_add(1, Ordering::AcqRel);
      }
      Ok(())
    }
  }

  for use_terminate in [false, true] {
    for count in [1usize, 2, 3, 5] {
      let mut system =
        ActorSystem::with_setup("UserBoundaryDeadLetters", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
      let seen = Arc::new(AtomicUsize::new(0));
      let seen_actor = Arc::clone(&seen);
      let sub =
        system.system_actor_of(Props::new(move || DeadLetterCounter(Arc::clone(&seen_actor))), "dl-sub").unwrap();
      system.event_stream().subscribe(Some(sub), EventClass::of::<DeadLetter>());
      system.run_until_idle();
      let user = system.guardian();
      for i in 0..count {
        user.tell(i, user.no_sender());
      }
      if use_terminate {
        drop(system.terminate());
      } else {
        system.stop(&user);
      }
      system.run_until_idle();
      assert!(
        system.when_terminated().is_completed(),
        "system terminated (use_terminate={use_terminate}, count={count})"
      );
      assert_eq!(
        seen.load(Ordering::Acquire),
        count,
        "subscriber below /system must see all {count} DeadLetters (use_terminate={use_terminate})"
      );
    }
  }

  // Case 3: Last child of `/user` sends messages to `/user` from `post_stop`.
  struct PostStopSender {
    user: ActorRef,
    count: usize,
  }
  impl Actor for PostStopSender {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
    fn post_stop(&mut self) -> Result<(), ActorError> {
      for i in 0..self.count {
        self.user.tell(i, self.user.no_sender());
      }
      Ok(())
    }
  }
  let mut system =
    ActorSystem::with_setup("UserPostStopDeadLetters", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let seen = Arc::new(AtomicUsize::new(0));
  let seen_actor = Arc::clone(&seen);
  let user = system.guardian();
  let sub = system.system_actor_of(Props::new(move || DeadLetterCounter(Arc::clone(&seen_actor))), "dl-sub").unwrap();
  system.event_stream().subscribe(Some(sub), EventClass::of::<DeadLetter>());
  let _child = system.actor_of(Props::new(move || PostStopSender { user: user.clone(), count: 3 }));
  system.run_until_idle();
  drop(system.terminate());
  system.run_until_idle();
  assert!(system.when_terminated().is_completed());
  assert_eq!(seen.load(Ordering::Acquire), 3, "subscriber below /system must see DeadLetters sent from post_stop");

  // Case 4: Failure waiting for `/user` when `terminate()` is requested runs
  // `/user`'s supervision decision before `/user` stops.
  struct RestartCountingFailingActor {
    restarts: Arc<AtomicUsize>,
  }
  impl Actor for RestartCountingFailingActor {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Err(ActorError::message("boom"))
    }
    fn pre_restart(
      &mut self,
      _: &mut ActorContext<'_>,
      _: &FailureCause,
      _: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.restarts.fetch_add(1, Ordering::AcqRel);
      Ok(())
    }
  }
  let restarts = Arc::new(AtomicUsize::new(0));
  let restarts_actor = Arc::clone(&restarts);
  let mut system =
    ActorSystem::with_setup("UserFailureBeforeTerminate", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let child =
    system.actor_of(Props::new(move || RestartCountingFailingActor { restarts: Arc::clone(&restarts_actor) }));
  system.run_until_idle();
  child.tell("fail", child.no_sender());
  assert!(system.run_one());
  drop(system.terminate());
  system.run_until_idle();
  assert!(system.when_terminated().is_completed());
  assert_eq!(restarts.load(Ordering::Acquire), 1, "/user must decide queued failure before stopping");

  // Case 5: Continuously filled boundary still ends without waiting forever.
  let mut system =
    ActorSystem::with_setup("UserBoundaryFlood", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let flood_user = system.guardian();
  let flood_stop = Arc::new(AtomicBool::new(false));
  let flood_flag = Arc::clone(&flood_stop);
  let flood = thread::spawn(move || {
    while !flood_flag.load(Ordering::Acquire) {
      flood_user.tell("flood", flood_user.no_sender());
      thread::yield_now();
    }
  });
  drop(system.terminate());
  let mut steps = 0usize;
  while !system.when_terminated().is_completed() && steps < 2_000 {
    let _ = system.run_one();
    steps += 1;
  }
  flood_stop.store(true, Ordering::Release);
  flood.join().expect("flood thread stops");
  assert!(system.when_terminated().is_completed(), "system must terminate even under continuous boundary sends");
}

// #2639: `fatal_run_end_mbt_test` replays the order of the unwind on each path.
// Here the fatal error comes from the `Drop` of an actor.
#[test]
fn a_fatal_drop_ends_the_system_and_runs_the_termination_callback_once() {
  struct PanicOnDrop;
  impl Actor for PanicOnDrop {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }
  impl Drop for PanicOnDrop {
    fn drop(&mut self) {
      panic!("fatal drop");
    }
  }
  let bench = Bench::new("FatalRunEndCallbacks");
  let callbacks = Arc::new(AtomicUsize::new(0));
  let cb = Arc::clone(&callbacks);
  Executor::register_on_termination(&bench.executor, move || {
    cb.fetch_add(1, Ordering::AcqRel);
  })
  .expect("callback registered");
  let actor = bench.executor.try_spawn_user(Props::new(|| PanicOnDrop), None).unwrap();
  bench.executor.run_until_idle();
  Executor::lend(&bench.executor, |e| e.stop(&actor));
  let _ = panic::catch_unwind(AssertUnwindSafe(|| {
    Executor::drain(&bench.executor, |e| e.run_until_idle());
  }));
  assert!(bench.executor.is_terminated(), "system terminated after fatal drop");
  assert_eq!(callbacks.load(Ordering::Acquire), 1, "termination callback must run exactly once");
}

/// Four children of `/user` have failed, and the decider raises a fatal error
/// for the first and the third. `/user` still decides the others before it
/// stops, as each `Failed` waits ahead of `Terminate` (`Mailbox.scala:305-319`).
fn a_fatal_error_skips_no_waiting_failure(name: &str, pool: Option<&HeldPool>) {
  struct Failing(Arc<AtomicUsize>);
  impl Actor for Failing {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      self.0.fetch_add(1, Ordering::SeqCst);
      Err(ActorError::message("a failure on purpose"))
    }
  }
  struct Witness(Arc<AtomicUsize>);
  impl Actor for Witness {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.0.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }

  let executor = executor_without_catcher(name, pool);
  let drive = || match pool {
    | Some(pool) => pool.run_next(),
    | None => Executor::lend(&executor, |e| e.run_one()),
  };
  let asked = Arc::new(AtomicUsize::new(0));
  let decided = Arc::new(AtomicUsize::new(0));
  let failed = Arc::new(AtomicUsize::new(0));
  let (asks, decides, failures) = (Arc::clone(&asked), Arc::clone(&decided), Arc::clone(&failed));
  let system = Arc::downgrade(&executor);
  executor.set_guardian_strategy(SupervisorStrategy::default_strategy().with_decider(move |_, _| {
    let earlier = asks.fetch_add(1, Ordering::SeqCst);
    if earlier == 0 {
      // Another thread runs the children that a hand-driven system has not run
      // yet. Their failures wait for the turn of `/user`.
      let system = system.upgrade().expect("the system is there");
      thread::scope(|scope| {
        scope.spawn(|| {
          while failures.load(Ordering::SeqCst) < 4 {
            Executor::lend(&system, |e| e.run_one());
          }
        });
      });
    }
    assert!(earlier % 2 == 1, "a fatal error of the decider on purpose");
    decides.fetch_add(1, Ordering::SeqCst);
    Directive::Restart
  }));
  let post_stops = Arc::new(AtomicUsize::new(0));
  let stops = Arc::clone(&post_stops);
  executor.try_spawn_user(Props::new(move || Witness(Arc::clone(&stops))), None).unwrap();
  let callbacks = Arc::new(AtomicUsize::new(0));
  let calls = Arc::clone(&callbacks);
  Executor::register_on_termination(&executor, move || {
    calls.fetch_add(1, Ordering::SeqCst);
  })
  .expect("the callback is registered");
  let children = [(); 4].map(|()| {
    let failures = Arc::clone(&failed);
    executor.try_spawn_user(Props::new(move || Failing(Arc::clone(&failures))), None).unwrap()
  });
  for _ in 0..32 {
    drive();
  }
  for child in &children {
    child.tell("fail", child.no_sender());
  }
  let raised = (0..32).any(|_| panic::catch_unwind(AssertUnwindSafe(drive)).is_err());
  assert!(raised, "the first decision raises the error");
  assert_eq!(failed.load(Ordering::SeqCst), 4, "the four children have failed before the first error");
  for _ in 0..32 {
    drive();
  }
  assert_eq!(asked.load(Ordering::SeqCst), 4, "`/user` takes each failure once");
  assert_eq!(decided.load(Ordering::SeqCst), 2, "`/user` decides the second and the fourth");
  assert!(executor.is_terminated(), "the fatal error ends the system");
  assert_eq!(post_stops.load(Ordering::SeqCst), 1, "the other actor runs `post_stop`");
  assert_eq!(callbacks.load(Ordering::SeqCst), 1, "the termination callback runs");
}

#[test]
fn a_fatal_error_of_a_callers_drive_skips_no_waiting_failure() {
  a_fatal_error_skips_no_waiting_failure("FatalDriveFailures", None);
}

#[test]
fn a_fatal_error_of_a_ticket_skips_no_waiting_failure() {
  a_fatal_error_skips_no_waiting_failure("FatalTicketFailures", Some(&HeldPool::default()));
}

/// A boundary whose `poll` panics once it is broken. It gives up after many
/// calls, so that a drive that never stops fails the test and does not hang it.
struct BreakingBoundary {
  inner: ChannelBoundary,
  broken: AtomicBool,
  failed_polls: AtomicUsize,
}

impl ShardBoundary for BreakingBoundary {
  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    if self.broken.load(Ordering::SeqCst) {
      let earlier = self.failed_polls.fetch_add(1, Ordering::SeqCst);
      assert!(earlier >= 100, "the boundary fails on purpose");
    }
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }
}

/// The boundary fails before the drive of the end takes the failure that waits
/// for `/user`. The next round would fail in the same place, so the handler of
/// the fatal error closes the system instead.
#[test]
fn a_fatal_end_that_makes_no_progress_closes_the_system() {
  struct Failing;
  impl Actor for Failing {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Err(ActorError::message("a failure on purpose"))
    }
  }

  let boundary = Arc::new(BreakingBoundary {
    inner: ChannelBoundary::new(),
    broken: AtomicBool::new(false),
    failed_polls: AtomicUsize::new(0),
  });
  let executor =
    executor_with_boundary("FatalEndWithoutProgress", None, Arc::clone(&boundary) as Arc<dyn ShardBoundary>);
  let callbacks = Arc::new(AtomicUsize::new(0));
  let calls = Arc::clone(&callbacks);
  Executor::register_on_termination(&executor, move || {
    calls.fetch_add(1, Ordering::SeqCst);
  })
  .expect("the callback is registered");
  let children = [(); 2].map(|()| executor.try_spawn_user(Props::new(|| Failing), None).unwrap());
  executor.run_until_idle();
  let (system, breaking) = (Arc::downgrade(&executor), Arc::clone(&boundary));
  executor.set_guardian_strategy(SupervisorStrategy::default_strategy().with_decider(move |_, _| {
    assert!(!breaking.broken.load(Ordering::SeqCst), "another fatal error of the decider");
    let system = system.upgrade().expect("the system is there");
    thread::scope(|scope| {
      scope.spawn(|| {
        while !system.manual.has_pending_user_failures() {
          Executor::lend(&system, |e| e.run_one());
        }
      });
    });
    breaking.broken.store(true, Ordering::SeqCst);
    panic!("a fatal error of the decider on purpose");
  }));
  for child in &children {
    child.tell("fail", child.no_sender());
  }

  let raised = panic::catch_unwind(AssertUnwindSafe(|| Executor::lend(&executor, |e| e.run_until_idle())));

  assert!(raised.is_err(), "the fatal error reaches the caller");
  // The drive of the end asks the boundary once, and so does the close by force.
  assert_eq!(boundary.failed_polls.load(Ordering::SeqCst), 2, "the drive of the end is not tried again");
  assert!(executor.is_terminated(), "the fatal error ends the system");
  assert_eq!(callbacks.load(Ordering::SeqCst), 1, "the termination callback runs");
}

// #2658: A panic leaving a calling-thread run on the thread of an external
// sender must release the actor's `ctdLock`, return the panic to the sender,
// and leave the system open (`CallingThreadDispatcher.scala:258-338`,
// `ActorSystem.scala:875-898,926-927`). When the sender is itself an actor
// inside a system run, the system still terminates fatally.
#[test]
fn calling_thread_sender_panic_leaves_system_open_and_releases_lock() {
  // 1. External sender on a system without a failure catcher: panic reaches
  // the sender, lock is released, and the system stays open.
  let executor = executor_without_catcher("CallingThreadSenderPanic", None);

  struct PanicOnce {
    should_panic: Arc<AtomicBool>,
    received: Arc<AtomicUsize>,
  }
  impl Actor for PanicOnce {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      assert!(!self.should_panic.swap(false, Ordering::AcqRel), "calling-thread sender panic");
      self.received.fetch_add(1, Ordering::AcqRel);
      Ok(())
    }
  }

  let should_panic = Arc::new(AtomicBool::new(true));
  let received = Arc::new(AtomicUsize::new(0));
  let actor = executor
    .try_spawn_user(
      Props::new({
        let should_panic = Arc::clone(&should_panic);
        let received = Arc::clone(&received);
        move || PanicOnce { should_panic: Arc::clone(&should_panic), received: Arc::clone(&received) }
      })
      .with_dispatcher(CALLING_THREAD),
      None,
    )
    .unwrap();
  executor.run_until_idle();

  let panicked = panic::catch_unwind(AssertUnwindSafe(|| {
    actor.tell("boom", actor.no_sender());
  }));
  assert!(panicked.is_err(), "panic must reach the external sender");
  assert!(!executor.is_terminated(), "system must stay open after external sender panic");
  assert!(!executor.fatal.load(Ordering::Acquire), "system must not be marked fatal");

  // Another thread can immediately send to the same actor (ctdLock was released).
  let actor_other = actor.clone();
  thread::spawn(move || {
    actor_other.tell("after", actor_other.no_sender());
  })
  .join()
  .expect("ctdLock must be released before panic reaches sender");
  assert_eq!(received.load(Ordering::Acquire), 1, "actor continues serving after external sender panic");

  // 2. Sender is itself an actor inside a system run: system still terminates fatally.
  struct ForwardingSender(ActorRef);
  impl Actor for ForwardingSender {
    fn receive(&mut self, _: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
      self.0.tell(msg, self.0.no_sender());
      Ok(())
    }
  }
  should_panic.store(true, Ordering::Release);
  let sender_actor = executor.try_spawn_user(Props::new(move || ForwardingSender(actor.clone())), None).unwrap();
  executor.run_until_idle();
  sender_actor.tell("trigger", sender_actor.no_sender());
  let _ = panic::catch_unwind(AssertUnwindSafe(|| {
    Executor::drain(&executor, |e| e.run_until_idle());
  }));
  assert!(executor.is_terminated(), "fatal panic inside a system run must still terminate the system");
}
