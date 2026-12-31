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

use crate::kernel::tests::{dilated, finishes_within, CondvarSignal};
use std::{
  boxed::Box,
  cell::{Cell, RefCell},
  panic::{self, AssertUnwindSafe},
  rc::Rc,
  string::String,
  sync::{mpsc, Arc},
  thread::{self, JoinHandle},
  thread_local,
  time::{Duration, Instant},
  vec,
  vec::Vec,
};

use super::{Borrowed, BorrowedRef, Entered, Identity, ReentrantCell, Suspended};
use crate::kernel::sync::SpinLockFactory;
use fraktor_actor_port::{execution_host, sync::LockFactory, ExecutionHost, PanicPayload, UniqueContextId, WakeSignal};

use core::{marker::PhantomData, mem};
use portable_atomic::Ordering;

mod reentrant_cell_mbt_test;

const PATIENCE: Duration = Duration::from_secs(5);
const WINDOW: Duration = Duration::from_millis(100);
const FAR_AWAY: Duration = Duration::from_secs(3600);

/// The host of the test binary, but each thread may give its waits a clock and
/// signals of its own, or lose its proof. It gives every thread the same name, or the
/// one that the thread asked for, which must not count (#3866).
struct StagedHost;

impl StagedHost {
  /// The number that the calling thread proves, if any.
  fn proven() -> Option<usize> {
    StagedHost.unique_context_id().map(|proof| proof.number())
  }
}

/// The clock and the signals of one thread's waits.
trait Waits {
  fn wait_time(&self) -> Option<Duration>;

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>>;
}

thread_local! {
  static HAS_PROOF: Cell<bool> = const { Cell::new(true) };
  static NAME: Cell<usize> = const { Cell::new(1) };
  static WAITS: RefCell<Option<Rc<dyn Waits>>> = const { RefCell::new(None) };
}

impl ExecutionHost for StagedHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    execution_host().catch(body)
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    execution_host().resume(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(NAME.get())
  }

  fn unique_context_id(&self) -> Option<UniqueContextId> {
    if HAS_PROOF.get() {
      execution_host().unique_context_id()
    } else {
      None
    }
  }

  fn random_u64(&self) -> u64 {
    execution_host().random_u64()
  }

  fn wait_time(&self) -> Option<Duration> {
    staged_waits().map_or_else(|| execution_host().wait_time(), |waits| waits.wait_time())
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    staged_waits().map_or_else(|| execution_host().new_wait_signal(), |waits| waits.new_wait_signal())
  }
}

/// What the calling thread gave its waits. A thread that ends has nothing any
/// more.
fn staged_waits() -> Option<Rc<dyn Waits>> {
  WAITS.try_with(|waits| waits.borrow().clone()).ok().flatten()
}

/// Gives the waits of the calling thread their clock and signals.
fn stage_waits(waits: Rc<dyn Waits>) {
  WAITS.set(Some(waits));
}

/// Leaves the calling thread without a proof, as on a host that cannot vouch
/// for its names.
fn go_unproven() {
  HAS_PROOF.set(false);
}

fn cell(value: Vec<u32>) -> ReentrantCell<Vec<u32>> {
  ReentrantCell::on_host(&StagedHost, SpinLockFactory.new_lock(), "reentrant_cell_test", value)
}

/// What the signal of a waiting thread sees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
  Asleep,
  Raised,
}

/// A signal that tells the test what it sees. A wait on it lasts until a raise,
/// however short the cell asks it to be, so that a raise that never comes shows.
struct TellingSignal {
  tell: mpsc::Sender<Seen>,
  signal: CondvarSignal,
}

impl WakeSignal for TellingSignal {
  fn notify(&self) {
    match self.tell.send(Seen::Raised) {
      | Ok(()) | Err(_) => {},
    }
    self.signal.notify();
  }

  fn wait(&self, _max: Duration) -> bool {
    match self.tell.send(Seen::Asleep) {
      | Ok(()) | Err(_) => {},
    }
    self.signal.wait(dilated(PATIENCE))
  }
}

/// A signal whose wait unwinds.
struct FailingSignal;

impl WakeSignal for FailingSignal {
  fn notify(&self) {}

  fn wait(&self, _max: Duration) -> bool {
    panic!("the wait fails");
  }
}

/// A clock that stands still, if there is one, and what makes a signal.
struct StillWaits<S> {
  clock: Option<Duration>,
  signal: S,
}

impl<S: Fn() -> Option<Box<dyn WakeSignal>>> Waits for StillWaits<S> {
  fn wait_time(&self) -> Option<Duration> {
    self.clock
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    (self.signal)()
  }
}

fn on_a_host(clock: Option<Duration>, signal: impl Fn() -> Option<Box<dyn WakeSignal>> + 'static) {
  stage_waits(Rc::new(StillWaits { clock, signal }));
}

fn telling(tell: &mpsc::Sender<Seen>) -> Box<dyn WakeSignal> {
  Box::new(TellingSignal { tell: tell.clone(), signal: CondvarSignal::new() })
}

/// Another thread that takes the lock, and tells the test what its signal sees
/// and which number stands on record while it holds the lock.
struct Waiting {
  seen: mpsc::Receiver<Seen>,
  holder: mpsc::Receiver<Option<usize>>,
  thread: JoinHandle<()>,
}

impl Waiting {
  fn for_entry(cell: &Arc<ReentrantCell<Vec<u32>>>) -> Self {
    Self::for_a_call(cell, ReentrantCell::enter)
  }

  fn for_a_call(
    cell: &Arc<ReentrantCell<Vec<u32>>>,
    enter: impl FnOnce(&ReentrantCell<Vec<u32>>) -> Entered<'_, Vec<u32>> + Send + 'static,
  ) -> Self {
    let cell = Arc::clone(cell);
    let (tell, seen) = mpsc::channel();
    let (hold, holder) = mpsc::channel();
    let thread = thread::spawn(move || {
      on_a_host(Some(Duration::ZERO), move || Some(telling(&tell)));
      let _entered = enter(&cell);
      let on_record = cell.holder.with(|holder| holder.context).expect("the lock is held");
      hold.send(on_record).expect("the test waits");
    });
    Self { seen, holder, thread }
  }

  #[track_caller]
  fn sees(&self, what: Seen) {
    assert_eq!(self.seen.recv_timeout(dilated(PATIENCE)), Ok(what));
  }

  /// The thread takes the lock, and leaves. Returns the number on record.
  #[track_caller]
  fn goes_on(self) -> Option<usize> {
    let on_record = self.holder.recv_timeout(dilated(PATIENCE)).expect("the waiting thread takes the lock");
    self.thread.join().expect("the waiting thread");
    on_record
  }
}

/// A number that no thread of the test has.
fn another_context() -> usize {
  StagedHost::proven().map_or(1, |me| me.wrapping_add(1))
}

#[test]
fn the_holder_enters_again_and_borrows_between_its_borrows() {
  let cell = cell(vec![1]);
  let outer = cell.enter();
  outer.borrow().push(2);
  {
    let inner = cell.enter();
    inner.borrow().push(3);
  }
  assert_eq!(*outer.borrow(), vec![1, 2, 3]);
  drop(outer);
  assert!(cell.try_take(1, Some(another_context())), "another context takes the lock after the outermost level");
}

#[test]
fn a_borrow_inside_a_live_borrow_panics() {
  let cell = cell(Vec::new());
  let outer = cell.enter();
  let borrowed = outer.borrow();
  let nested = panic::catch_unwind(AssertUnwindSafe(|| {
    let inner = cell.enter();
    inner.borrow().push(1);
  }));
  assert!(nested.is_err(), "a second borrow while one lives must panic");
  drop(borrowed);
  outer.borrow().push(2);
  assert_eq!(*outer.borrow(), vec![2]);
}

#[test]
fn suspend_while_a_shared_borrow_lives_panics_and_recovers() {
  let cell = cell(vec![1]);
  let outer = cell.enter();
  let shared = outer.borrow_ref();
  assert_eq!(*shared, vec![1]);
  let suspended = panic::catch_unwind(AssertUnwindSafe(|| {
    let inner = cell.enter();
    drop(inner.suspend());
  }));
  assert!(suspended.is_err(), "suspending while a shared borrow lives must panic");
  drop(shared);
  outer.borrow().push(2);
  assert_eq!(*outer.borrow(), vec![1, 2]);
  drop(outer);
  assert!(cell.try_take(1, Some(another_context())), "another context takes the lock after recovery");
}

#[test]
fn another_thread_waits_until_the_holder_leaves() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter();
  let (done_tx, done_rx) = mpsc::channel();
  let other = Arc::clone(&cell);
  let waiter = thread::spawn(move || {
    let entered = other.enter();
    entered.borrow().push(2);
    done_tx.send(()).expect("the test waits");
  });
  assert!(done_rx.recv_timeout(dilated(WINDOW)).is_err(), "the other thread must wait while the lock is held");
  held.borrow().push(1);
  drop(held);
  done_rx.recv_timeout(dilated(PATIENCE)).expect("the other thread enters once the holder leaves");
  waiter.join().expect("the other thread");
  assert_eq!(*cell.enter().borrow(), vec![1, 2]);
}

#[test]
fn suspend_frees_every_level_and_resume_takes_them_back() {
  let cell = Arc::new(cell(Vec::new()));
  let outer = cell.enter();
  let inner = cell.enter();
  let suspended = inner.suspend();
  let other = Arc::clone(&cell);
  let (entered_tx, entered_rx) = mpsc::channel();
  let entering = thread::spawn(move || {
    other.enter().borrow().push(1);
    entered_tx.send(()).expect("the test waits");
  });
  entered_rx.recv_timeout(dilated(PATIENCE)).expect("another thread enters while the lock is suspended");
  entering.join().expect("the other thread");
  let inner = suspended.resume();
  inner.borrow().push(2);
  drop(inner);
  let (done_tx, done_rx) = mpsc::channel();
  let late = Arc::clone(&cell);
  let waiter = thread::spawn(move || {
    late.enter().borrow().push(3);
    done_tx.send(()).expect("the test waits");
  });
  assert!(done_rx.recv_timeout(dilated(WINDOW)).is_err(), "the outer level is held again after resume");
  drop(outer);
  done_rx.recv_timeout(dilated(PATIENCE)).expect("the lock is free after the outer level");
  waiter.join().expect("the late thread");
  assert_eq!(*cell.enter().borrow(), vec![1, 2, 3]);
}

#[test]
fn a_suspended_wait_that_unwinds_gives_the_enclosing_levels_back() {
  let cell = Arc::new(cell(Vec::new()));
  let outer = cell.enter();
  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    let inner = cell.enter();
    let _suspended = inner.suspend();
    panic!("the wait unwinds");
  }));
  assert!(unwound.is_err());
  outer.borrow().push(1);
  let other = Arc::clone(&cell);
  let (done_tx, done_rx) = mpsc::channel();
  let waiter = thread::spawn(move || {
    other.enter().borrow().push(2);
    done_tx.send(()).expect("the test waits");
  });
  assert!(done_rx.recv_timeout(dilated(WINDOW)).is_err(), "the outer level is still held");
  drop(outer);
  done_rx.recv_timeout(dilated(PATIENCE)).expect("the lock is free after the outer level");
  waiter.join().expect("the other thread");
}

#[test]
fn a_context_the_host_names_enters_again_and_an_unnamed_one_does_not() {
  let named = cell(Vec::new());
  assert!(named.try_take(1, Some(7)));
  assert!(named.try_take(1, Some(7)), "the named holder enters again");
  assert!(!named.try_take(1, Some(8)), "another named context waits");
  let unnamed = cell(Vec::new());
  assert!(unnamed.try_take(1, None));
  assert!(!unnamed.try_take(1, None), "an unnamed context cannot be told from the holder, so it waits");
}

#[test]
fn a_level_given_back_by_a_context_that_does_not_hold_the_lock_panics() {
  let cell = cell(Vec::new());
  let outer = cell.enter();
  let inner = cell.enter();
  let suspended = inner.suspend();
  assert!(cell.try_take(1, Some(another_context())), "another context holds the lock while it is suspended");
  let given_back = panic::catch_unwind(AssertUnwindSafe(|| drop(outer)));
  assert!(given_back.is_err(), "the outer level is not this context's while the lock is suspended");
  mem::forget(suspended);
}

#[test]
fn a_waiting_context_sleeps_until_the_holder_raises_it() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter();
  let waiting = Waiting::for_entry(&cell);
  waiting.sees(Seen::Asleep);
  drop(held);
  waiting.sees(Seen::Raised);
  waiting.goes_on();
}

#[test]
fn a_waiting_context_goes_on_when_the_holder_unwinds() {
  let cell = Arc::new(cell(Vec::new()));
  let outer = cell.enter();
  let inner = cell.enter();
  let waiting = Waiting::for_entry(&cell);
  waiting.sees(Seen::Asleep);
  let unwound = panic::catch_unwind(AssertUnwindSafe(move || {
    let _levels = (inner, outer);
    panic!("the section fails");
  }));
  assert!(unwound.is_err(), "the panic itself propagates");
  waiting.sees(Seen::Raised);
  waiting.goes_on();
  assert!(!cell.is_held(), "nobody holds the lock after both");
}

#[test]
fn a_waiting_context_goes_on_when_the_holder_suspends_the_lock() {
  let cell = Arc::new(cell(Vec::new()));
  let outer = cell.enter();
  let inner = cell.enter();
  let waiting = Waiting::for_entry(&cell);
  waiting.sees(Seen::Asleep);
  let suspended = inner.suspend();
  waiting.sees(Seen::Raised);
  waiting.goes_on();
  drop(suspended.resume());
  assert!(cell.is_held(), "the outer level is held again");
  drop(outer);
  assert!(!cell.is_held(), "the outer level was the last one");
}

#[test]
fn a_wait_with_a_limit_ends_without_the_lock_and_leaves_the_line() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter();
  let other = Arc::clone(&cell);
  finishes_within(dilated(PATIENCE), "a wait with a limit", move || {
    let start = Instant::now();
    assert!(other.enter_within(dilated(WINDOW)).is_none(), "the lock is held for longer than the limit");
    assert!(start.elapsed() >= dilated(WINDOW), "the wait lasted for the limit");
  });
  assert!(cell.holder.with(|holder| holder.waiting.is_empty()), "nobody waits any more");
  drop(held);
  assert!(!cell.is_held(), "a context that gave up holds nothing");
}

#[test]
fn a_wait_with_a_limit_takes_the_lock_when_the_holder_leaves_in_time() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter();
  let other = Arc::clone(&cell);
  let (tell, seen) = mpsc::channel();
  let (enter, entered) = mpsc::channel();
  thread::spawn(move || {
    on_a_host(Some(Duration::ZERO), move || Some(telling(&tell)));
    enter.send(other.enter_within(WINDOW).is_some()).expect("the test waits");
  });
  assert_eq!(seen.recv_timeout(dilated(PATIENCE)), Ok(Seen::Asleep));
  drop(held);
  assert_eq!(entered.recv_timeout(dilated(PATIENCE)), Ok(true), "the lock came free before the limit");
}

#[test]
fn a_limit_does_not_matter_while_the_lock_is_free_or_held_by_the_caller() {
  let cell = cell(Vec::new());
  let outer = cell.enter_within(Duration::ZERO).expect("the lock is free");
  let inner = cell.enter_within(Duration::ZERO).expect("the caller holds the lock");
  inner.borrow().push(1);
  drop(inner);
  assert!(cell.is_held(), "the outer level is still held");
  drop(outer);
  assert!(!cell.is_held());
}

#[test]
fn a_wait_with_a_limit_ends_at_once_on_a_host_without_a_signal_or_a_clock() {
  let cell = Arc::new(cell(Vec::new()));
  let _held = cell.enter();
  for (host, clock, blocks) in
    [("a host that cannot block a caller", Some(Duration::ZERO), false), ("a host without a clock", None, true)]
  {
    let other = Arc::clone(&cell);
    finishes_within(dilated(PATIENCE), host, move || {
      on_a_host(clock, move || blocks.then(|| Box::new(CondvarSignal::new()) as Box<dyn WakeSignal>));
      assert!(other.enter_within(FAR_AWAY).is_none(), "nothing could end the wait at its limit");
    });
  }
}

#[test]
fn a_context_that_its_host_cannot_block_still_gets_in() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter();
  let other = Arc::clone(&cell);
  let (asked_tx, asked) = mpsc::channel();
  let (enter, entered) = mpsc::channel();
  thread::spawn(move || {
    on_a_host(None, move || {
      match asked_tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
      None
    });
    let _entered = other.enter();
    enter.send(()).expect("the test waits");
  });
  asked.recv_timeout(dilated(PATIENCE)).expect("the context finds the lock held and asks its host for a signal");
  drop(held);
  entered.recv_timeout(dilated(PATIENCE)).expect("the context enters once the holder leaves");
}

#[test]
fn a_wait_to_take_the_lock_back_that_unwinds_keeps_the_enclosing_levels() {
  let cell = Arc::new(cell(Vec::new()));
  let other = Arc::clone(&cell);
  let (tell, seen) = mpsc::channel();
  let (suspend, suspended) = mpsc::channel();
  let (hold, held) = mpsc::channel::<()>();
  let suspending = thread::spawn(move || {
    let first = Cell::new(true);
    on_a_host(Some(Duration::ZERO), move || {
      Some(if first.replace(false) { Box::new(FailingSignal) } else { telling(&tell) })
    });
    let outer = other.enter();
    let inner = other.enter().suspend();
    suspend.send(()).expect("the test waits");
    held.recv().expect("the test holds the lock");
    let unwound = panic::catch_unwind(AssertUnwindSafe(|| drop(inner.resume())));
    assert!(unwound.is_err(), "the failing wait unwinds");
    outer.borrow().push(1);
  });
  suspended.recv_timeout(dilated(PATIENCE)).expect("the lock is suspended");
  let entered = cell.enter();
  hold.send(()).expect("the other thread waits");
  assert_eq!(seen.recv_timeout(dilated(PATIENCE)), Ok(Seen::Asleep), "it waits for its enclosing level");
  drop(entered);
  suspending.join().expect("the enclosing level gives back what it holds");
  assert!(!cell.is_held());
}

#[test]
fn a_context_named_by_its_caller_enters_again_and_leaves_once_per_entry() {
  let cell = cell(Vec::new());
  let outer = cell.enter_as(Some(1));
  let inner = cell.try_enter_as(Some(1)).expect("the holder enters again");
  assert!(cell.try_enter_as(Some(2)).is_none(), "another context waits while the holder is inside");
  drop(inner);
  assert!(cell.try_enter_as(Some(2)).is_none(), "the holder still holds the lock after leaving the inner entry");
  drop(outer);
  assert!(cell.try_enter_as(Some(2)).is_some(), "the lock is free once the holder left every entry");
}

#[test]
fn a_context_named_by_its_caller_waits_until_the_holder_leaves() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter_as(Some(1));
  let waiting = Waiting::for_a_call(&cell, |cell| cell.enter_as(Some(2)));
  waiting.sees(Seen::Asleep);
  drop(held);
  waiting.sees(Seen::Raised);
  assert_eq!(waiting.goes_on(), Some(2));
}

#[test]
fn a_context_without_a_name_counts_as_another_one_than_the_holder() {
  let cell = cell(Vec::new());
  let held = cell.enter_as(None);
  assert!(cell.try_enter_as(None).is_none(), "nothing says that the caller is the holder");
  assert!(cell.try_enter_as(Some(1)).is_none(), "a context with a name waits for one without");
  drop(held);
  let _held = cell.try_enter_as(Some(1)).expect("leaving frees the lock");
  assert!(cell.try_enter_as(None).is_none(), "a context without a name waits for one with a name");
}

#[test]
fn a_context_that_its_host_does_not_vouch_for_waits_until_the_holder_leaves() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter();
  let waiting = Waiting::for_a_call(&cell, |cell| {
    go_unproven();
    cell.enter()
  });
  waiting.sees(Seen::Asleep);
  drop(held);
  waiting.sees(Seen::Raised);
  assert_eq!(waiting.goes_on(), None);
}

// Two contexts that both came with that number would else enter together.
#[test]
fn the_highest_number_names_no_context() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter_as(Some(usize::MAX));
  assert!(cell.try_enter_as(Some(usize::MAX)).is_none(), "the number does not name the holder");
  let waiting = Waiting::for_a_call(&cell, |cell| cell.enter_as(Some(usize::MAX)));
  waiting.sees(Seen::Asleep);
  drop(held);
  waiting.sees(Seen::Raised);
  assert_eq!(waiting.goes_on(), None, "the number does not stand on record");
}

#[test]
fn a_context_named_by_its_caller_fails_on_a_lock_of_another_one_when_its_host_cannot_block_it() {
  for context in [Some(2), None] {
    let cell = Arc::new(cell(Vec::new()));
    let _held = cell.enter_as(Some(1));
    let other = Arc::clone(&cell);
    let failed = thread::spawn(move || {
      on_a_host(None, || None);
      drop(other.enter_as(context));
    });
    let payload = failed.join().expect_err("waiting would spin");
    let message = payload.downcast_ref::<String>().map_or("", String::as_str);
    assert!(
      message.starts_with(
        "reentrant_cell_test is held by another execution context (a caller without a name counts as one), and the \
         execution host cannot block a caller"
      ),
      "{message}"
    );
  }
}

/// A host of safe code alone, which gives every thread the same name (#3866).
struct ForgingHost;

impl ExecutionHost for ForgingHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    execution_host().catch(body)
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    execution_host().resume(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn random_u64(&self) -> u64 {
    execution_host().random_u64()
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(CondvarSignal::new()))
  }
}

#[test]
fn two_threads_of_one_name_never_borrow_a_value_at_once() {
  let cell =
    ReentrantCell::on_host(&ForgingHost, SpinLockFactory.new_lock(), "reentrant_cell_test", Cell::new(0_usize));
  let held = cell.enter();
  let _borrowed: BorrowedRef<'_, Cell<usize>> = held.borrow_ref();

  let borrows_at_once = thread::scope(|scope| {
    let other = scope.spawn(|| {
      let entered = cell.enter_within(Duration::ZERO)?;
      let _borrowed = entered.borrow_ref();
      Some(cell.borrows.load(Ordering::SeqCst))
    });
    other.join().expect("the other thread")
  });

  assert_eq!(borrows_at_once, None, "the other thread got the value while this one had it");
}

#[test]
fn a_host_that_only_names_a_thread_lets_it_in_again_where_names_count() {
  let cell = |identity| ReentrantCell {
    identity,
    ..ReentrantCell::on_host(&ForgingHost, SpinLockFactory.new_lock(), "reentrant_cell_test", ())
  };
  for (identity, enters_again) in [(Identity::Word, true), (Identity::Proof, false)] {
    let cell = cell(identity);
    let _outer = cell.enter();
    assert_eq!(cell.enter_within(Duration::ZERO).is_some(), enters_again);
  }
}

#[test]
fn a_value_that_is_not_sync_has_no_entry_by_name() {
  trait NoEntryByName {
    fn enter_as(&self, _context: Option<usize>) {}

    fn try_enter_as(&self, _context: Option<usize>) {}
  }
  impl<T> NoEntryByName for ReentrantCell<T> {}

  let cell = ReentrantCell::on_host(&StagedHost, SpinLockFactory.new_lock(), "reentrant_cell_test", Cell::new(0_usize));
  let _held = cell.enter();
  // These are the calls of the trait above. The cell's own ones return an entry, or wait for ever.
  let ((), ()) = (cell.enter_as(None), cell.try_enter_as(None));
}

#[test]
fn guards_and_borrows_are_not_send_or_sync() {
  trait IsNotSend {
    const IS_SEND: bool = false;
  }
  impl<T: ?Sized> IsNotSend for T {}

  trait IsNotSync {
    const IS_SYNC: bool = false;
  }
  impl<T: ?Sized> IsNotSync for T {}

  struct SendCheck<T: ?Sized>(PhantomData<T>);
  impl<T: Send + ?Sized> SendCheck<T> {
    const IS_SEND: bool = true;
  }

  struct SyncCheck<T: ?Sized>(PhantomData<T>);
  impl<T: Sync + ?Sized> SyncCheck<T> {
    const IS_SYNC: bool = true;
  }

  const {
    assert!(SendCheck::<u32>::IS_SEND);
    assert!(SyncCheck::<u32>::IS_SYNC);

    assert!(!SendCheck::<Entered<'static, u32>>::IS_SEND);
    assert!(!SyncCheck::<Entered<'static, u32>>::IS_SYNC);
    assert!(!SendCheck::<Borrowed<'static, u32>>::IS_SEND);
    assert!(!SyncCheck::<Borrowed<'static, u32>>::IS_SYNC);
    assert!(!SendCheck::<BorrowedRef<'static, u32>>::IS_SEND);
    assert!(!SyncCheck::<BorrowedRef<'static, u32>>::IS_SYNC);
    assert!(!SendCheck::<Suspended<'static, u32>>::IS_SEND);
    assert!(!SyncCheck::<Suspended<'static, u32>>::IS_SYNC);
  }
}
