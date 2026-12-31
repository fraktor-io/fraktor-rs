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

//! A cell whose lock the holder can take again, and whose value the holder
//! borrows for one call at a time.

use alloc::{boxed::Box, vec::Vec};
use core::{
  cell::UnsafeCell,
  hint,
  marker::PhantomData,
  mem::{self, ManuallyDrop},
  ops::{ControlFlow, Deref, DerefMut},
  time::Duration,
};

use fraktor_actor_port::{execution_host, sync::RawLock, ExecutionHost, WakeSignal};
use portable_atomic::{AtomicIsize, Ordering};

use super::{Arc, LockCell, OwnerRecord};

#[cfg(test)]
#[path = "reentrant_cell_test.rs"]
mod tests;

/// The longest one sleep of a waiting context, which looks at the lock and
/// sleeps again after it. A signal on a clock with a range, such as `Instant`,
/// cannot take a sleep as long as any limit.
const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// The signal that one waiting context sleeps on.
type LeaveSignal = Arc<dyn WakeSignal>;

/// A value behind a lock that the execution context holding it can take
/// again, as Java's `ReentrantLock` (#1767).
///
/// Pekko takes such a lock, or the monitor of an object, where it calls code
/// that may come back to it: in `BoundedBlockingQueue`
/// (`util/BoundedBlockingQueue.scala:46`), in `LoggingBus`
/// (`event/Logging.scala:51`) and in `Switch` (`util/LockUtil.scala:24-133`).
///
/// The [`LockCell`] inside holds only who holds the lock, how many times,
/// and who waits; it moves those and runs nothing else (invariant I16). The
/// value lives outside it, and the holder reaches it through
/// [`Entered::borrow`] (exclusive `&mut T`) or [`Entered::borrow_ref`] (shared
/// `&T`). Multiple shared borrows may coexist re-entrantly on the holding
/// context, while an exclusive borrow forbids any other live borrow and panics
/// rather than aliasing. The holder calls other code (a drain target, a
/// condition) between borrows, and that code may enter again and borrow.
///
/// A context that finds the lock held by another one sleeps on a signal of
/// the execution host (`ExecutionHost::new_wait_signal`) and stands in line.
/// It looks at the lock and joins the line in one section, so that no holder
/// leaves between the two without seeing it. Whoever frees the lock raises
/// the first in line. That one stays there until it takes the lock or gives
/// up, and a context that comes along may take the free lock before it, as
/// with Pekko's `new ReentrantLock(false)`.
///
/// The holder is let in again when it proves who it is
/// (`ExecutionHost::unique_context_id`), since it may share the value with the
/// levels further out. A lock whose value is `Sync` can also take the host's or
/// the caller's word for it ([`by_name`](Self::by_name),
/// [`enter_as`](Self::enter_as)): nothing checks that word, and a wrong one lets
/// two contexts in together (#3866).
///
/// A context without a proof, or without a name where the word counts, is
/// another one than the holder, whoever that is. It cannot enter again: it
/// waits as every other context does, for itself if it holds the lock.
pub(crate) struct ReentrantCell<T> {
  host: &'static dyn ExecutionHost,
  identity: Identity,
  holder: LockCell<Holder>,
  name: &'static str,
  /// Borrow state of `value`: `0` unborrowed, `> 0` shared readers, `-1` exclusive writer.
  borrows: AtomicIsize,
  value: UnsafeCell<T>,
}

/// What tells the lock which context calls.
enum Identity {
  /// The host's proof, `ExecutionHost::unique_context_id`.
  Proof,
  /// The host's word, `ExecutionHost::context_id`. Only for a value that is `Sync`.
  Word,
}

/// Who holds the lock (`Some(context)`; `Some(None)` for a context without a
/// name), how many times, and the signals of those that wait, first come
/// first.
struct Holder {
  context: Option<Option<usize>>,
  depth: usize,
  waiting: Vec<LeaveSignal>,
}

impl Holder {
  /// Takes the lock `levels` times for `context` when it is free or held by
  /// that same context, and returns whether it did. A context without a name
  /// (`None`) is never the same as the holder.
  fn let_in(&mut self, levels: usize, context: Option<usize>) -> bool {
    match self.context {
      | None => {
        self.context = Some(context);
        self.depth = levels;
        true
      },
      | Some(Some(held)) if context == Some(held) => {
        self.depth += levels;
        true
      },
      | Some(_) => false,
    }
  }

  /// The signal to raise: the first in line, once the lock is free.
  fn next(&self) -> Option<LeaveSignal> {
    if self.context.is_some() {
      return None;
    }
    self.waiting.first().cloned()
  }

  /// Takes `signal` out of the line, for the caller to drop outside the lock.
  fn step_out(&mut self, signal: &LeaveSignal) -> Option<LeaveSignal> {
    let at = self.waiting.iter().position(|waiting| Arc::ptr_eq(waiting, signal))?;
    Some(self.waiting.remove(at))
  }
}

/// Raises `next`, outside the lock that named it.
fn raise(next: Option<LeaveSignal>) {
  if let Some(signal) = next {
    signal.notify();
  }
}

// SAFETY: the value moves with the cell, so the cell may move to another
// thread when the value may.
unsafe impl<T: Send> Send for ReentrantCell<T> {}

// SAFETY: a shared cell reaches the value only through `Entered::borrow` and
// `Entered::borrow_ref`. `borrows` lets either any number of `&T` or one `&mut T`
// live, whoever entered, and a borrow acquires what the ones before it released.
// So a `&mut T` goes from one thread to the next, which `T: Send` allows.
//
// The `&T` that live together are on one thread, unless `T` is `Sync`. If it is not,
// `by_name`, `enter_as` and `try_enter_as` do not exist, and the lock lets a caller in
// beside the holder only for a `UniqueContextId` with the holder's number. No two living
// contexts have one (`UniqueContextId::new`), and `Entered`, `Suspended`, `Borrowed` and
// `BorrowedRef` are `!Send` and `!Sync`, so they end with the context that took them. The
// word of a safe host or caller never decides (#3866). A context that suspended the lock
// borrows from no other level of its own until it has the lock back (`Entered::suspend`).
unsafe impl<T: Send> Sync for ReentrantCell<T> {}

impl<T> ReentrantCell<T> {
  /// Puts `value` behind `lock`, under `name`, which the panics of the cell
  /// show.
  pub(crate) fn new(lock: Box<dyn RawLock>, name: &'static str, value: T) -> Self {
    Self::on_host(execution_host(), lock, name, value)
  }

  /// A cell as [`new`](Self::new) makes, whose callers `host` identifies and
  /// puts to sleep.
  fn on_host(host: &'static dyn ExecutionHost, lock: Box<dyn RawLock>, name: &'static str, value: T) -> Self {
    Self {
      host,
      identity: Identity::Proof,
      holder: LockCell::new(lock, name, Holder { context: None, depth: 0, waiting: Vec::new() }),
      name,
      borrows: AtomicIsize::new(0),
      value: UnsafeCell::new(value),
    }
  }

  /// Takes the lock once more: at once when the caller's context holds it,
  /// else when the lock is free. A caller that its host cannot block spins
  /// until then.
  pub(crate) fn enter(&self) -> Entered<'_, T> {
    let context = self.caller();
    self.take(1, context);
    self.entered(context)
  }

  /// Takes the lock once more as [`enter`](Self::enter) does, but waits no
  /// longer than `limit`, and returns `None` when another context holds the
  /// lock until then. Returns `None` at once when the host has no clock to
  /// end the wait with or cannot block the caller.
  pub(crate) fn enter_within(&self, limit: Duration) -> Option<Entered<'_, T>> {
    let context = self.caller();
    if !self.try_take(1, context) {
      // A limit that the clock cannot reach is none.
      let deadline = self.host.wait_time()?.checked_add(limit);
      if !self.wait_in_line(self.host.new_wait_signal()?, 1, context, deadline) {
        return None;
      }
    }
    Some(self.entered(context))
  }

  /// Returns whether some context holds the lock.
  pub(crate) fn is_held(&self) -> bool {
    self.holder.with(|holder| holder.context.is_some())
  }

  /// The number of the caller's context, if the host tells one that counts.
  fn caller(&self) -> Option<usize> {
    OwnerRecord::named(match self.identity {
      | Identity::Proof => self.host.unique_context_id().map(|proof| proof.number()),
      | Identity::Word => self.host.context_id(),
    })
  }

  /// One level that `context` has just taken.
  fn entered(&self, context: Option<usize>) -> Entered<'_, T> {
    Entered { cell: self, context, on_this_thread: PhantomData }
  }

  /// Takes the lock `levels` times for `context`, waiting while another
  /// context holds it.
  fn take(&self, levels: usize, context: Option<usize>) {
    if self.try_take(levels, context) {
      return;
    }
    if let Some(signal) = self.host.new_wait_signal() {
      self.wait_until_let_in(signal, levels, context);
      return;
    }
    while !self.try_take(levels, context) {
      hint::spin_loop();
    }
  }

  /// Takes the lock `levels` times for `context` if it lets that context in
  /// now, and returns whether it did.
  fn try_take(&self, levels: usize, context: Option<usize>) -> bool {
    self.holder.with(|holder| holder.let_in(levels, context))
  }

  /// Waits in line as [`wait_in_line`](Self::wait_in_line) does, for as long
  /// as it takes.
  fn wait_until_let_in(&self, signal: Box<dyn WakeSignal>, levels: usize, context: Option<usize>) {
    let entered = self.wait_in_line(signal, levels, context, None);
    assert!(entered, "a wait without a limit ends with the lock");
  }

  /// Sleeps on `signal` until the lock lets `context` in `levels` times, or
  /// until `deadline` if there is one, and returns whether the lock is taken.
  fn wait_in_line(
    &self,
    signal: Box<dyn WakeSignal>,
    levels: usize,
    context: Option<usize>,
    deadline: Option<Duration>,
  ) -> bool {
    let mut place = Place { cell: self, signal: Arc::from(signal), in_line: false };
    loop {
      match place.look(levels, context, self.time_left(deadline)) {
        | ControlFlow::Break(entered) => return entered,
        | ControlFlow::Continue(left) => place.signal.wait(left),
      };
    }
  }

  /// How long a wait until `deadline`, a reading of the host's wait clock,
  /// may sleep now, and `None` once its time is over. A wait without a
  /// deadline has time left for ever.
  fn time_left(&self, deadline: Option<Duration>) -> Option<Duration> {
    let Some(deadline) = deadline else {
      return Some(LONGEST_SLEEP);
    };
    let left = deadline.saturating_sub(self.host.wait_time()?);
    (!left.is_zero()).then(|| left.min(LONGEST_SLEEP))
  }

  /// Gives back one level of `context`, and frees the lock at the last.
  ///
  /// # Panics
  ///
  /// Panics when `context` does not hold the lock: a level suspended or
  /// given back already is given back again, which would take a level from
  /// another holder.
  fn leave(&self, context: Option<usize>) {
    let left = self.holder.with(|holder| {
      if holder.context != Some(context) {
        return None;
      }
      holder.depth -= 1;
      if holder.depth == 0 {
        holder.context = None;
      }
      Some(holder.next())
    });
    raise(left.expect("a level of a re-entrant cell given back by a context that does not hold it"));
  }

  /// Frees the lock at every level, and returns how many there were and whom
  /// to raise.
  fn leave_all(&self) -> (usize, Option<LeaveSignal>) {
    self.holder.with(|holder| {
      let levels = mem::take(&mut holder.depth);
      holder.context = None;
      (levels, holder.next())
    })
  }
}

/// The entries that rest on an unchecked name. Two threads that come with the same
/// one have the value together, so it must be `Sync`.
impl<T: Sync> ReentrantCell<T> {
  /// A cell as [`new`](Self::new) makes, which lets its holder in again by the
  /// name that the host gives it (`ExecutionHost::context_id`). A host may name a
  /// context and still have no proof of it.
  pub(crate) fn by_name(lock: Box<dyn RawLock>, name: &'static str, value: T) -> Self {
    Self { identity: Identity::Word, ..Self::new(lock, name, value) }
  }

  /// Takes the lock once more for `context`, the name that the caller's
  /// boundary gives it, waiting while another context holds the lock.
  ///
  /// # Panics
  ///
  /// Panics when another context holds the lock and the execution host cannot
  /// block the caller (`ExecutionHost::new_wait_signal` is `None`): the only
  /// wait left would spin, and a waiter that preempts the holder would never
  /// let it leave.
  pub(crate) fn enter_as(&self, context: Option<usize>) -> Entered<'_, T> {
    let context = OwnerRecord::named(context);
    if let Some(entered) = self.try_enter_as(context) {
      return entered;
    }
    let signal = self.host.new_wait_signal().unwrap_or_else(|| {
      panic!(
        "{} is held by another execution context (a caller without a name counts as one), and the execution host \
         cannot block a caller: waiting would spin, and a waiter that preempts the holder would never let it leave",
        self.name
      )
    });
    self.wait_until_let_in(signal, 1, context);
    self.entered(context)
  }

  /// Takes the lock once more for `context` when it is free or `context`
  /// holds it, and returns `None` when another context holds it. `None` and
  /// `usize::MAX` name no context, so they take only a free lock.
  pub(crate) fn try_enter_as(&self, context: Option<usize>) -> Option<Entered<'_, T>> {
    let context = OwnerRecord::named(context);
    self.try_take(1, context).then(|| self.entered(context))
  }
}

/// The place of one waiting context, which its signal holds in the line.
struct Place<'a, T> {
  cell: &'a ReentrantCell<T>,
  signal: LeaveSignal,
  in_line: bool,
}

impl<T> Place<'_, T> {
  /// Takes the lock if it lets `context` in now, gives up if there is no time
  /// `left`, and stands in line otherwise. Breaks with whether the lock is
  /// taken, and continues with how long to sleep.
  ///
  /// It gives up only while another context holds the lock, and that one
  /// raises the next in line when it leaves. So a raise that comes together
  /// with the end of the time is not lost.
  fn look(&mut self, levels: usize, context: Option<usize>, left: Option<Duration>) -> ControlFlow<bool, Duration> {
    let (outcome, stepped_out) = self.cell.holder.with(|holder| {
      let entered = holder.let_in(levels, context);
      match left {
        | Some(left) if !entered => {
          if !self.in_line {
            holder.waiting.push(Arc::clone(&self.signal));
          }
          (ControlFlow::Continue(left), None)
        },
        | _ => (ControlFlow::Break(entered), holder.step_out(&self.signal)),
      }
    });
    self.in_line = outcome.is_continue();
    drop(stepped_out);
    outcome
  }
}

impl<T> Drop for Place<'_, T> {
  /// Leaves the line when the wait unwinds, and passes on the raise that it
  /// may have got.
  fn drop(&mut self) {
    if self.in_line {
      let (stepped_out, next) = self.cell.holder.with(|holder| (holder.step_out(&self.signal), holder.next()));
      drop(stepped_out);
      raise(next);
    }
  }
}

/// One level of the lock that a context holds; dropping it gives the level
/// back.
pub(crate) struct Entered<'a, T> {
  cell: &'a ReentrantCell<T>,
  context: Option<usize>,
  // A level belongs to the context that took it: the guard stays on its
  // thread.
  on_this_thread: PhantomData<*const ()>,
}

impl<'a, T> Entered<'a, T> {
  /// Borrows the value mutably until the returned borrow drops.
  ///
  /// # Panics
  ///
  /// Panics when any borrow (shared or mutable) of this cell still lives: the
  /// code that runs inside a borrow entered the cell again.
  pub(crate) fn borrow(&self) -> Borrowed<'_, T> {
    assert!(
      self.cell.borrows.compare_exchange(0, -1, Ordering::Acquire, Ordering::Relaxed).is_ok(),
      "re-entrant use from inside a borrow of the same cell"
    );
    // SAFETY: `borrows` transitioned from `0` to `-1`, so no other borrow of
    // the value lives, and `-1` keeps every other borrow out until this drops.
    let value = unsafe { &mut *self.cell.value.get() };
    Borrowed { state: &self.cell.borrows, value, on_this_thread: PhantomData }
  }

  /// Borrows the value immutably until the returned borrow drops. Multiple
  /// shared borrows may overlap re-entrantly on the holding context.
  ///
  /// # Panics
  ///
  /// Panics when a mutable borrow of this cell still lives, or when the
  /// shared borrow count would overflow `isize::MAX`.
  pub(crate) fn borrow_ref(&self) -> BorrowedRef<'_, T> {
    let acquired = self.cell.borrows.fetch_update(Ordering::Acquire, Ordering::Relaxed, |count| {
      if count < 0 || count == isize::MAX {
        None
      } else {
        Some(count + 1)
      }
    });
    assert!(acquired.is_ok(), "re-entrant read from inside a mutable borrow of the same cell");
    // SAFETY: `borrows` was `>= 0` and is now `> 0`, so no mutable borrow
    // lives and none can start until every `BorrowedRef` drops.
    let value = unsafe { &*self.cell.value.get() };
    BorrowedRef { state: &self.cell.borrows, value, on_this_thread: PhantomData }
  }

  /// Panics when any borrow (shared or mutable) of this cell is still live.
  /// Callers that enroll a condition ticket before [`suspend`](Self::suspend)
  /// use this check to reject invalid re-entrant suspension before mutating
  /// condition state.
  pub(crate) fn assert_can_suspend(&self) {
    assert!(
      self.cell.borrows.load(Ordering::Acquire) == 0,
      "cannot suspend a re-entrant cell while a borrow is still active"
    );
  }

  /// Frees the lock at every level, as Java's `Condition.await` does before
  /// it waits, until [`Suspended::resume`] takes it back. Until then this context
  /// must not borrow from the levels that it took further out: another one may hold
  /// the lock.
  ///
  /// # Panics
  ///
  /// Panics when any borrow (shared or mutable) of this cell is still live:
  /// releasing the lock while a `&T` or `&mut T` borrow exists would let
  /// another thread mutate or alias the value.
  pub(crate) fn suspend(self) -> Suspended<'a, T> {
    self.assert_can_suspend();
    let level = ManuallyDrop::new(self);
    let (levels, next) = level.cell.leave_all();
    let suspended = Suspended { cell: level.cell, context: level.context, levels, on_this_thread: PhantomData };
    raise(next);
    suspended
  }
}

impl<T> Drop for Entered<'_, T> {
  fn drop(&mut self) {
    self.cell.leave(self.context);
  }
}

/// The lock freed by [`Entered::suspend`], with the levels to take back.
/// Dropping it without [`resume`](Self::resume), as when the wait unwinds,
/// still takes the levels of the enclosing calls back, so that they give
/// back only what they hold.
pub(crate) struct Suspended<'a, T> {
  cell: &'a ReentrantCell<T>,
  context: Option<usize>,
  levels: usize,
  on_this_thread: PhantomData<*const ()>,
}

impl<'a, T> Suspended<'a, T> {
  /// Takes the lock back at every level it had.
  pub(crate) fn resume(self) -> Entered<'a, T> {
    // `self` still drops when the wait for the lock unwinds.
    self.cell.take(self.levels, self.context);
    let resumed = ManuallyDrop::new(self);
    resumed.cell.entered(resumed.context)
  }
}

impl<T> Drop for Suspended<'_, T> {
  fn drop(&mut self) {
    // The suspended level itself has no `Entered` left to give it back.
    if self.levels > 1 {
      self.cell.take(self.levels - 1, self.context);
    }
  }
}

/// A mutable borrow of the value, alone in its cell until it drops.
pub(crate) struct Borrowed<'b, T> {
  state: &'b AtomicIsize,
  value: &'b mut T,
  on_this_thread: PhantomData<*const ()>,
}

impl<T> Deref for Borrowed<'_, T> {
  type Target = T;

  fn deref(&self) -> &T {
    self.value
  }
}

impl<T> DerefMut for Borrowed<'_, T> {
  fn deref_mut(&mut self) -> &mut T {
    self.value
  }
}

impl<T> Drop for Borrowed<'_, T> {
  fn drop(&mut self) {
    self.state.store(0, Ordering::Release);
  }
}

/// A shared read-only borrow of the value; multiple may coexist re-entrantly
/// on the holding context.
pub(crate) struct BorrowedRef<'b, T> {
  state: &'b AtomicIsize,
  value: &'b T,
  on_this_thread: PhantomData<*const ()>,
}

impl<T> Deref for BorrowedRef<'_, T> {
  type Target = T;

  fn deref(&self) -> &T {
    self.value
  }
}

impl<T> Drop for BorrowedRef<'_, T> {
  fn drop(&mut self) {
    self.state.fetch_sub(1, Ordering::Release);
  }
}
