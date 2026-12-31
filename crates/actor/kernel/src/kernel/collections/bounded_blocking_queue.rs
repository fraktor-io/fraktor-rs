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

//! A queue of limited capacity whose callers wait for room and for
//! elements, Pekko's `org.apache.pekko.util.BoundedBlockingQueue`.

mod backing_queue;
mod bounded_blocking_queue_error;
mod bounded_blocking_queue_iterator;
mod drain_target;
mod priority_backing_queue;
mod queue_drain_error;
mod queue_iterator_error;
mod queue_offer_error;
mod tagged;

pub use backing_queue::BackingQueue;
pub use bounded_blocking_queue_error::BoundedBlockingQueueError;
pub use bounded_blocking_queue_iterator::BoundedBlockingQueueIterator;
pub use drain_target::DrainTarget;
pub use priority_backing_queue::PriorityBackingQueue;
pub use queue_drain_error::QueueDrainError;
pub use queue_iterator_error::QueueIteratorError;
pub use queue_offer_error::QueueOfferError;
pub use tagged::Tagged;

use alloc::{boxed::Box, vec::Vec};
use core::{marker::PhantomData, num::NonZeroUsize, time::Duration};

use fraktor_actor_port::{execution_host, sync::LockFactory, QueueCondition, QueueConditionFactory};

use crate::kernel::sync::{Entered, ReentrantCell, Suspended};

#[cfg(test)]
#[path = "bounded_blocking_queue_test.rs"]
mod tests;

/// Pekko's `org.apache.pekko.util.BoundedBlockingQueue`: wraps a
/// [`BackingQueue`] and turns it into a blocking queue that holds at most
/// `max_capacity` elements.
///
/// Pekko guards the backing queue with a `ReentrantLock` and calls it, and
/// the equality of the elements, while it holds the lock. This queue guards
/// it with the kernel's re-entrant cell (`kernel::sync::ReentrantCell`): the
/// caller that holds the queue may call it again, as with Pekko's lock, when
/// the host proves who the caller is (`ExecutionHost::unique_context_id`), and
/// the kernel's lock inside the cell runs no code of the caller's (invariant
/// I16). Without the proof such a call waits for itself and never returns: a
/// name alone (`ExecutionHost::context_id`) could be the one of two threads,
/// which would then share a backing queue that need not be `Sync` (#3866). The
/// backing queue is borrowed shared (`&self`) for read operations and
/// exclusively (`&mut self`) for mutating operations, so a drain target may
/// call the queue again and an element's equality may read the queue
/// re-entrantly (#2744). A mutating call from inside a borrow of the backing
/// queue still panics instead: it would alias or change the collection that
/// call walks, where Pekko's collections may throw
/// `ConcurrentModificationException`.
///
/// Waits go through the two [`QueueCondition`]s, which let go of the queue
/// while they wait, as Java's `Condition.await` lets go of the lock.
///
/// Pekko throws `IllegalArgumentException`, `NullPointerException`, and
/// `IllegalStateException` where its callers break its contract. Here the
/// types rule out a capacity of zero and a missing backing queue or drain
/// target, and the calls return an error in the other places.
pub struct BoundedBlockingQueue<E, B> {
  max_capacity: usize,
  backing: ReentrantCell<B>,
  not_empty: Box<dyn QueueCondition>,
  not_full: Box<dyn QueueCondition>,
  same_reference: Option<fn(&E, &E) -> bool>,
  elements: PhantomData<fn(E) -> E>,
}

impl<E, B: BackingQueue<Tagged<E>>> BoundedBlockingQueue<E, B> {
  /// Wraps `backing` in a queue that holds at most `max_capacity` elements,
  /// with a lock from `locks` and the conditions `not_empty` and `not_full`
  /// from `conditions`, in that order.
  ///
  /// # Errors
  ///
  /// Returns [`BoundedBlockingQueueError::BackingNotEmpty`] when `backing`
  /// holds an element, and [`BoundedBlockingQueueError::BackingTooSmall`] when
  /// it has a limit below `max_capacity`.
  pub fn new(
    max_capacity: NonZeroUsize,
    backing: B,
    locks: &dyn LockFactory,
    conditions: &dyn QueueConditionFactory,
  ) -> Result<Self, BoundedBlockingQueueError> {
    let not_empty = conditions.new_condition();
    let not_full = conditions.new_condition();
    Self::with_conditions(max_capacity, backing, locks, not_empty, not_full)
  }

  /// Wraps `backing` as [`new`](Self::new) does, with the given conditions,
  /// as a subclass of Pekko's queue overrides `createNotEmptyCondition` and
  /// `createNotFullCondition`.
  ///
  /// # Errors
  ///
  /// Returns an error in the cases [`new`](Self::new) names.
  pub fn with_conditions(
    max_capacity: NonZeroUsize,
    backing: B,
    locks: &dyn LockFactory,
    not_empty: Box<dyn QueueCondition>,
    not_full: Box<dyn QueueCondition>,
  ) -> Result<Self, BoundedBlockingQueueError> {
    if backing.size() != 0 {
      return Err(BoundedBlockingQueueError::BackingNotEmpty);
    }
    if backing.remaining_capacity().is_some_and(|remaining| remaining < max_capacity.get()) {
      return Err(BoundedBlockingQueueError::BackingTooSmall);
    }
    Ok(Self::assemble(max_capacity, backing, locks, not_empty, not_full))
  }

  fn assemble(
    max_capacity: NonZeroUsize,
    backing: B,
    locks: &dyn LockFactory,
    not_empty: Box<dyn QueueCondition>,
    not_full: Box<dyn QueueCondition>,
  ) -> Self {
    Self {
      max_capacity: max_capacity.get(),
      backing: ReentrantCell::new(locks.new_lock(), "BoundedBlockingQueue::backing", backing),
      not_empty,
      not_full,
      same_reference: None,
      elements: PhantomData,
    }
  }

  /// Gives the queue the identity of its elements: `same_reference` says
  /// whether two elements are the same object, as Java's `eq` does (for an
  /// `Arc` element, `Arc::ptr_eq`). The iterator's `remove` then removes the
  /// element that is the same object as the one `next` returned, as Pekko's
  /// does (`BoundedBlockingQueue.scala:265-276`), also when that object was
  /// taken out and put in again after the iterator was made (#1953).
  ///
  /// The iterator's `remove` calls `same_reference` with the element in the
  /// queue and a copy of the one `next` returned: the iterator holds copies
  /// (`Clone`). For a type whose copy is the same object (`Arc`, `Rc`), the
  /// identity finds the object put in again; for a type whose copy is a new
  /// object (`Box`), it finds nothing more, and `remove` still removes the
  /// insert `next` returned, by its serial.
  ///
  /// Without it, a value has no identity but its insert: the iterator's
  /// `remove` removes the element `next` returned only while that insert is
  /// in the queue, and an object put in again is another insert
  /// (docs/pekko-differences.md).
  #[must_use]
  pub fn with_identity(mut self, same_reference: fn(&E, &E) -> bool) -> Self {
    self.same_reference = Some(same_reference);
    self
  }

  /// Returns the most elements the queue holds.
  #[must_use]
  pub const fn max_capacity(&self) -> usize {
    self.max_capacity
  }

  fn hold(&self) -> Entered<'_, B> {
    self.backing.enter()
  }

  /// Takes the queue back after a timed wait, and charges the time that took
  /// to `remaining`, as Java's `awaitNanos` counts the time it takes to get
  /// the lock back. The time is read on the host's wait clock; a host without
  /// one charges nothing.
  fn hold_again<'a>(suspended: Suspended<'a, B>, remaining: Duration) -> (Entered<'a, B>, Duration) {
    let host = execution_host();
    let start = host.wait_time();
    let held = suspended.resume();
    let taken = match (start, host.wait_time()) {
      | (Some(start), Some(end)) => end.saturating_sub(start),
      | _ => Duration::ZERO,
    };
    (held, remaining.saturating_sub(taken))
  }

  // Adds `element` to a queue that has room, and wakes a caller waiting for
  // an element.
  fn insert(&self, held: &Entered<'_, B>, element: E) -> Result<(), QueueOfferError<E>> {
    // The offer ends its borrow here, before the signal: a condition may call
    // the queue again.
    let offered = held.borrow().offer(Tagged::new(element));
    offered.map_err(|refused| QueueOfferError::Refused(refused.into_element()))?;
    self.not_empty.signal();
    Ok(())
  }

  /// Adds `element`, waiting for room as long as the queue is full
  /// (`put`).
  ///
  /// # Errors
  ///
  /// Returns [`QueueOfferError::Refused`] with `element` when the backing
  /// queue refuses it although the queue is not full (Pekko's
  /// `require(backing.offer(e))`). It never returns
  /// [`QueueOfferError::Full`].
  pub fn put(&self, element: E) -> Result<(), QueueOfferError<E>> {
    let mut held = self.hold();
    loop {
      if held.borrow_ref().size() < self.max_capacity {
        return self.insert(&held, element);
      }
      held.assert_can_suspend();
      let ticket = self.not_full.enroll();
      let suspended = held.suspend();
      self.not_full.await_signal(ticket);
      held = suspended.resume();
    }
  }

  /// Takes the head, waiting for an element as long as the queue is empty
  /// (`take`).
  ///
  /// # Errors
  ///
  /// Returns [`BoundedBlockingQueueError::BackingGaveNoElement`] when the
  /// backing queue says it is not empty but gives no element (Pekko's
  /// `require(e ne null)`).
  pub fn take(&self) -> Result<E, BoundedBlockingQueueError> {
    let mut held = self.hold();
    loop {
      if !held.borrow_ref().is_empty() {
        let Some(tagged) = held.borrow().poll() else {
          return Err(BoundedBlockingQueueError::BackingGaveNoElement);
        };
        let element = tagged.into_element();
        self.not_full.signal();
        return Ok(element);
      }
      held.assert_can_suspend();
      let ticket = self.not_empty.enroll();
      let suspended = held.suspend();
      self.not_empty.await_signal(ticket);
      held = suspended.resume();
    }
  }

  /// Adds `element` when the queue has room, without waiting, and hands it
  /// back when the queue is full (`offer`, whose `false` this `Err` is).
  ///
  /// # Errors
  ///
  /// Returns `element` in [`QueueOfferError::Full`] when the queue is full,
  /// and in [`QueueOfferError::Refused`] when the backing queue refuses it
  /// although the queue is not full.
  pub fn offer(&self, element: E) -> Result<(), QueueOfferError<E>> {
    let held = self.hold();
    if held.borrow_ref().size() == self.max_capacity {
      return Err(QueueOfferError::Full(element));
    }
    self.insert(&held, element)
  }

  /// Adds `element`, waiting for room for at most `timeout`, and hands it
  /// back when the time runs out first (`offer(e, timeout, unit)`).
  ///
  /// # Errors
  ///
  /// Returns `element` in [`QueueOfferError::Full`] when the queue is still
  /// full when `timeout` has passed, and in [`QueueOfferError::Refused`] when
  /// the backing queue refuses it although the queue is not full.
  pub fn offer_timeout(&self, element: E, timeout: Duration) -> Result<(), QueueOfferError<E>> {
    let mut remaining = timeout;
    let mut held = self.hold();
    loop {
      if held.borrow_ref().size() < self.max_capacity {
        return self.insert(&held, element);
      }
      if remaining.is_zero() {
        return Err(QueueOfferError::Full(element));
      }
      held.assert_can_suspend();
      let ticket = self.not_full.enroll();
      let suspended = held.suspend();
      remaining = self.not_full.await_signal_for(ticket, remaining);
      (held, remaining) = Self::hold_again(suspended, remaining);
    }
  }

  /// Takes the head, waiting for an element for at most `timeout`, and
  /// returns `None` (Pekko's `null`) when the time runs out first
  /// (`poll(timeout, unit)`). It asks the backing queue before it waits.
  pub fn poll_timeout(&self, timeout: Duration) -> Option<E> {
    let mut remaining = timeout;
    let mut held = self.hold();
    loop {
      // The poll ends its borrow here, before the signal: a condition may
      // call the queue again.
      let polled = held.borrow().poll().map(Tagged::into_element);
      if let Some(element) = polled {
        self.not_full.signal();
        return Some(element);
      }
      if remaining.is_zero() {
        return None;
      }
      held.assert_can_suspend();
      let ticket = self.not_empty.enroll();
      let suspended = held.suspend();
      remaining = self.not_empty.await_signal_for(ticket, remaining);
      (held, remaining) = Self::hold_again(suspended, remaining);
    }
  }

  /// Takes the head without waiting, or returns `None` (Pekko's `null`)
  /// when the queue is empty (`poll`).
  pub fn poll(&self) -> Option<E> {
    let held = self.hold();
    let element = held.borrow().poll()?.into_element();
    self.not_full.signal();
    Some(element)
  }

  /// Removes the first element equal to `target`, and returns whether it
  /// found one (`remove`).
  pub fn remove(&self, target: &E) -> bool
  where
    E: PartialEq,
  {
    let held = self.hold();
    let mut matched = None;
    if !held.borrow_ref().any(&mut |tagged| {
      if tagged.element() == target {
        matched = Some(tagged.serial());
        true
      } else {
        false
      }
    }) {
      return false;
    }
    let Some(serial) = matched else {
      return false;
    };
    if held.borrow().remove_first(&mut |tagged| tagged.serial() == serial) {
      self.not_full.signal();
      true
    } else {
      false
    }
  }

  /// Returns whether an element equals `target` (`contains`).
  pub fn contains(&self, target: &E) -> bool
  where
    E: PartialEq,
  {
    self.hold().borrow_ref().any(&mut |tagged| tagged.element() == target)
  }

  /// Removes every element, and wakes every caller waiting for room
  /// (`clear`).
  pub fn clear(&self) {
    let held = self.hold();
    held.borrow().clear();
    self.not_full.signal_all();
  }

  /// Returns how many more elements the queue accepts (`remainingCapacity`).
  #[must_use]
  pub fn remaining_capacity(&self) -> usize {
    self.max_capacity.saturating_sub(self.hold().borrow_ref().size())
  }

  /// Returns how many elements the queue holds (`size`).
  #[must_use]
  pub fn len(&self) -> usize {
    self.hold().borrow_ref().size()
  }

  /// Returns whether the queue holds no element (`isEmpty`).
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.hold().borrow_ref().is_empty()
  }

  /// Returns a copy of the head without taking it, or `None` (Pekko's
  /// `null`) when the queue is empty (`peek`).
  #[must_use]
  pub fn peek(&self) -> Option<E>
  where
    E: Clone,
  {
    self.hold().borrow_ref().peek().map(Tagged::into_element)
  }

  /// Moves every element into `target`, head first, and returns how many it
  /// moved (`drainTo(c)`).
  ///
  /// # Errors
  ///
  /// Returns [`QueueDrainError::IntoItself`] or
  /// [`QueueDrainError::IntoBackingQueue`] when the storage of `target` is
  /// this queue or its backing queue, and moves nothing. Returns
  /// [`QueueDrainError::TargetRefused`] with the element that `target`
  /// refuses: that element has left the queue, the ones before it are in
  /// `target`, and the callers waiting for room are not woken, as in Pekko,
  /// where the exception leaves `drainTo` before `notFull.signalAll()`.
  pub fn drain_to(&self, target: &mut dyn DrainTarget<E>) -> Result<usize, QueueDrainError<E>> {
    self.drain_to_max(target, usize::MAX)
  }

  /// Moves at most `max_elements` elements into `target`, head first, and
  /// returns how many it moved (`drainTo(c, maxElements)`). Wakes every
  /// caller waiting for room when it moved any.
  ///
  /// # Errors
  ///
  /// Returns an error in the cases [`drain_to`](Self::drain_to) names.
  pub fn drain_to_max(
    &self,
    target: &mut dyn DrainTarget<E>,
    max_elements: usize,
  ) -> Result<usize, QueueDrainError<E>> {
    if target.storage_address() == (self as *const Self).cast() {
      return Err(QueueDrainError::IntoItself);
    }
    let held = self.hold();
    if target.storage_address() == held.borrow_ref().storage_address() {
      return Err(QueueDrainError::IntoBackingQueue);
    }
    if max_elements == 0 {
      return Ok(0);
    }
    let mut drained = 0;
    while drained < max_elements {
      let Some(element) = held.borrow().poll().map(Tagged::into_element) else {
        break;
      };
      target.add(element).map_err(QueueDrainError::TargetRefused)?;
      drained += 1;
    }
    if drained > 0 {
      self.not_full.signal_all();
    }
    Ok(drained)
  }

  /// Returns whether every one of `items` equals some element
  /// (`containsAll`).
  pub fn contains_all(&self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    let held = self.hold();
    items.iter().all(|item| held.borrow_ref().any(&mut |tagged| tagged.element() == item))
  }

  /// Removes every element equal to one of `items`, and returns whether it
  /// removed any (`removeAll`). When it did, it wakes a caller waiting for
  /// room if the queue has room, and one waiting for an element if it holds
  /// any.
  pub fn remove_all(&self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    self.remove_matching(|element| items.contains(element))
  }

  /// Removes every element equal to none of `items`, and returns whether it
  /// removed any (`retainAll`). It wakes callers as
  /// [`remove_all`](Self::remove_all) does.
  pub fn retain_all(&self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    self.remove_matching(|element| !items.contains(element))
  }

  fn remove_matching(&self, mut should_remove: impl FnMut(&E) -> bool) -> bool {
    let held = self.hold();
    let mut to_remove = Vec::new();
    let matched_any = held.borrow_ref().any(&mut |tagged| {
      if should_remove(tagged.element()) {
        to_remove.push(tagged.serial());
      }
      false
    });
    debug_assert!(!matched_any);
    if to_remove.is_empty() {
      return false;
    }
    to_remove.sort_unstable();
    if !held.borrow().retain_where(&mut |tagged| to_remove.binary_search(&tagged.serial()).is_err()) {
      return false;
    }
    let size = held.borrow_ref().size();
    self.signal_after_bulk_removal(size);
    true
  }

  fn signal_after_bulk_removal(&self, size: usize) {
    if size < self.max_capacity {
      self.not_full.signal();
    }
    if size > 0 {
      self.not_empty.signal();
    }
  }

  /// Returns copies of the elements, head first (`toArray`).
  #[must_use]
  pub fn to_vec(&self) -> Vec<E>
  where
    E: Clone,
  {
    self.hold().borrow_ref().to_vec().into_iter().map(Tagged::into_element).collect()
  }

  /// Returns an iterator over copies of the elements the queue holds now,
  /// head first (`iterator`). Its [`remove`](BoundedBlockingQueueIterator::remove)
  /// removes from the queue the element `next` returned last.
  #[must_use]
  pub fn iterator(&self) -> BoundedBlockingQueueIterator<'_, E, B>
  where
    E: Clone,
  {
    BoundedBlockingQueueIterator::new(self, self.hold().borrow_ref().to_vec())
  }

  /// Waits for room for at most `timeout` without adding anything, and
  /// returns what is left of `timeout`; it returns `timeout` at once when the
  /// queue has room. This is the wait of `offer(e, timeout, unit)` without
  /// its insert, for a mailbox that offers inside its gate and waits outside
  /// it (`MessageQueue::wait_for_room`).
  pub(crate) fn wait_for_room(&self, timeout: Duration) -> Duration {
    let held = self.hold();
    if held.borrow_ref().size() < self.max_capacity || timeout.is_zero() {
      return timeout;
    }
    held.assert_can_suspend();
    let ticket = self.not_full.enroll();
    let suspended = held.suspend();
    let remaining = self.not_full.await_signal_for(ticket, timeout);
    Self::hold_again(suspended, remaining).1
  }

  /// Wakes every caller waiting for room (`notFull.signalAll()`), for a
  /// mailbox that drained the queue inside its gate and wakes the senders
  /// once it has left it.
  pub(crate) fn wake_all_waiting_for_room(&self) {
    let _held = self.hold();
    self.not_full.signal_all();
  }

  /// Takes every element, head first, without waking the callers waiting for
  /// room: a mailbox wakes them by [`wake_all_waiting_for_room`](Self::wake_all_waiting_for_room)
  /// after it has left its gate.
  pub(crate) fn take_all(&self) -> Vec<E> {
    let held = self.hold();
    let mut taken = Vec::with_capacity(held.borrow_ref().size());
    while let Some(element) = held.borrow().poll() {
      taken.push(element.into_element());
    }
    taken
  }

  /// Removes `target` itself, by its serial or by the queue's identity,
  /// and wakes a caller waiting for room when the queue still held it: the
  /// body of the iterator's `remove`.
  fn remove_iterated(&self, target: &Tagged<E>) {
    let same_reference = self.same_reference;
    let held = self.hold();
    // The same insert is the same object; the identity adds the object put
    // in again, which is another insert.
    let removed = held.borrow().remove_first(&mut |tagged| {
      tagged.is_same_as(target) || same_reference.is_some_and(|same| same(tagged.element(), target.element()))
    });
    if removed {
      self.not_full.signal();
    }
  }
}

impl<E: Ord> BoundedBlockingQueue<E, PriorityBackingQueue<Tagged<E>>> {
  /// Creates a queue of at most `max_capacity` elements around a new priority
  /// queue, stable or not. A new priority queue is empty and has no limit, so
  /// none of the errors of [`new`](Self::new) can occur.
  pub(crate) fn prioritized(
    max_capacity: NonZeroUsize,
    stable: bool,
    locks: &dyn LockFactory,
    conditions: &dyn QueueConditionFactory,
  ) -> Self {
    let backing = if stable { PriorityBackingQueue::stable() } else { PriorityBackingQueue::new() };
    let not_empty = conditions.new_condition();
    let not_full = conditions.new_condition();
    Self::assemble(max_capacity, backing, locks, not_empty, not_full)
  }
}

/// A queue as the target of a drain adds with `offer`, as Java's
/// `AbstractQueue.add` does, so that `drain_to` can be handed the queue
/// itself, which it refuses.
impl<E, B: BackingQueue<Tagged<E>>> DrainTarget<E> for &BoundedBlockingQueue<E, B> {
  fn add(&mut self, element: E) -> Result<(), E> {
    self.offer(element).map_err(QueueOfferError::into_element)
  }

  fn storage_address(&self) -> *const () {
    (*self as *const BoundedBlockingQueue<E, B>).cast()
  }
}
