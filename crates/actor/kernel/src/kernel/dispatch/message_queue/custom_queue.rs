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

//! The queue that a mailbox type of the user makes for one actor.

use alloc::{boxed::Box, vec::Vec};
use core::{marker::PhantomData, ptr, time::Duration};

use fraktor_actor_domain::dispatch::mailbox::QueueUseWord;
use portable_atomic::{AtomicPtr, AtomicU32, Ordering};

use crate::kernel::{
  actor::actor_ref::ActorRef,
  dispatch::{
    calling_thread::ContextKeyFn,
    message_queue::{ClassifiedEnvelope, CustomQueueUse, MessagePriority, MessageQueue},
  },
  execution_host::ignore_unwind,
  message::Envelope,
  sync::{Arc, LendCell},
};

#[cfg(test)]
#[path = "custom_queue_test.rs"]
mod tests;

/// Makes the queue of an actor, whose reference it gets.
type QueueMaker = Box<dyn FnOnce(&ActorRef) -> Arc<dyn MessageQueue> + Send>;

/// The queue that a mailbox type of the user makes for one actor, from the time when
/// the actor has its reference until its mailbox closes.
///
/// Such a queue may keep its owner, as the one of `MailboxConfigSpec.scala:239-250`
/// may, and the owner keeps the mailbox, which keeps the queue. Pekko swaps the
/// mailbox of a stopped actor for the dead letter mailbox
/// (`AbstractDispatcher.scala:279-284`), and the garbage collector does the rest.
/// Here the mailbox [releases](Self::release) the queue when it closes.
///
/// A close waits for no sender inside the queue, because the closer may be that
/// sender. So it hands the queue out only when nobody is inside, and otherwise the
/// last caller that leaves drops it. No call takes a lock: it [enters](Self::enter),
/// and the [`QueueUseWord`] keeps count. A queue that is gone holds nothing and takes
/// nothing.
pub(crate) struct CustomQueue {
  /// The factory may retain its queues and their owners. Creation takes the maker
  /// before calling it, or close takes it if the actor never started.
  maker: LendCell<QueueMaker>,
  /// Names the calling context for a mailbox of the calling-thread dispatcher. A
  /// sender may ask for it once the queue is gone.
  context_key: Option<ContextKeyFn>,
  word: AtomicU32,
  /// Null before the queue is made and once it has been handed out. Whoever is
  /// inside may read it, and whoever makes the word over takes it.
  queue: AtomicPtr<Arc<dyn MessageQueue>>,
  _owned: PhantomData<Box<Arc<dyn MessageQueue>>>,
}

impl CustomQueue {
  /// The place of the queue that `make` is still to make.
  pub(crate) fn new(make: QueueMaker, context_key: Option<ContextKeyFn>) -> Self {
    Self {
      maker: LendCell::new(make),
      context_key,
      word: AtomicU32::new(QueueUseWord::new().raw()),
      queue: AtomicPtr::new(ptr::null_mut()),
      _owned: PhantomData,
    }
  }

  /// Makes the queue for `owner`. It goes at once when the mailbox has closed
  /// meanwhile. Unwinds when the queue factory of the user's does.
  pub(crate) fn make(&self, owner: &ActorRef) {
    let Some(make) = self.maker.take() else { return };
    let queue = make(owner);
    if self.count_in() {
      // Only the caller that took the maker can publish a queue.
      self.queue.store(Box::into_raw(Box::new(queue)), Ordering::Release);
      self.leave();
    }
  }

  /// Returns whether no queue is there, because it is still to be made or gone.
  pub(crate) fn is_vacant(&self) -> bool {
    self.queue.load(Ordering::Acquire).is_null()
  }

  /// Enters the queue, which stays until the returned use is dropped. Returns `None`
  /// before the queue is made and once it is gone.
  pub(crate) fn enter(&self) -> Option<CustomQueueUse<'_>> {
    if !self.count_in() {
      return None;
    }
    let queue = self.queue.load(Ordering::Acquire);
    if queue.is_null() {
      self.leave();
      return None;
    }
    // SAFETY: the pointer came from a box in `make`. This caller is counted, so the
    // word is not over, and nobody takes the box before `CustomQueueUse` leaves.
    Some(CustomQueueUse::new(self, unsafe { &**queue }))
  }

  /// Lets go of the queue for good. Hands it out when nobody is inside, for the caller
  /// to drop outside every lock. Otherwise the last caller that leaves drops it.
  pub(crate) fn release(&self) -> Option<Arc<dyn MessageQueue>> {
    drop(self.maker.take());
    let before = self.change(|word| Some(word.released()))?;
    if before.is_over() || !before.released().is_over() {
      return None;
    }
    self.take()
  }

  /// Ends one use. The last one of a queue that its mailbox has released drops it.
  pub(super) fn leave(&self) {
    let before = self.change(|word| Some(word.left()));
    if before.is_some_and(|before| !before.is_over() && before.left().is_over()) {
      // This may run while a send unwinds, where a second panic aborts.
      ignore_unwind(|| drop(self.take()));
    }
  }

  fn count_in(&self) -> bool {
    self.change(QueueUseWord::entered).is_some()
  }

  /// Applies `next` and returns the word before it, or `None` when `next` refuses.
  ///
  /// `AcqRel` puts all that a caller did inside the queue before its drop by the one
  /// that makes the word over.
  fn change(&self, next: impl Fn(QueueUseWord) -> Option<QueueUseWord>) -> Option<QueueUseWord> {
    let step = |word| next(QueueUseWord::from_raw(word)).map(QueueUseWord::raw);
    self.word.fetch_update(Ordering::AcqRel, Ordering::Acquire, step).ok().map(QueueUseWord::from_raw)
  }

  /// Takes the queue, for the one caller that has made the word over.
  fn take(&self) -> Option<Arc<dyn MessageQueue>> {
    let queue = self.queue.swap(ptr::null_mut(), Ordering::AcqRel);
    // SAFETY: the pointer came from a box in `make`. The word is over, so nobody is
    // inside and nobody enters any more, and the swap gives the box to one caller.
    (!queue.is_null()).then(|| *unsafe { Box::from_raw(queue) })
  }
}

impl Drop for CustomQueue {
  fn drop(&mut self) {
    // `&mut self` proves that no use is left.
    drop(self.take());
  }
}

impl MessageQueue for CustomQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    match self.enter() {
      | Some(queue) => queue.classify(envelope),
      | None => ClassifiedEnvelope::new(envelope, MessagePriority::new(0)),
    }
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    match self.enter() {
      | Some(queue) => queue.enqueue_classified(envelope),
      | None => Err(envelope.into_envelope()),
    }
  }

  fn enqueue(&self, envelope: Envelope) -> Result<(), Envelope> {
    match self.enter() {
      | Some(queue) => queue.enqueue(envelope),
      | None => Err(envelope),
    }
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    self.enter().is_some_and(|queue| queue.wait_for_room(spent))
  }

  fn wake_waiting_senders(&self) {
    if let Some(queue) = self.enter() {
      queue.wake_waiting_senders();
    }
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.enter()?.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.enter().is_some_and(|queue| queue.has_messages())
  }

  fn has_own_messages(&self) -> bool {
    self.enter().is_some_and(|queue| queue.has_own_messages())
  }

  fn gather_other_threads(&self) {
    if let Some(queue) = self.enter() {
      queue.gather_other_threads();
    }
  }

  fn calling_context_key(&self) -> usize {
    match &self.context_key {
      | Some(context_key) => context_key(),
      | None => self.enter().map_or(0, |queue| queue.calling_context_key()),
    }
  }

  fn is_calling_context_admitted(&self, context: usize) -> bool {
    self.enter().is_some_and(|queue| queue.is_calling_context_admitted(context))
  }

  fn enter_calling_admission(&self, context: usize) {
    if let Some(queue) = self.enter() {
      queue.enter_calling_admission(context);
    }
  }

  fn leave_calling_admission(&self, context: usize) {
    if let Some(queue) = self.enter() {
      queue.leave_calling_admission(context);
    }
  }

  fn number_of_messages(&self) -> usize {
    self.enter().map_or(0, |queue| queue.number_of_messages())
  }

  fn drain(&self) -> Vec<Envelope> {
    self.enter().map_or_else(Vec::new, |queue| queue.drain())
  }

  fn closes_on_drain(&self) -> bool {
    // Nobody finds a late envelope in a queue that is gone, because it takes none.
    self.enter().is_none_or(|queue| queue.closes_on_drain())
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    match self.enter() {
      | Some(queue) => queue.enqueue_first(envelopes),
      | None => Err(envelopes),
    }
  }
}
