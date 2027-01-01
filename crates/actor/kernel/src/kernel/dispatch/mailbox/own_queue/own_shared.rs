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

//! What the senders and the consumer of a mailbox's own queue share.

use alloc::vec::Vec;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::message::Envelope;
use crate::kernel::sync::atomic_list::{AtomicList, EarliestFirst, LatestFirst};

/// The flag in `held` that says that the consumer takes a list.
const IS_TAKING: usize = 1 << (usize::BITS - 1);

/// The lists that senders push onto, and what the consumer tells the others of its buffer.
///
/// The buffer is not here: only the [`OwnConsumer`](super::OwnConsumer) reaches it. The
/// comments say what each order is for, and which model fails when that one order alone
/// is weaker. The models are in `tools/kernel-loom-tests/src/own_queue.rs`, and the
/// mutants in `specs/impl/own_queue_impl.qnt`. Where no model fails, another access
/// carries the order as well, and the stronger one stays so that neither depends on the
/// other.
pub(super) struct OwnShared {
  /// What senders have pushed and the consumer has not taken.
  incoming: AtomicList<Envelope>,
  /// The batches of `enqueue_first`, which go ahead of the buffer.
  front: AtomicList<DropOneByOne<Vec<Envelope>>>,
  /// The length of the consumer's buffer, with [`IS_TAKING`] while it takes a list.
  held: AtomicUsize,
  /// The envelopes that senders have counted. A sender counts before it pushes.
  sent: AtomicUsize,
  /// The envelopes that the consumer has taken off the lists.
  moved: AtomicUsize,
  has_consumer: AtomicBool,
}

impl OwnShared {
  pub(super) const fn new() -> Self {
    Self {
      incoming: AtomicList::new(),
      front: AtomicList::new(),
      held: AtomicUsize::new(0),
      sent: AtomicUsize::new(0),
      moved: AtomicUsize::new(0),
      has_consumer: AtomicBool::new(false),
    }
  }

  /// Returns `true` to the first caller only.
  pub(super) fn claim_consumer(&self) -> bool {
    !self.has_consumer.swap(true, Ordering::Relaxed)
  }

  // Counted before the push, so that a count never misses an envelope that is on the
  // list (mutant `mutantCountAfterThePush`, model `a_count_meets_a_send_and_a_take`). The push publishes the count to whoever
  // takes the envelope.
  pub(super) fn push(&self, envelope: Envelope) -> Result<(), Envelope> {
    self.count_sent(1);
    self.push_counted(envelope)
  }

  /// The second step of a push.
  pub(super) fn push_counted(&self, envelope: Envelope) -> Result<(), Envelope> {
    self.incoming.push(envelope).inspect_err(|_| self.count_refused(1))
  }

  pub(super) fn push_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    let count = envelopes.len();
    self.count_sent(count);
    self.front.push(DropOneByOne(envelopes)).map_err(|refused| {
      self.count_refused(count);
      refused.into_inner()
    })
  }

  /// The first step of a push.
  pub(super) fn count_sent(&self, count: usize) {
    self.sent.fetch_add(count, Ordering::Relaxed);
  }

  fn count_refused(&self, count: usize) {
    self.sent.fetch_sub(count, Ordering::Relaxed);
  }

  /// The first step of a look: whether an envelope waits on a list.
  ///
  /// It comes before [`has_buffered`](Self::has_buffered) (mutant
  /// `mutantLookAtHeldFirst`). Its loads acquire what the consumer released when it
  /// took the list, so a look that finds the list taken finds `held` raised as well
  /// (`AtomicList::front` as `Relaxed` fails `a_look_meets_a_take` and
  /// `a_look_meets_a_splice`).
  pub(super) fn has_listed(&self) -> bool {
    self.incoming.holds_value() || self.front.holds_value()
  }

  /// The second step of a look: whether the consumer has an envelope in its buffer, or
  /// is about to. After a close, what it still has goes to dead letters.
  pub(super) fn has_buffered(&self) -> bool {
    // Acquire: no model fails with `Relaxed`, because the look at the lists has acquired
    // what the consumer wrote before it took them.
    self.held.load(Ordering::Acquire) != 0 && !self.is_closed()
  }

  /// Returns how many envelopes wait: the exact number while nobody sends or takes, and
  /// otherwise no less than there were when it read `held`.
  ///
  /// `moved` is read first and `sent` last. The consumer publishes the length of its
  /// buffer before `moved`, so an envelope on its way into the buffer is counted once or
  /// twice, but never left out (`a_count_meets_a_take` fails when `held` is read first).
  /// And `sent` is never behind `moved` (`a_count_meets_a_send_and_a_take` fails when
  /// `sent` is read first). Both fail with a `Relaxed` load of `moved`.
  pub(super) fn count(&self) -> usize {
    if self.is_closed() {
      return 0;
    }
    let moved = self.moved.load(Ordering::Acquire);
    // Acquire: no model fails with `Relaxed`, because `moved` has been acquired.
    let held = self.held.load(Ordering::Acquire) & !IS_TAKING;
    let sent = self.sent.load(Ordering::Relaxed);
    sent.wrapping_sub(moved) + held
  }

  pub(super) fn is_closed(&self) -> bool {
    self.incoming.is_closed()
  }

  /// Closes both lists, and returns the batches of `front` and what was on `incoming`.
  pub(super) fn close(&self) -> (LatestFirst<DropOneByOne<Vec<Envelope>>>, EarliestFirst<Envelope>) {
    let incoming = self.incoming.close().reversed();
    (self.front.close(), incoming)
  }

  pub(super) fn has_incoming(&self) -> bool {
    self.incoming.holds_value()
  }

  pub(super) fn has_front(&self) -> bool {
    self.front.holds_value()
  }

  // The consumer says that it takes a list before it does, so that no look finds the list
  // empty and the buffer still published as empty (`a_look_meets_a_take` and
  // `a_look_meets_a_splice` fail the other way round, mutants `mutantTakeBeforeAnnounce`
  // and `mutantSpliceBeforeAnnounce`). Release: no model fails with `Relaxed`, because
  // `AtomicList::take` releases this store.
  pub(super) fn announce(&self, buffered: usize) {
    self.held.store(buffered | IS_TAKING, Ordering::Release);
  }

  pub(super) fn take_incoming(&self) -> LatestFirst<Envelope> {
    self.incoming.take()
  }

  pub(super) fn take_front(&self) -> EarliestFirst<DropOneByOne<Vec<Envelope>>> {
    self.front.take().reversed()
  }

  // Release: no model fails with `Relaxed`, because `publish_moved` releases this store for
  // a count, and a look that reads an older length only answers "yes" for longer.
  pub(super) fn publish_buffered(&self, buffered: usize) {
    self.held.store(buffered, Ordering::Release);
  }

  // After the length of the buffer, which a count that reads this must find, and after the
  // push that counted the envelopes. With `Relaxed`, `a_count_meets_a_take` and
  // `a_count_meets_a_send_and_a_take` fail.
  pub(super) fn publish_moved(&self, moved: usize) {
    self.moved.store(moved, Ordering::Release);
  }
}
