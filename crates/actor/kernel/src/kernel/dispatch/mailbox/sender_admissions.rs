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

//! The senders of normal messages that put their envelope on the queue of
//! one mailbox without its gate (#2325), where that queue would still take an
//! envelope after its drain (#95).

use core::hint;

use portable_atomic::{AtomicUsize, Ordering};

#[cfg(test)]
#[path = "sender_admissions_test.rs"]
mod tests;

/// The bit of the word that seals the admissions; the rest counts senders.
const SEALED: usize = 1;
/// What one admitted sender adds to the word.
const ONE_SENDER: usize = 2;

/// Admits the senders that put a normal message on a mailbox's queue
/// without taking its gate, as `specs/mailbox_send_admission.qnt` writes. The
/// actor that puts messages first and the guardian that moves what waited for
/// the actor's start are such senders too (#2528). A queue that closes on its
/// drain turns late senders away by itself, and its mailbox admits only those
/// two.
///
/// One word holds both the seal and the count of admitted senders. A sender
/// is admitted by one compare-and-set that adds itself to the count only
/// while the word is unsealed, and it retires once its envelope is on the
/// queue. A close seals the word inside the gate. Outside the gate it then
/// waits until the senders admitted before the seal have retired, and only then
/// drains the queue. A sender that comes after the seal is turned away without touching
/// the count, so no number of them can hold the close back, and no envelope
/// reaches the queue after the drain.
pub(crate) struct SenderAdmissions(AtomicUsize);

impl SenderAdmissions {
  pub(crate) const fn new() -> Self {
    Self(AtomicUsize::new(0))
  }

  /// Admits a sender while the admissions are not sealed, and returns
  /// whether it was admitted. An admitted sender is followed by one
  /// [`retire`](Self::retire); a refused one has changed nothing.
  pub(crate) fn try_admit(&self) -> bool {
    self
      .0
      .fetch_update(Ordering::AcqRel, Ordering::Acquire, |word| (word & SEALED == 0).then_some(word + ONE_SENDER))
      .is_ok()
  }

  /// Retires an admitted sender, once its envelope is on the queue.
  pub(crate) fn retire(&self) {
    self.0.fetch_sub(ONE_SENDER, Ordering::AcqRel);
  }

  /// Lets a sender put `value` on the queue with `enqueue` while the
  /// admissions are not sealed, and hands `value` back once they are. An
  /// admitted sender retires on every way out, an unwind of `enqueue`
  /// included, so a close never waits for it forever.
  pub(crate) fn admit<T, R>(&self, value: T, enqueue: impl FnOnce(T) -> R) -> Result<R, T> {
    struct Retire<'a>(&'a SenderAdmissions);
    impl Drop for Retire<'_> {
      fn drop(&mut self) {
        self.0.retire();
      }
    }
    if !self.try_admit() {
      return Err(value);
    }
    let _retire = Retire(self);
    Ok(enqueue(value))
  }

  /// Seals the admissions: no sender is admitted from now on.
  pub(crate) fn seal(&self) {
    self.0.fetch_or(SEALED, Ordering::AcqRel);
  }

  /// Returns whether the admissions are sealed.
  pub(crate) fn is_sealed(&self) -> bool {
    self.0.load(Ordering::Acquire) & SEALED != 0
  }

  /// Returns whether every sender admitted before the seal has retired.
  pub(crate) fn all_retired(&self) -> bool {
    self.0.load(Ordering::Acquire) & !SEALED == 0
  }

  /// Waits, once the admissions are sealed, until every sender admitted
  /// before the seal has retired. Between its admission and its retirement
  /// a sender only puts its envelope on the queue. A queue of the user may
  /// take the gate of its mailbox there, so nobody waits here inside the gate
  /// (#2528).
  pub(crate) fn await_retired(&self) {
    while !self.all_retired() {
      hint::spin_loop();
    }
  }
}
