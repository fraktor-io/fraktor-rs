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

//! The run of a mailbox that waits in the mailbox itself.

use fraktor_actor_kernel_domain::dispatch::mailbox::{RunNumber, WaitingRunWord};
use portable_atomic::{AtomicU64, Ordering};

#[cfg(test)]
#[path = "waiting_run_test.rs"]
mod tests;

/// The run of a mailbox that waits in the mailbox for a thread of its
/// executor, in one atomic word (#105).
///
/// The waiting run is a number. Whoever takes the number owns the run and its
/// reservation, so the ticket that names it, the close of the mailbox, and
/// the end of the system all try without a lock. Only the holder of the
/// scheduled bit draws a number, and no run waits here while it does.
///
/// Every access is `SeqCst`. A sender leaves its run here and then reads
/// whether the mailbox has closed and whether the end of the system has been
/// asked for. A close and the end first record that and then take what waits
/// here. No lock orders the two sides, and in the one order of all `SeqCst`
/// accesses at least one of them sees the other.
///
/// The protocol is `specs/dispatcher_direct_run.qnt`.
pub(super) struct WaitingRun(AtomicU64);

impl WaitingRun {
  pub(super) const fn new() -> Self {
    Self(AtomicU64::new(WaitingRunWord::new().raw()))
  }

  /// Lets runs wait here from now on, as the actor comes into the table of
  /// its system.
  pub(super) fn enter_table(&self) {
    self.0.fetch_or(WaitingRunWord::IN_TABLE, Ordering::SeqCst);
  }

  /// Returns whether a run waits here.
  pub(super) fn is_waiting(&self) -> bool {
    WaitingRunWord::from_raw(self.0.load(Ordering::SeqCst)).is_waiting()
  }

  /// Leaves a run here under the next number and returns the number, or
  /// `None` while the actor is not in the table.
  pub(super) fn leave(&self) -> Option<RunNumber> {
    let mut word = WaitingRunWord::from_raw(self.0.load(Ordering::SeqCst));
    loop {
      debug_assert!(!word.is_waiting(), "a run waits while another one is left");
      let next = word.leave()?;
      match self.0.compare_exchange_weak(word.raw(), next.raw(), Ordering::SeqCst, Ordering::SeqCst) {
        | Ok(_) => return Some(next.number()),
        | Err(actual) => word = WaitingRunWord::from_raw(actual),
      }
    }
  }

  /// Draws the next number, for a run that waits in the list of the system.
  pub(super) fn draw(&self) -> RunNumber {
    let word = WaitingRunWord::from_raw(self.0.fetch_add(WaitingRunWord::NUMBER_UNIT, Ordering::SeqCst));
    debug_assert!(!word.is_waiting(), "a run waits while a number is drawn");
    word.draw().number()
  }

  /// Takes the run `number` if it still waits here, and returns whether this
  /// call took it.
  pub(super) fn take(&self, number: RunNumber) -> bool {
    let waiting = WaitingRunWord::waiting(number);
    self.0.compare_exchange(waiting.raw(), waiting.taken().raw(), Ordering::SeqCst, Ordering::SeqCst).is_ok()
  }

  /// Takes the run that waits here and returns its number, whatever it is.
  pub(super) fn take_any(&self) -> Option<RunNumber> {
    let word = WaitingRunWord::from_raw(self.0.fetch_and(!WaitingRunWord::WAITING, Ordering::SeqCst));
    word.is_waiting().then(|| word.number())
  }
}
