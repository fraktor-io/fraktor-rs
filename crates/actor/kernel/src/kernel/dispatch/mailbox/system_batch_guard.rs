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

//! The system messages that a run has taken and not handled yet.

use core::mem;

use super::Mailbox;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::sync::atomic_list::EarliestFirst;

#[cfg(test)]
#[path = "system_batch_guard_test.rs"]
mod tests;

/// The batch of system messages that a run holds, in the order they came.
///
/// Pekko keeps it in a local variable, and a fatal error that leaves
/// `processAllSystemMessages` loses what is left of it. Here a call that
/// unwinds puts the rest back on the list, ahead of what has come since, so
/// that the next run goes on with it (docs/pekko-differences/2440-system-messages-kept-on-unwind.yaml).
pub(super) struct SystemBatchGuard<'a, C> {
  mailbox: &'a Mailbox<C>,
  batch: EarliestFirst<SystemMessage>,
}

impl<'a, C> SystemBatchGuard<'a, C> {
  pub(super) fn new(mailbox: &'a Mailbox<C>) -> Self {
    Self { mailbox, batch: EarliestFirst::default() }
  }

  /// Takes what waits on the list, once the batch has been handled (Pekko's
  /// `systemDrain`).
  pub(super) fn refill(&mut self) {
    if self.batch.is_empty() {
      self.batch = self.mailbox.system.take().reversed();
    }
  }

  /// Hands out the next message, unless none is left or the mailbox has closed.
  pub(super) fn next_message(&mut self) -> Option<SystemMessage> {
    if self.mailbox.status.is_closed() {
      None
    } else {
      self.batch.next()
    }
  }

  /// Gives up what is left of the batch.
  pub(super) fn into_rest(mut self) -> EarliestFirst<SystemMessage> {
    mem::take(&mut self.batch)
  }
}

impl<C> Drop for SystemBatchGuard<'_, C> {
  fn drop(&mut self) {
    let rest = mem::take(&mut self.batch);
    if !rest.is_empty() {
      // A closed list hands the rest back. The unwinding run has nobody left
      // to route it, so it is dropped here, as Pekko loses it.
      drop(self.mailbox.system.put_back(rest));
    }
  }
}
