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

//! The guard that keeps the unhandled system messages of a batch on unwind.

use core::mem;

use super::{Mailbox, MailboxCell};
use crate::kernel::dispatch::mailbox::SystemQueue;

// On unwind, restore the unhandled tail in FIFO order while open.
// If closed, drop the tail outside the gate.
pub(super) struct SystemBatchGuard<'a, C: MailboxCell> {
  pub(super) mailbox: &'a Mailbox<C>,
  pub(super) batch: SystemQueue,
}

impl<C: MailboxCell> Drop for SystemBatchGuard<'_, C> {
  fn drop(&mut self) {
    let tail = mem::take(&mut self.batch);
    if tail.is_empty() {
      return;
    }
    if self.mailbox.is_closed() {
      drop(tail);
    } else {
      self.mailbox.restore_system_batch(tail);
    }
  }
}
