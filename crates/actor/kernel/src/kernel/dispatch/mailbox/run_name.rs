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

//! The name of a run, which whoever hands its mailbox over keeps.

use fraktor_actor_kernel_domain::dispatch::mailbox::RunNumber;

use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;

/// Names one run that waits in its mailbox, for the thread that hands the
/// mailbox to an executor.
///
/// The executor gets the mailbox and knows no number. The thread looks at its
/// own reference again when the executor refuses, as Pekko's
/// `registerForExecution` calls `mbox.setAsIdle()` (`Dispatcher.scala:146-171`).
/// The run may be gone by then and a newer one may wait, which the number
/// tells apart.
pub(crate) struct RunName<'a, C> {
  mailbox: &'a Mailbox<C>,
  number: RunNumber,
}

impl<C> Clone for RunName<'_, C> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<C> Copy for RunName<'_, C> {}

impl<'a, C: MailboxCell> RunName<'a, C> {
  pub(crate) fn new(mailbox: &'a Mailbox<C>, number: RunNumber) -> Self {
    Self { mailbox, number }
  }

  /// Takes the run out of its mailbox and returns whether it still waited
  /// there. The caller then owns its reservation.
  pub(crate) fn claim(self) -> bool {
    self.mailbox.waiting.take(self.number)
  }

  /// Returns the mailbox of the run.
  pub(crate) fn mailbox(self) -> &'a Mailbox<C> {
    self.mailbox
  }
}
