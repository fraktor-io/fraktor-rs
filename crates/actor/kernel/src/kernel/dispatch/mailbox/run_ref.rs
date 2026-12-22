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

//! The name of a run, which a ticket carries to the executor.

use fraktor_actor_kernel_domain::dispatch::mailbox::RunNumber;

use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::MailboxRun;
use crate::kernel::sync::Arc;

/// Names one run of a mailbox, wherever that run waits.
///
/// It owns nothing: the run may have been taken by somebody else, and only
/// [`claim`](Self::claim) or the list of the system tells.
pub(crate) struct RunRef<C> {
  mailbox: Arc<Mailbox<C>>,
  number: RunNumber,
}

impl<C> Clone for RunRef<C> {
  fn clone(&self) -> Self {
    Self { mailbox: Arc::clone(&self.mailbox), number: self.number }
  }
}

impl<C> RunRef<C> {
  pub(super) fn new(mailbox: Arc<Mailbox<C>>, number: RunNumber) -> Self {
    Self { mailbox, number }
  }
}

impl<C: MailboxCell> RunRef<C> {
  /// Takes the run out of its mailbox, if it still waits there.
  ///
  /// # Errors
  ///
  /// Hands the name back when the run has left the mailbox.
  pub(crate) fn claim(self) -> Result<MailboxRun<C>, Self> {
    if self.mailbox.waiting.take(self.number) {
      Ok(MailboxRun::numbered(self.mailbox, self.number))
    } else {
      Err(self)
    }
  }

  /// Returns whether the mailbox of the run has closed, for the thread that
  /// has just left the run there.
  pub(crate) fn mailbox_is_closed(&self) -> bool {
    self.mailbox.status.is_closed_seq_cst()
  }

  /// Returns whether this names `run`.
  pub(crate) fn names(&self, run: &MailboxRun<C>) -> bool {
    run.is_for(&self.mailbox) && run.number() == Some(self.number)
  }
}
