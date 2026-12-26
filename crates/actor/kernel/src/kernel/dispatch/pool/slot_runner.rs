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

//! The way of the threads of the executors into a system.

use crate::kernel::dispatch::mailbox::{HandledRun, MailboxRun};
use crate::kernel::dispatch::pool::ExecutorLink;
use crate::kernel::sync::Arc;

/// Lets the threads of the executors into a system.
pub(crate) trait SlotRunner<C>: Send + Sync {
  /// Runs the first runnable task of the executor `slot` in the list of the
  /// system.
  fn run_ticket(&self, slot: usize);

  /// Handles the messages of `run`, whose mailbox the thread got from its
  /// executor, and leaves the mailbox scheduled. Returns `None` when the system
  /// has ended, which drops the run. The mailbox then gives its [`ExecutorLink`]
  /// up as well, as it does for a run that unwinds.
  fn run_mailbox(&self, run: MailboxRun<C>) -> Option<HandledRun<C>>;

  /// Does what comes after a run, once its mailbox is idle: hands `again`, the
  /// next run of the mailbox, to the executor through `link`, and then does the
  /// work that the system has left for the end of a run.
  fn follow_up(&self, again: Option<MailboxRun<C>>, link: &ExecutorLink<C>);

  /// Returns a way that keeps the system, for a mailbox attached to it, or
  /// `None` once the system is gone.
  fn hold(&self) -> Option<Arc<dyn SlotRunner<C>>>;
}
