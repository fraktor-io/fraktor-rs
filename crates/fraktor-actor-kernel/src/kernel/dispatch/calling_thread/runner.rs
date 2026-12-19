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

//! Where a run of a calling-thread mailbox goes.

use alloc::boxed::Box;

use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::MailboxRun;

/// Runs a reserved run of a calling-thread mailbox on the current thread,
/// or hands it back when that thread cannot hold the system's permit (#259).
pub(crate) struct CallingThreadRunner<C> {
  run: Box<dyn Fn(MailboxRun<C>) -> Option<MailboxRun<C>> + Send + Sync>,
}

impl<C: MailboxCell> CallingThreadRunner<C> {
  pub(crate) fn new(run: impl Fn(MailboxRun<C>) -> Option<MailboxRun<C>> + Send + Sync + 'static) -> Self {
    Self { run: Box::new(run) }
  }

  /// Runs `run` here, or hands it back.
  pub(crate) fn run(&self, run: MailboxRun<C>) -> Option<MailboxRun<C>> {
    (self.run)(run)
  }
}
