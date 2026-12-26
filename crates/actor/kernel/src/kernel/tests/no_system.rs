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

//! A way into a system that runs nothing.

use crate::kernel::dispatch::mailbox::{HandledRun, MailboxRun};
use crate::kernel::dispatch::pool::{ExecutorLink, SlotRunner};
use crate::kernel::sync::Arc;

/// Lets the threads of the executors into no system, for a test that looks at
/// what the executors get.
pub(crate) struct NoSystem;

impl<C> SlotRunner<C> for NoSystem {
  fn run_ticket(&self, _slot: usize) {}

  fn run_mailbox(&self, run: MailboxRun<C>) -> Option<HandledRun<C>> {
    drop(run);
    None
  }

  fn follow_up(&self, _again: Option<MailboxRun<C>>, _link: &ExecutorLink<C>) {
    panic!("no run is handled")
  }

  fn hold(&self) -> Option<Arc<dyn SlotRunner<C>>> {
    Some(Arc::new(Self))
  }
}
