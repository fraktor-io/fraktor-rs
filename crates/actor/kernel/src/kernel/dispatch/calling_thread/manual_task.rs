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

//! One piece of work that waits for the dispatcher a caller drives by hand.

use alloc::boxed::Box;
use alloc::vec::Vec;

use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::MailboxRun;
use crate::kernel::message::Envelope;

/// What waits in a [`ManualExecutor`](super::ManualExecutor).
pub(crate) enum ManualTask<C> {
  /// A run of a mailbox that won its scheduled bit on a hand-driven dispatcher.
  Run(MailboxRun<C>),
  /// An envelope the executor delivers itself: one that came across the
  /// shard boundary, or one a closed or full mailbox with no refused route
  /// installed turned away, which goes to dead letters when the executor
  /// reaches it.
  Envelope(Envelope),
  /// System termination callbacks and final completion on a system whose
  /// default dispatcher has no pool executor (`ActorSystem.scala:1335-1364`).
  TerminationCallbacks(Vec<Box<dyn FnOnce() + Send + 'static>>),
}

impl<C: MailboxCell> ManualTask<C> {
  /// Returns whether the task handles work of the system itself: a run whose
  /// mailbox holds system messages, such as `Create`, `Supervise` or
  /// `Terminate`, or the end of the system. A run with normal messages only
  /// and an envelope are not.
  pub(super) fn is_system_work(&self) -> bool {
    match self {
      | ManualTask::Run(run) => run.mailbox().has_system_messages(),
      | ManualTask::Envelope(_) => false,
      | ManualTask::TerminationCallbacks(_) => true,
    }
  }
}
