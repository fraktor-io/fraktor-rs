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

//! A task of the list with its place in the count of the system's live work.

use core::ops::Deref;

use crate::kernel::dispatch::calling_thread::ManualTask;
use crate::kernel::dispatch::calling_thread::WorkShare;
use crate::kernel::dispatch::mailbox::MailboxRun;

/// A task of a [`ManualExecutor`](super::ManualExecutor) and its place in the
/// count of the system's live work.
///
/// The fields are dropped in this order, so a task that is dropped without
/// having run is no longer counted when its value goes. That value may run the
/// user's code, such as the `Drop` of a message, and a caller that waits for
/// the end in there would otherwise wait for itself.
pub(crate) struct CountedTask<C> {
  share: Option<WorkShare>,
  task: ManualTask<C>,
  user_boundary_snapshot: bool,
}

impl<C> CountedTask<C> {
  /// `task` with the place `share` holds for it.
  pub(super) fn new(share: Option<WorkShare>, task: ManualTask<C>) -> Self {
    Self { share, task, user_boundary_snapshot: false }
  }

  /// Marks this task as part of the one-time boundary snapshot drained before
  /// `/user` hands off to `/system` (#2611).
  pub(super) const fn mark_user_boundary_snapshot(&mut self) {
    self.user_boundary_snapshot = true;
  }

  /// Returns whether this task belongs to `/user`'s one-time boundary snapshot
  /// (#2611).
  pub(crate) const fn is_user_boundary_snapshot(&self) -> bool {
    self.user_boundary_snapshot
  }

  /// Returns the task to run, and before it the share to hold until the frame
  /// it runs in is left.
  pub(crate) fn into_parts(self) -> (Option<WorkShare>, ManualTask<C>) {
    (self.share, self.task)
  }

  /// Returns the task for something else than a run. It no longer counts.
  pub(crate) fn into_task(self) -> ManualTask<C> {
    self.task
  }
}

/// A run needs no share, because it holds a reservation of its own.
impl<C> From<MailboxRun<C>> for CountedTask<C> {
  fn from(run: MailboxRun<C>) -> Self {
    Self { share: None, task: ManualTask::Run(run), user_boundary_snapshot: false }
  }
}

impl<C> Deref for CountedTask<C> {
  type Target = ManualTask<C>;

  fn deref(&self) -> &ManualTask<C> {
    &self.task
  }
}
