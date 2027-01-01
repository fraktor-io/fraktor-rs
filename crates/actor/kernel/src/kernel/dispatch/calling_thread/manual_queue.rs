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

//! Ordered task queue for [`super::ManualExecutor`].

use alloc::collections::{BTreeMap, VecDeque};

use crate::kernel::dispatch::calling_thread::{CountedTask, ManualTask};
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::drop_one_by_one::DropOneByOne;

pub(super) struct ManualQueue<C> {
  pub(super) tasks: DropOneByOne<VecDeque<CountedTask<C>>>,
  /// How many runs of each mailbox the list holds, by the mailbox's
  /// address, so that a closing mailbox without a waiting run is told so
  /// without walking the list.
  pub(super) queued_runs: BTreeMap<usize, usize>,
}

impl<C: MailboxCell> ManualQueue<C> {
  pub(super) fn new() -> Self {
    Self { tasks: DropOneByOne::default(), queued_runs: BTreeMap::new() }
  }

  /// Puts `task` at the back of the list.
  pub(super) fn push(&mut self, task: CountedTask<C>) {
    self.count_in(&task);
    self.tasks.push_back(task);
  }

  /// Takes the task at `index` out of the list.
  pub(super) fn remove(&mut self, index: usize) -> Option<CountedTask<C>> {
    let task = self.tasks.remove(index)?;
    if let ManualTask::Run(run) = &*task {
      let mailbox = run.mailbox_address();
      if let Some(count) = self.queued_runs.get_mut(&mailbox) {
        *count -= 1;
        if *count == 0 {
          self.queued_runs.remove(&mailbox);
        }
      }
    }
    Some(task)
  }

  pub(super) fn count_in(&mut self, task: &ManualTask<C>) {
    if let ManualTask::Run(run) = task {
      *self.queued_runs.entry(run.mailbox_address()).or_insert(0) += 1;
    }
  }

  /// Returns whether any task can be taken now.
  pub(super) fn has_runnable(&self) -> bool {
    !self.tasks.is_empty()
  }

  /// The first task that `wanted` accepts.
  pub(super) fn index_where(&self, wanted: &dyn Fn(&ManualTask<C>) -> bool) -> Option<usize> {
    self.tasks.iter().position(|task| wanted(task))
  }
}
