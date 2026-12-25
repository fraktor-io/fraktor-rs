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

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::dispatch::calling_thread::{CountedTask, ManualTask};
use crate::kernel::dispatch::mailbox::MailboxCell;

pub(super) struct ManualQueue<C> {
  pub(super) tasks: VecDeque<CountedTask<C>>,
  /// How many runs of each mailbox the list holds, by the mailbox's
  /// address, so that a closing mailbox without a waiting run is told so
  /// without walking the list.
  pub(super) queued_runs: BTreeMap<usize, usize>,
  /// How many envelopes the list holds for each recipient.
  pub(super) queued_envelopes: BTreeMap<(u64, u32), usize>,
  /// Recipients to which a pool thread is currently delivering a boundary
  /// envelope.
  pub(super) busy_recipients: BTreeSet<(u64, u32)>,
}

impl<C: MailboxCell> ManualQueue<C> {
  pub(super) fn new() -> Self {
    Self {
      tasks: VecDeque::new(),
      queued_runs: BTreeMap::new(),
      queued_envelopes: BTreeMap::new(),
      busy_recipients: BTreeSet::new(),
    }
  }

  /// Returns the recipient of a boundary envelope task.
  pub(super) fn recipient_of(task: &ManualTask<C>) -> Option<(u64, u32)> {
    match task {
      | ManualTask::Envelope(envelope) => envelope.recipient().map(ActorRef::key),
      | _ => None,
    }
  }

  /// Returns whether a thread already delivers to the recipient of `task`.
  fn is_recipient_busy(&self, task: &ManualTask<C>) -> bool {
    !self.busy_recipients.is_empty()
      && Self::recipient_of(task).is_some_and(|recipient| self.busy_recipients.contains(&recipient))
  }

  /// Returns whether every task of the list waits for a busy recipient turn.
  fn waits_for_turns(&self) -> bool {
    if self.busy_recipients.is_empty() {
      return false;
    }
    let of_recipients: usize = self.busy_recipients.iter().filter_map(|busy| self.queued_envelopes.get(busy)).sum();
    self.tasks.len() <= of_recipients
  }

  /// Puts `task` at the back of the list.
  pub(super) fn push(&mut self, task: CountedTask<C>) {
    self.count_in(&task);
    self.tasks.push_back(task);
  }

  /// Takes the task at `index` out of the list.
  pub(super) fn remove(&mut self, index: usize) -> Option<CountedTask<C>> {
    let task = self.tasks.remove(index)?;
    match &*task {
      | ManualTask::Run(run) => Self::count_out(&mut self.queued_runs, run.mailbox_address()),
      | ManualTask::Envelope(envelope) => {
        if let Some(recipient) = envelope.recipient() {
          Self::count_out(&mut self.queued_envelopes, recipient.key());
        }
      },
      | ManualTask::TerminationCallbacks(_) => {},
    }
    Some(task)
  }

  fn count_out<K: Ord>(counts: &mut BTreeMap<K, usize>, key: K) {
    if let Some(count) = counts.get_mut(&key) {
      *count -= 1;
      if *count == 0 {
        counts.remove(&key);
      }
    }
  }

  pub(super) fn count_in(&mut self, task: &ManualTask<C>) {
    match task {
      | ManualTask::Run(run) => *self.queued_runs.entry(run.mailbox_address()).or_insert(0) += 1,
      | ManualTask::Envelope(envelope) => {
        if let Some(recipient) = envelope.recipient() {
          *self.queued_envelopes.entry(recipient.key()).or_insert(0) += 1;
        }
      },
      | ManualTask::TerminationCallbacks(_) => {},
    }
  }

  /// Returns whether any task can be taken now.
  pub(super) fn has_runnable(&self) -> bool {
    !self.tasks.is_empty()
  }

  /// The first runnable task that `wanted` accepts.
  pub(super) fn runnable_index_where(&self, wanted: &dyn Fn(&ManualTask<C>) -> bool) -> Option<usize> {
    if self.waits_for_turns() {
      return None;
    }
    for (index, task) in self.tasks.iter().enumerate() {
      if !self.is_recipient_busy(task) && wanted(task) {
        return Some(index);
      }
    }
    None
  }

  /// The first task that a caller which runs every task can take now.
  pub(super) fn first_runnable(&self, pooled: bool) -> Option<usize> {
    if pooled {
      self.runnable_index_where(&|_| true)
    } else {
      (!self.tasks.is_empty()).then_some(0)
    }
  }
}
