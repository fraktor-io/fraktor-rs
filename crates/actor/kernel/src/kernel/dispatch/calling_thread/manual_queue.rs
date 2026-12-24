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

//! Ordered task queue and turn-tracking state for [`super::ManualExecutor`].

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::dispatch::calling_thread::{CountedTask, ManualTask};
use crate::kernel::dispatch::mailbox::MailboxCell;

pub(super) struct ManualQueue<C> {
  pub(super) tasks: VecDeque<CountedTask<C>>,
  pub(super) user_busy: bool,
  /// How many runs of each mailbox the list holds, by the mailbox's
  /// address, so that a closing mailbox without a waiting run is told so
  /// without walking the list.
  pub(super) queued_runs: BTreeMap<usize, usize>,
  /// How many envelopes the list holds for each recipient, so that a
  /// guardian's `Supervise` finds the guardian's first normal message
  /// without walking a list that holds none.
  pub(super) queued_envelopes: BTreeMap<(u64, u32), usize>,
  /// The `/user` guardian whose turn the list keeps.
  pub(super) user_guardian: Option<(u64, u32)>,
  /// How many tasks of the list run in the `/user` turn, so that whether
  /// any task can run is known without walking a list whose front waits
  /// for a busy turn.
  pub(super) user_turn_tasks: usize,
  /// The `/system` guardian, once a child waits for it.
  pub(super) system_guardian: Option<(u64, u32)>,
  /// The recipients, `/user` aside, to which a thread of the pool delivers
  /// now. A second thread leaves their envelopes in the list, so a recipient
  /// without a mailbox takes what it is sent one at a time and in order, as
  /// an actor does (#2395).
  pub(super) busy_recipients: BTreeSet<(u64, u32)>,
}

impl<C: MailboxCell> ManualQueue<C> {
  pub(super) fn new() -> Self {
    Self {
      tasks: VecDeque::new(),
      user_busy: false,
      queued_runs: BTreeMap::new(),
      queued_envelopes: BTreeMap::new(),
      user_guardian: None,
      user_turn_tasks: 0,
      system_guardian: None,
      busy_recipients: BTreeSet::new(),
    }
  }

  /// Returns the recipient without a mailbox whose turn `task` is, for a task
  /// that is not one of the `/user` guardian's.
  pub(super) fn recipient_of(&self, task: &ManualTask<C>) -> Option<(u64, u32)> {
    match task {
      | ManualTask::Envelope(envelope) => envelope.recipient().map(ActorRef::key),
      | ManualTask::SystemGuardianSupervise(_) => self.system_guardian,
      | _ => None,
    }
  }

  /// Returns whether a thread already delivers to the recipient of `task`.
  fn is_recipient_busy(&self, task: &ManualTask<C>) -> bool {
    !self.busy_recipients.is_empty()
      && self.recipient_of(task).is_some_and(|recipient| self.busy_recipients.contains(&recipient))
  }

  /// Returns whether every task of the list waits for a turn that runs now,
  /// without walking the list.
  fn waits_for_turns(&self) -> bool {
    if self.busy_recipients.is_empty() {
      return false;
    }
    let of_recipients: usize = self.busy_recipients.iter().filter_map(|busy| self.queued_envelopes.get(busy)).sum();
    let of_user = if self.user_busy { self.user_turn_tasks } else { 0 };
    self.tasks.len() <= of_recipients + of_user
  }

  /// Puts `task` at the back of the list.
  pub(super) fn push(&mut self, task: CountedTask<C>) {
    self.count_in(&task);
    self.tasks.push_back(task);
  }

  /// Takes the task at `index` out of the list.
  pub(super) fn remove(&mut self, index: usize) -> Option<CountedTask<C>> {
    let task = self.tasks.remove(index)?;
    if task.is_user_turn(self.user_guardian) {
      self.user_turn_tasks -= 1;
    }
    match &*task {
      | ManualTask::Run(run) => Self::count_out(&mut self.queued_runs, run.mailbox_address()),
      | ManualTask::Envelope(envelope) => {
        if let Some(recipient) = envelope.recipient() {
          Self::count_out(&mut self.queued_envelopes, recipient.key());
        }
      },
      | _ => {},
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
    if task.is_user_turn(self.user_guardian) {
      self.user_turn_tasks += 1;
    }
    match task {
      | ManualTask::Run(run) => *self.queued_runs.entry(run.mailbox_address()).or_insert(0) += 1,
      | ManualTask::Envelope(envelope) => {
        if let Some(recipient) = envelope.recipient() {
          *self.queued_envelopes.entry(recipient.key()).or_insert(0) += 1;
        }
      },
      | _ => {},
    }
  }

  pub(super) fn holds_envelopes_for(&self, guardian: (u64, u32)) -> bool {
    self.queued_envelopes.contains_key(&guardian)
  }

  /// Returns whether the first task can be taken now.
  fn front_is_runnable(&self) -> bool {
    self
      .tasks
      .front()
      .is_some_and(|first| !first.is_user_turn(self.user_guardian) || (!self.user_busy && first.is_ready()))
  }

  /// Returns whether any task can be taken now, without walking the list.
  pub(super) fn has_runnable(&self) -> bool {
    self.front_is_runnable() || self.tasks.len() > self.user_turn_tasks
  }

  pub(super) fn insert_user_task(&mut self, task: CountedTask<C>, guardian: Option<(u64, u32)>) {
    let index = self.tasks.iter().rposition(|waiting| waiting.is_user_turn(guardian)).map_or(0, |i| i + 1);
    self.count_in(&task);
    self.tasks.insert(index, task);
  }

  /// The first runnable task that `wanted` accepts: a task that is not a
  /// turn of the guardian, or the guardian's first turn when it is ready and
  /// no turn runs. The guardian's turns keep their order among themselves,
  /// whoever runs them. What a busy recipient is sent waits for that delivery
  /// to end. The walk stops at the first match.
  pub(super) fn runnable_index_where(&self, wanted: &dyn Fn(&ManualTask<C>) -> bool) -> Option<usize> {
    if self.waits_for_turns() {
      return None;
    }
    let mut seen_turn = false;
    for (index, task) in self.tasks.iter().enumerate() {
      let is_turn = task.is_user_turn(self.user_guardian);
      let free = if is_turn { !seen_turn && !self.user_busy && task.is_ready() } else { !self.is_recipient_busy(task) };
      if free && wanted(task) {
        return Some(index);
      }
      seen_turn |= is_turn;
    }
    None
  }

  /// The first task that a caller which runs every task can take now. Without a
  /// pool, only what is sent to `/user` waits for a delivery to end.
  pub(super) fn first_runnable(&self, pooled: bool) -> Option<usize> {
    if pooled {
      self.runnable_index_where(&|_| true)
    } else if self.front_is_runnable() {
      Some(0)
    } else if self.tasks.len() > self.user_turn_tasks {
      self.tasks.iter().position(|task| !task.is_user_turn(self.user_guardian))
    } else {
      None
    }
  }
}
