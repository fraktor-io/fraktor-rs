// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal command stash kept outside `on_persist_failure` supervision so waiting commands
//! survive backoff restarts (`EventSourcedBehaviorImpl.scala:145-146,237-242`).

use alloc::{collections::VecDeque, sync::Arc};
use core::mem;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use spin::Mutex;

use crate::{behavior::UserStash, internal::Input};

#[cfg(test)]
#[path = "shared_stash_test.rs"]
mod tests;

struct StashInner<M: 'static> {
  /// Each input is dropped by itself, wherever the stash goes (`EventSourcedBehaviorImpl.scala:237-242`).
  waiting: DropOneByOne<VecDeque<Input<M>>>,
  stashed_commands: u64,
}

/// Bounded FIFO buffer for commands arriving during recovery, persisting, or snapshotting.
pub(crate) struct SharedStash<M: 'static> {
  capacity: u64,
  user: Option<Arc<UserStash<M>>>,
  inner: Mutex<StashInner<M>>,
}

impl<M: 'static> SharedStash<M> {
  pub(crate) fn new(capacity: u64) -> Self {
    Self {
      capacity,
      user: None,
      inner: Mutex::new(StashInner { waiting: DropOneByOne::default(), stashed_commands: 0 }),
    }
  }

  /// The bridge supplies its actor-owned stash. A direct effector owns its own buffers.
  pub(crate) fn with_user_stash(mut self, user: Option<Arc<UserStash<M>>>) -> Self {
    self.user = user;
    self
  }

  /// Tries to stash `input`. Returns `Ok(())` when stashed, or `Err(input)` on overflow.
  pub(crate) fn stash(&self, input: Input<M>) -> Result<(), Input<M>> {
    let mut inner = self.inner.lock();
    let is_command = input.is_command();
    if is_command && inner.stashed_commands >= self.capacity {
      return Err(input);
    }
    inner.stashed_commands += u64::from(is_command);
    inner.waiting.push_back(input);
    Ok(())
  }

  /// Returns how many commands wait, and how many may.
  pub(crate) fn usage(&self) -> (u64, u64) {
    (self.inner.lock().stashed_commands, self.capacity)
  }

  /// Appends a non-command stop request that never overflows the stash.
  pub(crate) fn push_stop(&self, stop: Input<M>) {
    self.inner.lock().waiting.push_back(stop);
  }

  /// Removes and returns the oldest waiting input, if any.
  pub(crate) fn pop_front(&self) -> Option<Input<M>> {
    let mut inner = self.inner.lock();
    let input = inner.waiting.pop_front()?;
    inner.stashed_commands -= u64::from(input.is_command());
    Some(input)
  }

  /// A poison pill can arrive before recovery has re-registered the outstanding
  /// user turns. Inactive user messages do not delay stopping (ReplayingEvents.scala:305-309).
  pub(crate) fn is_empty(&self) -> bool {
    self.inner.lock().waiting.is_empty() && !self.user.as_ref().is_some_and(|stash| stash.is_draining())
  }

  /// Returns whether any stashed command is waiting.
  pub(crate) fn has_commands(&self) -> bool {
    self.inner.lock().stashed_commands > 0
  }

  /// Returns whether a deferred stop request is queued.
  pub(crate) fn awaits_stop(&self) -> bool {
    self.inner.lock().waiting.iter().any(Input::requests_stop)
  }

  /// Removes and returns all waiting inputs, resetting the command counter to zero.
  pub(crate) fn take_all(&self) -> DropOneByOne<VecDeque<Input<M>>> {
    let mut inner = self.inner.lock();
    inner.stashed_commands = 0;
    mem::take(&mut inner.waiting)
  }

  /// Clears all waiting inputs without reporting them (`EventSourcedBehaviorImpl.scala:237-242`).
  pub(crate) fn clear(&self) {
    let drained = self.take_all();
    drop(drained);
    if let Some(user) = &self.user {
      user.clear();
    }
  }
}
