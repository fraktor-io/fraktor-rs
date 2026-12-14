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

//! The MPSC queue of a stage actor's lazy dispatch (`StageActor.LazyDispatch`, `GraphStage.scala:345-470`).

use alloc::collections::VecDeque;
use core::mem;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel_domain::actor_interop::{StageActorDispatch, TellOutcome};

use super::StageActorMailboxState;
use crate::kernel::{stage::AsyncBinding, sync::LockCell};

#[cfg(test)]
mod tests;

/// Messages told to a lazy stage actor, waiting for the drain the first tell elected.
pub(crate) struct StageActorMailbox {
  state: LockCell<StageActorMailboxState>,
  binding: AsyncBinding,
}

impl StageActorMailbox {
  pub(crate) fn new(binding: AsyncBinding) -> Self {
    Self {
      state: LockCell::new(StageActorMailboxState { dispatch: StageActorDispatch::Idle, queue: VecDeque::new() }),
      binding,
    }
  }

  /// Elects and queues the drain while holding the mailbox lock so stop cannot discard
  /// the stage's interpreter inputs before an elected drain reaches the queue.
  pub(crate) fn tell(&self, sender: ActorRef, message: Message) {
    let Some(inputs) = self.binding.queue().upgrade() else {
      return;
    };
    let (rejected, scheduled) = self.state.with(|state| {
      let outcome = state.dispatch.tell_outcome(false);
      state.dispatch = state.dispatch.after_tell(outcome);
      if outcome == TellOutcome::Dropped {
        (Some((sender, message)), false)
      } else {
        state.queue.push_back((sender, message));
        let scheduled = outcome == TellOutcome::QueuedAndScheduleDrain;
        if scheduled {
          inputs.schedule_stage_actor_drain(self.binding.stage());
        }
        (None, scheduled)
      }
    });
    if scheduled {
      inputs.wake();
    }
    drop(rejected);
  }

  /// Takes the next message for the drain.
  pub(crate) fn poll(&self) -> Option<(ActorRef, Message)> {
    self.state.with(|state| state.queue.pop_front())
  }

  /// Ends a drain batch: publishes `Idle` only when the queue is empty (the recheck happens under
  /// the same lock as the tells), or schedules another drain.
  pub(crate) fn finish_batch(&self) {
    let Some(inputs) = self.binding.queue().upgrade() else {
      return;
    };
    let scheduled = self.state.with(|state| {
      state.dispatch = state.dispatch.after_drain(state.queue.is_empty(), false);
      let scheduled = state.dispatch == StageActorDispatch::Scheduled;
      if scheduled {
        inputs.schedule_stage_actor_drain(self.binding.stage());
      }
      scheduled
    });
    if scheduled {
      inputs.wake();
    }
  }

  /// Stops the dispatch and returns the messages to release after unregistering the actor.
  pub(crate) fn close(&self) -> VecDeque<(ActorRef, Message)> {
    self.state.with(|state| {
      state.dispatch = state.dispatch.after_drain(state.queue.is_empty(), true);
      mem::take(&mut state.queue)
    })
  }
}
