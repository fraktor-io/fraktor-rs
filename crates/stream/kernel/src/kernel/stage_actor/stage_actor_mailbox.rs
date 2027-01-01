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

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, drop_one_by_one::DropOneByOne, message::Message};
use fraktor_stream_domain::actor_interop::{StageActorDispatch, TellOutcome};

use super::StageActorMailboxState;
use crate::kernel::{
  stage::{AsyncBinding, AsyncInput},
  sync::LockCell,
};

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
      state: LockCell::new(StageActorMailboxState {
        dispatch: StageActorDispatch::Idle,
        queue: DropOneByOne(VecDeque::new()),
      }),
      binding,
    }
  }

  /// Elects the drain under the mailbox lock. An interpreter without an actor gets it there, so
  /// that a stop discards it; an actor gets it as a message once the lock is released.
  pub(crate) fn tell(&self, sender: ActorRef, message: Message) {
    let Some(inputs) = self.binding.queue().upgrade() else {
      return;
    };
    let (rejected, hosted) = self.state.with(|state| {
      let outcome = state.dispatch.tell_outcome(false);
      state.dispatch = state.dispatch.after_tell(outcome);
      if outcome == TellOutcome::Dropped {
        (Some((sender, message)), None)
      } else {
        state.queue.push_back((sender, message));
        let scheduled = outcome == TellOutcome::QueuedAndScheduleDrain;
        (None, scheduled.then(|| self.drain_input()).and_then(|input| inputs.queue_or_return(input)))
      }
    });
    if let Some(input) = hosted {
      inputs.send(input);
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
    let hosted = self.state.with(|state| {
      state.dispatch = state.dispatch.after_drain(state.queue.is_empty(), false);
      let scheduled = state.dispatch == StageActorDispatch::Scheduled;
      scheduled.then(|| self.drain_input()).and_then(|input| inputs.queue_or_return(input))
    });
    if let Some(input) = hosted {
      inputs.send(input);
    }
  }

  const fn drain_input(&self) -> AsyncInput {
    AsyncInput::StageActorDrain { stage: self.binding.stage() }
  }

  /// Stops the dispatch and returns the messages to release after unregistering the actor.
  pub(crate) fn close(&self) -> DropOneByOne<VecDeque<(ActorRef, Message)>> {
    self.state.with(|state| {
      state.dispatch = state.dispatch.after_drain(state.queue.is_empty(), true);
      mem::take(&mut state.queue)
    })
  }
}
