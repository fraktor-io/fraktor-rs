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

//! How the [`Mailbox`] of one actor gets a queue that is made after the actor's reference,
//! and lets go of it.

use fraktor_actor_port::PanicPayload;

use super::{Mailbox, MailboxCell};
use crate::kernel::{
  actor::actor_ref::ActorRef,
  dispatch::{
    balancing_dispatcher::BalancingTeam,
    mailbox::Refused,
    message_queue::{ClassifiedEnvelope, CustomQueue, CustomQueueUse, MessageQueue, Moved, UnstartedQueue},
  },
  drop_one_by_one::DropOneByOne,
  execution_host,
  sync::Arc,
};

impl<C: MailboxCell> Mailbox<C> {
  /// Marks the mailbox whose queue the user's mailbox type makes for its actor.
  pub(crate) fn with_custom_queue(mut self, custom: Option<Arc<CustomQueue>>) -> Self {
    self.custom = custom;
    self
  }

  /// Makes the queue that the user's mailbox type names, for the finished reference of
  /// the actor, as Pekko's `init` creates the mailbox for its cell
  /// (`dungeon/Dispatch.scala:78-115`, `Dispatcher.scala:123-124`). An attached actor
  /// gets its queue in its guardian's turn instead
  /// ([`build_unstarted_queue`](Self::build_unstarted_queue)), and any other kind of
  /// queue is there already.
  ///
  /// The factory may hand the reference to others. What they send once the queue is
  /// there waits until the actor has its `Create`.
  ///
  /// # Errors
  ///
  /// Returns what the factory threw. The mailbox is closed then.
  pub(crate) fn make_queue(&self, owner: &ActorRef) -> Result<(), PanicPayload> {
    let Some(custom) = self.custom.as_ref().filter(|_| self.unstarted.is_none()) else {
      return Ok(());
    };
    self.hold_start();
    execution_host::catch_unwind(|| custom.make(owner)).inspect_err(|_| self.close_after_failed_creation())
  }

  /// Preserves the creation failure even if the custom queue panics in `drain`.
  pub(crate) fn close_after_failed_creation(&self) {
    execution_host::ignore_unwind(|| drop(self.close()));
  }

  /// Returns the queue of an attached actor that waits for its guardian.
  pub(crate) fn unstarted_queue(&self) -> Option<&Arc<UnstartedQueue>> {
    self.unstarted.as_ref()
  }

  /// Builds an attached actor's real queue ([`UnstartedQueue::build_and_move`]).
  ///
  /// The enqueues are not noted for a router's head: the head has not started,
  /// and only this thread opens its routing before that.
  ///
  /// The start asks for the runs of the messages that are moved here, one for each
  /// ([`start`](Self::start)).
  ///
  /// `failed` gets what the send of a message threw. When `failed` unwinds itself, the move
  /// ends, and its panic comes back beside the one of the queue factory.
  pub(crate) fn build_unstarted_queue(
    &self,
    owner: &ActorRef,
    mut refused: impl FnMut(Refused),
    mut failed: impl FnMut(PanicPayload),
  ) -> Moved {
    let put = |real: &dyn MessageQueue, classified: ClassifiedEnvelope| match &self.team {
      | Some(team) => team.put(classified),
      | None => real.enqueue_classified(classified),
    };
    // The real queue knows that it has no room, and the mailbox whether it has closed.
    let mut report = |outcome: Refused| match outcome {
      | Refused::Full(envelope) => refused(Refused::one(envelope, self.refusal())),
      | other => refused(other),
    };
    let Some(unstarted) = &self.unstarted else {
      return Moved::default();
    };
    let mut moved = unstarted.build_and_move(
      owner,
      || self.status.is_closed(),
      || self.final_drain.has_run(),
      put,
      &mut report,
      &mut failed,
    );
    if let Some(team) = self.team.as_ref().filter(|_| moved.broken_by.is_none()) {
      let refused_late = execution_host::catch_unwind(|| Self::refuse_late_of_team(team, &mut report, &mut failed));
      moved.broken_by = DropOneByOne(refused_late.err());
    }
    moved
  }

  /// Takes what the queue of a `team` that has ended got late to dead letters with `report`.
  /// Each envelope is one send, whose failure `failed` gets.
  fn refuse_late_of_team(
    team: &BalancingTeam<C>,
    report: &mut dyn FnMut(Refused),
    failed: &mut dyn FnMut(PanicPayload),
  ) {
    match execution_host::catch_unwind(|| DropOneByOne(team.take_late())) {
      | Ok(late) => late.into_iter().for_each(|envelope| {
        if let Err(thrown) = execution_host::catch_unwind(|| report(Refused::Closed(envelope))) {
          failed(thrown);
        }
      }),
      | Err(thrown) => failed(thrown),
    }
  }

  /// Returns whether the queue of an actor that starts at once is still to be made. Such
  /// a mailbox takes no message (`dungeon/Dispatch.scala:78-115` reads no mailbox then).
  pub(crate) fn awaits_queue(&self) -> bool {
    // In this order: a mailbox that has let go of its queue has closed before.
    self.unstarted.is_none() && self.custom.as_ref().is_some_and(|custom| custom.is_vacant()) && !self.is_closed()
  }

  /// Keeps a queue of the user's while the returned use lasts, also when the mailbox
  /// closes meanwhile. So a sender finds what it has put there late.
  pub(crate) fn hold_queue(&self) -> Option<CustomQueueUse<'_>> {
    self.custom.as_ref()?.enter()
  }

  /// Lets go of the queue that the user's mailbox type made for the actor, as
  /// `unregister` swaps the mailbox of the cell (`AbstractDispatcher.scala:279-284`).
  pub(super) fn release_queue(&self) -> Option<Arc<dyn MessageQueue>> {
    self.custom.as_ref()?.release()
  }
}
