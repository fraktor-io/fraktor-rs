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

//! Command-handling context passed to [`PersistentActorBehavior::receive_command`](super::PersistentActorBehavior::receive_command)
//! and persist/defer callbacks.

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath, actor_ref::ActorRef, error::StashOverflowException, supervision::ActorError, ActorContext,
  },
  message::Message,
};
use fraktor_persistence_domain::event_sourcing::SnapshotSelectionCriteria;

use super::{pending_handler_invocation::PersistCallback, runtime_state::RuntimeState, PersistentActorBehavior};
use crate::delivery::{DeliveryError, DeliverySnapshot};

/// Mutable context for a classic persistent actor while handling commands or persist callbacks.
///
/// Exposes `persist`, `persist_all`, `persist_async`, `persist_all_async`, `defer`, `defer_async`,
/// user `stash`/`unstash_all` (separate from the internal stash), `delete_messages`, snapshot
/// operations, and integrated `AtLeastOnceDelivery` operations.
pub struct CommandContext<'a, 'ctx, B: PersistentActorBehavior> {
  pub(super) actor_ctx: &'a mut ActorContext<'ctx>,
  pub(super) runtime: &'a mut RuntimeState<B>,
  pub(super) immediate_defers: Vec<(PersistCallback<B>, Message)>,
}

impl<'a, 'ctx, B: PersistentActorBehavior> CommandContext<'a, 'ctx, B> {
  pub(super) fn new(actor_ctx: &'a mut ActorContext<'ctx>, runtime: &'a mut RuntimeState<B>) -> Self {
    Self { actor_ctx, runtime, immediate_defers: Vec::new() }
  }

  /// Returns a shared reference to the underlying [`ActorContext`].
  #[must_use]
  pub fn actor_context(&self) -> &ActorContext<'ctx> {
    self.actor_ctx
  }

  /// Returns a mutable reference to the underlying [`ActorContext`].
  pub fn actor_context_mut(&mut self) -> &mut ActorContext<'ctx> {
    self.actor_ctx
  }

  /// Returns the actor's own [`ActorRef`].
  #[must_use]
  pub fn self_ref(&self) -> ActorRef {
    self.actor_ctx.self_ref()
  }

  /// Returns the sender of the current message.
  #[must_use]
  pub fn sender(&self) -> ActorRef {
    self.actor_ctx.sender()
  }

  /// Returns the highest persisted or replayed sequence number so far.
  #[must_use]
  pub const fn last_sequence_nr(&self) -> u64 {
    self.runtime.last_sequence_nr
  }

  /// Returns `true` if recovery is still running.
  #[must_use]
  pub const fn recovery_running(&self) -> bool {
    self.runtime.mode.recovery_running()
  }

  /// Returns `true` if recovery has completed.
  #[must_use]
  pub const fn recovery_finished(&self) -> bool {
    !self.runtime.mode.recovery_running()
  }

  /// Persists one `event` and stashes incoming commands until `handler` finishes
  /// (`Eventsourced.scala:405-420`).
  ///
  /// # Errors
  ///
  /// Returns an error if called during replay or if sequence numbers overflow.
  pub fn persist<F>(&mut self, event: Message, handler: F) -> Result<(), ActorError>
  where
    F: FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    self.runtime.enqueue_persist(sender, event, true, Box::new(handler))
  }

  /// Persists `events` atomically and stashes incoming commands until all handlers finish
  /// (`Eventsourced.scala:422-444`).
  ///
  /// # Errors
  ///
  /// Returns an error if called during replay or if sequence numbers overflow.
  pub fn persist_all<F>(&mut self, events: Vec<Message>, handler: F) -> Result<(), ActorError>
  where
    F: FnMut(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + Clone + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    let handlers = (0..events.len())
      .map(|_| {
        let mut cloned = handler.clone();
        Box::new(move |b: &mut B, ctx: &mut CommandContext<'_, '_, B>, msg: Message| cloned(b, ctx, msg))
          as PersistCallback<B>
      })
      .collect();
    self.runtime.enqueue_persist_all(sender, events, true, handlers)
  }

  /// Persists one `event` asynchronously without stashing incoming commands
  /// (`Eventsourced.scala:446-462`).
  ///
  /// # Errors
  ///
  /// Returns an error if called during replay or if sequence numbers overflow.
  pub fn persist_async<F>(&mut self, event: Message, handler: F) -> Result<(), ActorError>
  where
    F: FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    self.runtime.enqueue_persist(sender, event, false, Box::new(handler))
  }

  /// Persists `events` atomically without stashing incoming commands
  /// (`Eventsourced.scala:464-484`).
  ///
  /// # Errors
  ///
  /// Returns an error if called during replay or if sequence numbers overflow.
  pub fn persist_all_async<F>(&mut self, events: Vec<Message>, handler: F) -> Result<(), ActorError>
  where
    F: FnMut(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + Clone + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    let handlers = (0..events.len())
      .map(|_| {
        let mut cloned = handler.clone();
        Box::new(move |b: &mut B, ctx: &mut CommandContext<'_, '_, B>, msg: Message| cloned(b, ctx, msg))
          as PersistCallback<B>
      })
      .collect();
    self.runtime.enqueue_persist_all(sender, events, false, handlers)
  }

  /// Defers `handler` until all prior persist/defer callbacks complete, stashing incoming commands
  /// while pending (`Eventsourced.scala:499-513`). If no invocations are pending, runs immediately.
  ///
  /// # Errors
  ///
  /// Returns an error if called during replay.
  pub fn defer<F>(&mut self, event: Message, handler: F) -> Result<(), ActorError>
  where
    F: FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    if let Some(immediate) = self.runtime.enqueue_defer(sender, event, true, Box::new(handler))? {
      self.immediate_defers.push(immediate);
    }
    Ok(())
  }

  /// Defers `handler` until all prior persist/defer callbacks complete without stashing incoming
  /// commands (`Eventsourced.scala:486-497`). If no invocations are pending, runs immediately.
  ///
  /// # Errors
  ///
  /// Returns an error if called during replay.
  pub fn defer_async<F>(&mut self, event: Message, handler: F) -> Result<(), ActorError>
  where
    F: FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    if let Some(immediate) = self.runtime.enqueue_defer(sender, event, false, Box::new(handler))? {
      self.immediate_defers.push(immediate);
    }
    Ok(())
  }

  /// Deletes all journal messages up to `to_sequence_nr` inclusive (`Eventsourced.scala:536-544`).
  ///
  /// If `to_sequence_nr != u64::MAX && to_sequence_nr > last_sequence_nr()`, sends
  /// `DeleteMessagesFailure` to `self` without contacting the journal.
  pub fn delete_messages(&self, to_sequence_nr: u64) {
    self.runtime.delete_messages(self.actor_ctx, to_sequence_nr);
  }

  /// Saves `snapshot` at `last_sequence_nr()` to the configured snapshot store.
  pub fn save_snapshot(&self, snapshot: Message) {
    self.runtime.save_snapshot(self.actor_ctx, snapshot);
  }

  /// Deletes the snapshot at `sequence_nr`.
  pub fn delete_snapshot(&self, sequence_nr: u64) {
    self.runtime.delete_snapshot(self.actor_ctx, sequence_nr);
  }

  /// Deletes all snapshots matching `criteria`.
  pub fn delete_snapshots(&self, criteria: SnapshotSelectionCriteria) {
    self.runtime.delete_snapshots(self.actor_ctx, criteria);
  }

  /// Stashes the current message into the **user stash** (separate from the internal stash).
  ///
  /// # Panics
  ///
  /// Panics if the user stash overflows or the same message is stashed twice.
  pub fn stash(&mut self) {
    self.actor_ctx.stash();
  }

  /// Attempts to stash the current message into the **user stash** without panicking on overflow.
  ///
  /// # Errors
  ///
  /// Returns [`StashOverflowException`] if the user stash is at capacity.
  ///
  /// # Panics
  ///
  /// Panics if called outside message handling or on a duplicate stash.
  pub fn try_stash(&mut self) -> Result<(), StashOverflowException> {
    self.actor_ctx.try_stash()
  }

  /// Unstashes all messages from the **user stash** to the front of the actor's mailbox.
  pub fn unstash_all(&mut self) {
    self.actor_ctx.unstash_all();
  }

  /// Delivers a message with at-least-once semantics to `destination`
  /// (`AtLeastOnceDelivery.scala:271-288`).
  ///
  /// # Errors
  ///
  /// Returns [`DeliveryError`] if unconfirmed capacity is exceeded or delivery ids are exhausted.
  pub fn deliver(
    &mut self,
    destination: ActorPath,
    build_message: impl FnOnce(u64) -> Message,
  ) -> Result<(), DeliveryError> {
    self.runtime.deliver(self.actor_ctx, destination, build_message)
  }

  /// Confirms delivery `delivery_id`, returning `true` on the first confirmation
  /// (`AtLeastOnceDelivery.scala:307-313`).
  pub fn confirm_delivery(&mut self, delivery_id: u64) -> bool {
    self.runtime.confirm_delivery(delivery_id)
  }

  /// Returns the number of unconfirmed at-least-once deliveries.
  #[must_use]
  pub fn number_of_unconfirmed(&self) -> u64 {
    self.runtime.number_of_unconfirmed()
  }

  /// Captures the current at-least-once delivery state for snapshotting.
  #[must_use]
  pub fn get_delivery_snapshot(&self) -> Option<DeliverySnapshot<ActorPath, Message>> {
    self.runtime.get_delivery_snapshot()
  }

  /// Restores at-least-once delivery state from a snapshot.
  pub fn set_delivery_snapshot(&mut self, snapshot: DeliverySnapshot<ActorPath, Message>) {
    self.runtime.set_delivery_snapshot(self.actor_ctx, snapshot);
  }
}
