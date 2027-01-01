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

//! Recovery context passed to [`PersistentActorBehavior::receive_recover`](super::PersistentActorBehavior::receive_recover).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath, actor_ref::ActorRef, actor_selection::ActorSelection, supervision::ActorError, ActorContext,
  },
  message::Message,
};
use fraktor_persistence_domain::event_sourcing::SnapshotSelectionCriteria;

use super::{runtime_state::RuntimeState, CommandContext, PersistentActorBehavior};
use crate::delivery::{DeliveryError, DeliverySnapshot};

/// Mutable context for a classic persistent actor while handling recovery events.
///
/// During replay (`recovery_running() == true`), `deliver` records unconfirmed deliveries without
/// sending them (`AtLeastOnceDelivery.scala:272-287`), and `persist`/`defer` reject with an error
/// (`Eventsourced.scala:405,425,455,473,496,512`). When `RecoveryEvent::RecoveryCompleted` arrives,
/// `recovery_running()` is `false` so `persist`/`defer` and `deliver` are permitted.
///
/// `delete_messages` and the snapshot operations are permitted at every recovery event, because in Pekko they do not
/// look at a running recovery (`Eventsourced.scala:536-544`, `Snapshotter.scala:51-75`). Their replies reach
/// [`PersistentActorBehavior::receive_command`] after the recovery, as every other command does
/// (`Eventsourced.scala:822-823,834-843`).
pub struct RecoveryContext<'a, 'ctx, B: PersistentActorBehavior> {
  pub(super) actor_ctx: &'a mut ActorContext<'ctx>,
  pub(super) state: &'a mut RuntimeState<B>,
  pub(super) handled: bool,
}

impl<'a, 'ctx, B: PersistentActorBehavior> RecoveryContext<'a, 'ctx, B> {
  pub(super) fn new(actor_ctx: &'a mut ActorContext<'ctx>, state: &'a mut RuntimeState<B>) -> Self {
    Self { actor_ctx, state, handled: true }
  }

  /// Returns a shared reference to the underlying [`ActorContext`].
  #[must_use]
  pub fn actor_context(&self) -> &ActorContext<'ctx> {
    self.actor_ctx
  }

  /// Returns the actor's own [`ActorRef`].
  #[must_use]
  pub fn self_ref(&self) -> ActorRef {
    self.actor_ctx.self_ref()
  }

  /// Says that the actor does not handle the current recovery event, as a `receiveRecover` that is not defined
  /// at it does (`Eventsourced.scala:654-663,697`).
  ///
  /// After a snapshot offer that is not handled, the journal replays every event from the first one on, and
  /// [`last_sequence_nr`](Self::last_sequence_nr) goes back to its value before the offer. An offer or an event
  /// that is not handled goes to the event stream as an
  /// [`UnhandledMessage`](fraktor_actor_kernel::kernel::actor::UnhandledMessage), and `RecoveryCompleted` does not
  /// (`Eventsourced.scala:315-317`). The message is the [`RecoveryEvent::SnapshotOffer`](super::RecoveryEvent) or
  /// the `Arc<PersistentRepr>` of the event, not the payload alone (`Eventsourced.scala:688,777`).
  pub const fn unhandled(&mut self) {
    self.handled = false;
  }

  /// Returns the highest sequence number seen so far.
  #[must_use]
  pub const fn last_sequence_nr(&self) -> u64 {
    self.state.last_sequence_nr
  }

  /// Returns `true` during snapshot/event replay, and `false` on `RecoveryCompleted`.
  #[must_use]
  pub const fn recovery_running(&self) -> bool {
    self.state.mode.recovery_running()
  }

  /// Returns `true` once `RecoveryCompleted` is being processed.
  #[must_use]
  pub const fn recovery_finished(&self) -> bool {
    !self.state.mode.recovery_running()
  }

  /// Persists `event` (permitted only on `RecoveryCompleted`, rejected during replay).
  ///
  /// # Errors
  ///
  /// Returns an error if called while `recovery_running()` is `true`.
  pub fn persist<F>(&mut self, event: Message, handler: F) -> Result<(), ActorError>
  where
    F: FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    self.state.enqueue_persist(sender, event, true, Box::new(handler))
  }

  /// Persists `event` asynchronously (permitted only on `RecoveryCompleted`, rejected during replay).
  ///
  /// # Errors
  ///
  /// Returns an error if called while `recovery_running()` is `true`.
  pub fn persist_async<F>(&mut self, event: Message, handler: F) -> Result<(), ActorError>
  where
    F: FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    self.state.enqueue_persist(sender, event, false, Box::new(handler))
  }

  /// Defers `handler` (permitted only on `RecoveryCompleted`, rejected during replay).
  ///
  /// # Errors
  ///
  /// Returns an error if called while `recovery_running()` is `true`.
  pub fn defer<F>(&mut self, behavior: &mut B, event: Message, handler: F) -> Result<(), ActorError>
  where
    F: FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    match self.state.enqueue_defer(sender, event, true, Box::new(handler))? {
      | Some((handler, event)) => handler(behavior, &mut CommandContext::new(self.actor_ctx, self.state), event),
      | None => Ok(()),
    }
  }

  /// Defers `handler` asynchronously (permitted only on `RecoveryCompleted`, rejected during replay).
  ///
  /// # Errors
  ///
  /// Returns an error if called while `recovery_running()` is `true`.
  pub fn defer_async<F>(&mut self, behavior: &mut B, event: Message, handler: F) -> Result<(), ActorError>
  where
    F: FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let sender = Some(self.actor_ctx.sender());
    match self.state.enqueue_defer(sender, event, false, Box::new(handler))? {
      | Some((handler, event)) => handler(behavior, &mut CommandContext::new(self.actor_ctx, self.state), event),
      | None => Ok(()),
    }
  }

  /// Deletes all journal messages up to `to_sequence_nr` inclusive (`Eventsourced.scala:536-544`).
  ///
  /// If `to_sequence_nr != u64::MAX && to_sequence_nr > last_sequence_nr()`, sends
  /// [`DeleteMessagesFailure`](crate::journal::protocol::DeleteMessagesFailure) to `self` without contacting the
  /// journal. While an event is replayed, `last_sequence_nr()` is the number of that event, although the journal may
  /// have more (`Eventsourced.scala:773-777`). On `RecoveryCompleted` it is the highest number of the journal
  /// (`Eventsourced.scala:788-796`).
  pub fn delete_messages(&self, to_sequence_nr: u64) {
    self.state.delete_messages(self.actor_ctx, to_sequence_nr);
  }

  /// Saves `snapshot` at `last_sequence_nr()` to the configured snapshot store (`Snapshotter.scala:51-53`).
  pub fn save_snapshot(&self, snapshot: Message) {
    self.state.save_snapshot(self.actor_ctx, snapshot);
  }

  /// Deletes the snapshot at `sequence_nr` (`Snapshotter.scala:61-63`).
  pub fn delete_snapshot(&self, sequence_nr: u64) {
    self.state.delete_snapshot(self.actor_ctx, sequence_nr);
  }

  /// Deletes all snapshots matching `criteria` (`Snapshotter.scala:71-73`).
  pub fn delete_snapshots(&self, criteria: SnapshotSelectionCriteria) {
    self.state.delete_snapshots(self.actor_ctx, criteria);
  }

  /// Records a delivery during recovery without sending it, or sends immediately on
  /// `RecoveryCompleted` (`AtLeastOnceDelivery.scala:272-287`).
  ///
  /// # Errors
  ///
  /// Returns [`DeliveryError`] if unconfirmed capacity is exceeded or delivery ids are exhausted.
  pub fn deliver(
    &mut self,
    destination: ActorPath,
    build_message: impl FnOnce(u64) -> Message,
  ) -> Result<(), DeliveryError> {
    self.state.deliver(self.actor_ctx, destination, build_message)
  }

  /// Records a delivery to the actor that `selection` names, or sends it immediately on
  /// `RecoveryCompleted` (`AtLeastOnceDelivery.scala:172-174,293-301`).
  ///
  /// # Errors
  ///
  /// Fails as [`CommandContext::deliver_to_selection`] does.
  pub fn deliver_to_selection(
    &mut self,
    selection: &ActorSelection,
    build_message: impl FnOnce(u64) -> Message,
  ) -> Result<(), DeliveryError> {
    self.state.deliver_to_selection(self.actor_ctx, selection, build_message)
  }

  /// Confirms delivery `delivery_id` during recovery.
  pub fn confirm_delivery(&mut self, delivery_id: u64) -> bool {
    self.state.confirm_delivery(delivery_id)
  }

  /// Returns the number of unconfirmed deliveries.
  #[must_use]
  pub fn number_of_unconfirmed(&self) -> u64 {
    self.state.number_of_unconfirmed()
  }

  /// Captures the current delivery snapshot.
  #[must_use]
  pub fn get_delivery_snapshot(&self) -> Option<DeliverySnapshot<ActorPath, Message>> {
    self.state.get_delivery_snapshot()
  }

  /// Restores delivery state from a `SnapshotOffer` (`AtLeastOnceDelivery.scala:371-377`).
  pub fn set_delivery_snapshot(&mut self, snapshot: DeliverySnapshot<ActorPath, Message>) {
    self.state.set_delivery_snapshot(snapshot);
  }
}
