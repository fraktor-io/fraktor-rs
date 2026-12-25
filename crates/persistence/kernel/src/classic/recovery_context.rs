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

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, supervision::ActorError, ActorContext},
  message::Message,
};

use super::{
  pending_handler_invocation::PersistCallback, runtime_state::RuntimeState, CommandContext, PersistentActorBehavior,
};
use crate::delivery::{DeliveryError, DeliverySnapshot};

/// Mutable context for a classic persistent actor while handling recovery events.
///
/// During replay (`recovery_running() == true`), `deliver` records unconfirmed deliveries without
/// sending them (`AtLeastOnceDelivery.scala:271-288`), and `persist`/`defer` reject with an error
/// (`Eventsourced.scala:448,465,488,501`). When `RecoveryEvent::RecoveryCompleted` arrives,
/// `recovery_running()` is `false` so `persist`/`defer` and `deliver` are permitted.
pub struct RecoveryContext<'a, 'ctx, B: PersistentActorBehavior> {
  pub(super) actor_ctx: &'a mut ActorContext<'ctx>,
  pub(super) runtime: &'a mut RuntimeState<B>,
  pub(super) immediate_defers: Vec<(PersistCallback<B>, Message)>,
}

impl<'a, 'ctx, B: PersistentActorBehavior> RecoveryContext<'a, 'ctx, B> {
  pub(super) fn new(actor_ctx: &'a mut ActorContext<'ctx>, runtime: &'a mut RuntimeState<B>) -> Self {
    Self { actor_ctx, runtime, immediate_defers: Vec::new() }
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

  /// Returns the highest sequence number seen so far.
  #[must_use]
  pub const fn last_sequence_nr(&self) -> u64 {
    self.runtime.last_sequence_nr
  }

  /// Returns `true` during snapshot/event replay, and `false` on `RecoveryCompleted`.
  #[must_use]
  pub const fn recovery_running(&self) -> bool {
    self.runtime.mode.recovery_running()
  }

  /// Returns `true` once `RecoveryCompleted` is being processed.
  #[must_use]
  pub const fn recovery_finished(&self) -> bool {
    !self.runtime.mode.recovery_running()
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
    self.runtime.enqueue_persist(sender, event, true, Box::new(handler))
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
    self.runtime.enqueue_persist(sender, event, false, Box::new(handler))
  }

  /// Defers `handler` (permitted only on `RecoveryCompleted`, rejected during replay).
  ///
  /// # Errors
  ///
  /// Returns an error if called while `recovery_running()` is `true`.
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

  /// Defers `handler` asynchronously (permitted only on `RecoveryCompleted`, rejected during replay).
  ///
  /// # Errors
  ///
  /// Returns an error if called while `recovery_running()` is `true`.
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

  /// Records a delivery during recovery without sending it, or sends immediately on
  /// `RecoveryCompleted` (`AtLeastOnceDelivery.scala:271-288`).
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

  /// Confirms delivery `delivery_id` during recovery.
  pub fn confirm_delivery(&mut self, delivery_id: u64) -> bool {
    self.runtime.confirm_delivery(delivery_id)
  }

  /// Returns the number of unconfirmed deliveries.
  #[must_use]
  pub fn number_of_unconfirmed(&self) -> u64 {
    self.runtime.number_of_unconfirmed()
  }

  /// Captures the current delivery snapshot.
  #[must_use]
  pub fn get_delivery_snapshot(&self) -> Option<DeliverySnapshot<ActorPath, Message>> {
    self.runtime.get_delivery_snapshot()
  }

  /// Restores delivery state from a `SnapshotOffer` (`AtLeastOnceDelivery.scala:371-377`).
  pub fn set_delivery_snapshot(&mut self, snapshot: DeliverySnapshot<ActorPath, Message>) {
    self.runtime.set_delivery_snapshot(self.actor_ctx, snapshot);
  }
}
