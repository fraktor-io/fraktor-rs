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

//! User behavior trait for a classic persistent actor (`PersistentActor`, `Eventsourced.scala`).

use fraktor_actor_kernel::kernel::{
  actor::{
    supervision::{ActorError, FailureCause},
    ActorContext,
  },
  message::Message,
};
use fraktor_persistence_domain::event_sourcing::Recovery;

use super::{
  failure_log, AtLeastOnceDeliveryConfig, CommandContext, InternalStashOverflowStrategy, RecoveryContext, RecoveryEvent,
};
use crate::extension::RuntimePluginConfig;

/// Classic persistent actor behavior hosted by [`EventsourcedActor`](super::EventsourcedActor).
///
/// Mirrors Apache Pekko's `PersistentActor` (`Eventsourced.scala:62-995`).
pub trait PersistentActorBehavior: Send + 'static + Sized {
  /// Unique identifier of this persistent entity. Must be non-empty.
  fn persistence_id(&self) -> &str;

  /// Journal plugin configuration path, or empty string for the system default journal.
  fn journal_plugin_id(&self) -> &str {
    ""
  }

  /// Snapshot store plugin configuration path, or empty string for the system default store.
  fn snapshot_plugin_id(&self) -> &str {
    ""
  }

  /// Optional runtime-supplied plugin configurations overriding the actor system setup
  /// (`RuntimePluginConfig`, `Persistence.scala:128-153`, `Eventsourced.scala:76-102`).
  fn runtime_plugin_config(&self) -> RuntimePluginConfig {
    RuntimePluginConfig::empty()
  }

  /// Snapshot selection and event replay bounds for recovery.
  ///
  /// Each incarnation reads them once, when it requests its recovery permit. That is before [`Self::pre_start`]
  /// and [`Self::post_restart`], so bounds that these hooks change come too late
  /// (`Eventsourced.scala:263-277,303-306`).
  fn recovery(&self) -> Recovery {
    Recovery::Default
  }

  /// Optional capacity bound for the internal stash (`None` means unbounded, matching classic
  /// Pekko `reference.conf:696-700`).
  fn internal_stash_capacity(&self) -> Option<usize> {
    None
  }

  /// Overflow strategy when the internal stash reaches [`Self::internal_stash_capacity`]
  /// (`Eventsourced.scala:222-235`). `None` uses the default that the actor system configures
  /// (`Persistence.scala:124-125,255-261`, `reference.conf:23`).
  fn internal_stash_overflow_strategy(&self) -> Option<InternalStashOverflowStrategy> {
    None
  }

  /// Enables integrated at-least-once delivery when returning `Some(config)`. `None` leaves it
  /// disabled.
  ///
  /// `defaults` holds the settings of the actor system (`at-least-once-delivery.*`). Return
  /// `Some(defaults)` to use them, or replace single fields to override them for this actor, as in
  /// `Some(AtLeastOnceDeliveryConfig { max_unconfirmed_messages: 10, ..defaults })`
  /// (`AtLeastOnceDelivery.scala:181-241`). Called each time the actor starts or restarts.
  fn at_least_once_delivery_config(&self, _defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    None
  }

  /// Handles snapshot offers, replayed events, and `RecoveryCompleted` during recovery.
  ///
  /// Call [`RecoveryContext::unhandled`] for an event that this actor does not handle. A snapshot that is not
  /// handled does not shorten the replay.
  ///
  /// # Errors
  ///
  /// Returning `Err` during snapshot/event replay triggers [`Self::on_recovery_failure`] and
  /// stops the actor; returning `Err` on `RecoveryCompleted` fails the actor with
  /// [`ActorInitializationError`](fraktor_actor_kernel::kernel::actor::error::ActorInitializationError),
  /// which the default supervision answers with a stop (`Eventsourced.scala:795-803`).
  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError>;

  /// Handles user commands, snapshot/deletion replies, and delivery warnings after recovery.
  ///
  /// # Errors
  ///
  /// Returning `Err` escalates to the actor's supervisor after flushing any queued event batch.
  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError>;

  /// Invoked after event replay succeeds and before `RecoveryCompleted` (`Eventsourced.scala:148`).
  fn on_replay_success(&mut self, _ctx: &mut CommandContext<'_, '_, Self>) {}

  /// Invoked when recovery fails before the actor stops (`Eventsourced.scala:161-179`). `event` is the replayed
  /// event that [`Self::receive_recover`] failed on. The default logs an error, and an override replaces it.
  fn on_recovery_failure(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    cause: &ActorError,
    event: Option<&Message>,
  ) {
    failure_log::recovery_failure(ctx, cause, event);
  }

  /// Invoked when a journal write fails before the actor stops (`Eventsourced.scala:194-201`). The default logs
  /// an error, and an override replaces it.
  fn on_persist_failure(
    &mut self,
    ctx: &mut CommandContext<'_, '_, Self>,
    cause: &ActorError,
    event: &Message,
    sequence_nr: u64,
  ) {
    failure_log::persist_failure(ctx, cause, event, sequence_nr);
  }

  /// Invoked when a journal rejects an event; the actor continues (`Eventsourced.scala:212-220`). The default
  /// logs an error, and an override replaces it.
  ///
  /// An event that an override persists is not written when this method returns. It waits for the next command,
  /// which is handled first, and a stashing persist stashes only the commands after that one
  /// (`Eventsourced.scala:865-867,893-900,954-959`). Another persist or defer handler that runs earlier also
  /// submits the event (`Eventsourced.scala:855-857`).
  fn on_persist_rejected(
    &mut self,
    ctx: &mut CommandContext<'_, '_, Self>,
    cause: &ActorError,
    event: &Message,
    sequence_nr: u64,
  ) {
    failure_log::persist_rejected(ctx, cause, event, sequence_nr);
  }

  /// Called at the end of actor start after requesting the recovery permit.
  ///
  /// # Errors
  ///
  /// Returning `Err` fails actor startup.
  fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    Ok(())
  }

  /// Called on the old instance of a restart after unstashing internal/user stashes and flushing
  /// the journal batch. The default stops every child and calls [`Self::post_stop`], as
  /// `Actor.preRestart` does.
  ///
  /// # Errors
  ///
  /// Returning `Err` propagates to restart handling.
  fn pre_restart(
    &mut self,
    ctx: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    for child in ctx.children() {
      ctx.unwatch(&child);
      ctx.stop(&child);
    }
    self.post_stop(ctx)
  }

  /// Called on the new instance of a restart once it has requested a recovery permit. The default
  /// calls [`Self::pre_start`], as `Actor.postRestart` does.
  ///
  /// # Errors
  ///
  /// Returning `Err` propagates to restart handling.
  fn post_restart(&mut self, ctx: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.pre_start(ctx)
  }

  /// Called on stop after unstashing internal/user stashes and cancelling internal timers.
  ///
  /// # Errors
  ///
  /// Returning `Err` propagates to stop handling.
  fn post_stop(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    Ok(())
  }
}
