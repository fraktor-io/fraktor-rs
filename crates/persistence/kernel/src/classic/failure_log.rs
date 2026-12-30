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

//! What a persistent actor logs of its failures unless its behavior does something else.

use alloc::format;
use core::fmt::Display;

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{LogLevel, LogPublisher},
    supervision::ActorError,
    ActorContext,
  },
  message::Message,
  sync::Arc,
};

use super::{CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent};
use crate::{
  journal::protocol::DeleteMessagesFailure,
  snapshot::protocol::{delete_many::DeleteSnapshotsFailure, DeleteSnapshotFailure, SaveSnapshotFailure},
};

/// Logs a failed recovery (`Eventsourced.scala:161-179`).
pub(super) fn recovery_failure<B: PersistentActorBehavior>(
  ctx: &RecoveryContext<'_, '_, B>,
  cause: &ActorError,
  event: Option<&Message>,
) {
  let (persistence_id, last_sequence_nr) = (&ctx.state.persistence_id, ctx.state.last_sequence_nr);
  match event {
    | Some(event) => error(
      ctx.actor_ctx,
      cause,
      "Exception in receiveRecover when replaying event type [{}] with sequence number [{}] for persistenceId [{}].",
      &[&event.payload_type_name(), &last_sequence_nr, persistence_id],
    ),
    | None => error(
      ctx.actor_ctx,
      cause,
      "Persistence failure when replaying events for persistenceId [{}]. Last known sequence number [{}]",
      &[persistence_id, &last_sequence_nr],
    ),
  }
}

/// Logs a failed write (`Eventsourced.scala:194-201`).
pub(super) fn persist_failure<B: PersistentActorBehavior>(
  ctx: &CommandContext<'_, '_, B>,
  cause: &ActorError,
  event: &Message,
  sequence_nr: u64,
) {
  error(
    ctx.actor_ctx,
    cause,
    "Failed to persist event type [{}] with sequence number [{}] for persistenceId [{}].",
    &[&event.payload_type_name(), &sequence_nr, &ctx.state.persistence_id],
  );
}

/// Logs an event that the journal rejected (`Eventsourced.scala:212-220`).
pub(super) fn persist_rejected<B: PersistentActorBehavior>(
  ctx: &CommandContext<'_, '_, B>,
  cause: &ActorError,
  event: &Message,
  sequence_nr: u64,
) {
  error(
    ctx.actor_ctx,
    cause,
    "Rejected to persist event type [{}] with sequence number [{}] for persistenceId [{}] due to [{}].",
    &[&event.payload_type_name(), &sequence_nr, &ctx.state.persistence_id, cause],
  );
}

/// Logs that the recovery goes on without the snapshot that could not be loaded (`Eventsourced.scala:735-740`).
pub(super) fn snapshot_skipped(context: &ActorContext<'_>, persistence_id: &str) {
  LogPublisher::for_actor(context).log(
    LogLevel::Info,
    "Snapshot load error for persistenceId [{}]. Replaying all events since snapshot-is-optional=true",
    &[persistence_id],
  );
}

/// Handles an unhandled command-side message (`Eventsourced.scala:315-343`).
pub(super) fn unhandled_command(context: &mut ActorContext<'_>, persistence_id: &str, message: Message) {
  if matches!(message.downcast_ref::<RecoveryEvent>(), Some(RecoveryEvent::RecoveryCompleted)) {
    return;
  }
  if let Some(SaveSnapshotFailure { metadata, cause }) = message.downcast_ref::<SaveSnapshotFailure>() {
    let metadata = format!("{metadata:?}");
    let cause_type = cause.cause_type();
    LogPublisher::for_actor(context).log(
      LogLevel::Warning,
      "Failed to saveSnapshot given metadata [{}] due to: [{}: {}]",
      &[&metadata as &dyn Display, &cause_type, cause],
    );
    return;
  }
  if let Some(DeleteSnapshotFailure { metadata, cause }) = message.downcast_ref::<DeleteSnapshotFailure>() {
    let metadata = format!("{metadata:?}");
    let cause_type = cause.cause_type();
    LogPublisher::for_actor(context).log(
      LogLevel::Warning,
      "Failed to deleteSnapshot given metadata [{}] due to: [{}: {}]",
      &[&metadata as &dyn Display, &cause_type, cause],
    );
    return;
  }
  if let Some(DeleteSnapshotsFailure { criteria, cause }) = message.downcast_ref::<DeleteSnapshotsFailure>() {
    let criteria = format!("{criteria:?}");
    let cause_type = cause.cause_type();
    LogPublisher::for_actor(context).log(
      LogLevel::Warning,
      "Failed to deleteSnapshots given criteria [{}] due to: [{}: {}]",
      &[&criteria as &dyn Display, &cause_type, cause],
    );
    return;
  }
  if let Some(DeleteMessagesFailure { cause, to_sequence_nr }) = message.downcast_ref::<DeleteMessagesFailure>() {
    let cause_type = cause.cause_type();
    LogPublisher::for_actor(context).log(
      LogLevel::Warning,
      "Failed to deleteMessages toSequenceNr [{}] for persistenceId [{}] due to [{}: {}].",
      &[to_sequence_nr as &dyn Display, &persistence_id, &cause_type, cause],
    );
    return;
  }
  context.unhandled(message);
}

fn error(context: &ActorContext<'_>, cause: &ActorError, template: &str, args: &[&dyn Display]) {
  LogPublisher::for_actor(context).error(Arc::new(cause.clone()), template, args);
}
