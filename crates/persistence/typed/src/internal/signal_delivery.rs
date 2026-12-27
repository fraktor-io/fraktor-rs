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

//! Delivers [`EffectorSignal`] values to the configured signal handler with Pekko's
//! `catchAndLog` and default fallback logging semantics
//! (`BehaviorSetup.scala:170-187`, `EventSourcedBehaviorImpl.scala:160-186`).

use alloc::format;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::execution_host;
use fraktor_actor_typed::context::ActorContext;

use crate::{
  internal::EffectorCell,
  signal::{EffectorSignal, EventSourcedSignal},
};

/// Invokes the configured signal handler with the confirmed state and `signal`.
///
/// Returns `Ok(true)` if the signal was handled (or if an error occurred while `catch_and_log` is
/// `true`), `Ok(false)` if unhandled, and `Err(error)` when `catch_and_log` is `false` and the
/// handler fails or panics (`BehaviorSetup.scala:170-187`).
pub(crate) fn deliver_config_signal<S, E, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &EffectorCell<S, E, M>,
  signal: &EffectorSignal,
  catch_and_log: bool,
) -> Result<bool, ActorError> {
  // Without a handler, a broken event may have taken the state along.
  if cell.setup.config.signal_handler.is_none() {
    return Ok(log_default_persistence_signal(ctx, signal));
  }
  deliver_with_state(ctx, cell, &cell.state(), signal, catch_and_log)
}

/// Delivers `JournalPersistFailed` or `JournalPersistRejected`, the only signals that see the events
/// of the write that just failed (`Running.scala:853,863`).
pub(crate) fn deliver_failed_write_signal<S, E, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &EffectorCell<S, E, M>,
  signal: &EffectorSignal,
) -> Result<bool, ActorError> {
  match cell.take_updated_state() {
    | Some(updated) => deliver_with_state(ctx, cell, &updated, signal, false),
    | None => deliver_config_signal(ctx, cell, signal, false),
  }
}

fn deliver_with_state<S, E, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &EffectorCell<S, E, M>,
  state: &S,
  signal: &EffectorSignal,
  catch_and_log: bool,
) -> Result<bool, ActorError> {
  let Some(handler) = &cell.setup.config.signal_handler else {
    return Ok(log_default_persistence_signal(ctx, signal));
  };
  let mut result = Ok(false);
  let caught = execution_host().catch(&mut || {
    result = handler(state, signal);
  });
  let outcome = caught.map_err(ActorError::from_panic_payload).and(result);
  match outcome {
    | Ok(true) => Ok(true),
    | Ok(false) => Ok(log_default_persistence_signal(ctx, signal)),
    | Err(error) => {
      if catch_and_log {
        ctx.log().error(&format!("Error while processing signal [{signal:?}]: {error}"));
        Ok(true)
      } else {
        Err(error)
      }
    },
  }
}

/// Invokes the configured signal handler with `catch_and_log = true`, logging and swallowing any
/// handler error or panic (`BehaviorSetup.scala:175-178`).
pub(crate) fn deliver_config_signal_logged<S, E, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &EffectorCell<S, E, M>,
  signal: &EffectorSignal,
) -> bool {
  deliver_config_signal(ctx, cell, signal, true).unwrap_or(true)
}

/// Default fallback logging for unhandled persistence signals (`EventSourcedBehaviorImpl.scala:160-186`).
fn log_default_persistence_signal<M: 'static>(ctx: &mut dyn ActorContext<M>, signal: &EffectorSignal) -> bool {
  let EffectorSignal::Persistence(persistence_signal) = signal else {
    return false;
  };
  match persistence_signal {
    | EventSourcedSignal::SnapshotCompleted(meta) => {
      ctx.log().debug(&format!("Save snapshot successful, snapshot metadata [{meta:?}]."));
      true
    },
    | EventSourcedSignal::SnapshotFailed { metadata, cause } => {
      ctx.log().error(&format!("Save snapshot failed, snapshot metadata [{metadata:?}] due to: {cause}"));
      true
    },
    | EventSourcedSignal::DeleteSnapshotsCompleted(target) => {
      ctx.log().debug(&format!("Persistent snapshots [{target:?}] deleted successfully."));
      true
    },
    | EventSourcedSignal::DeleteSnapshotsFailed { target, cause } => {
      ctx.log().warn(&format!("Failed to delete snapshots [{target:?}] due to: {cause}"));
      true
    },
    | EventSourcedSignal::DeleteEventsCompleted { to_sequence_nr } => {
      ctx.log().debug(&format!("Events successfully deleted to sequence number [{to_sequence_nr}]."));
      true
    },
    | EventSourcedSignal::DeleteEventsFailed { to_sequence_nr, cause } => {
      ctx.log().warn(&format!("Failed to delete events to sequence number [{to_sequence_nr}] due to: {cause}"));
      true
    },
    | EventSourcedSignal::RecoveryCompleted
    | EventSourcedSignal::RecoveryFailed(_)
    | EventSourcedSignal::JournalPersistFailed(_)
    | EventSourcedSignal::JournalPersistRejected(_) => false,
  }
}
