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

//! Hands signals to the configured handler (`BehaviorSetup.scala:102-119`).

use alloc::format;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_kernel::context::ActorContext;

use super::StateCell;
use crate::state::StateEffectorSignal;

/// Lends the visible state to the signal handler, and returns whether it handled `signal`.
///
/// With `catch_and_log` a failure of the handler is logged and counts as handled.
pub(super) fn deliver_signal<S, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &StateCell<S, M>,
  signal: &StateEffectorSignal,
  catch_and_log: bool,
) -> Result<bool, ActorError> {
  let Some(handler) = &*cell.config().signal_handler else {
    return Ok(false);
  };
  let mut handled = Ok(false);
  let caught = execution_host().catch(&mut || {
    handled = cell.lend(|state| handler(state, signal, cell.last_revision())).unwrap_or(Ok(false));
  });
  match caught.map_err(ActorError::from_panic_payload).and(handled) {
    | Err(error) if catch_and_log => {
      ctx.log().error(&format!("Error while processing signal [{signal:?}]: {error}"));
      Ok(true)
    },
    | outcome => outcome,
  }
}
