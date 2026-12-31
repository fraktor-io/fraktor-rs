// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The drop of values that the user gave to an actor.

use alloc::format;
use core::mem::forget;

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_port::{execution_host, PanicPayload};

use crate::logging::{ActorLogger, LogLevel};

#[cfg(test)]
#[path = "user_drop_test.rs"]
mod tests;

/// Keeps the panic of a `Drop` of the user away from the actor, and from the drop of the next
/// value: a second panic during the unwind of the first one ends the process (#3906).
///
/// Pekko leaves these values to the garbage collector, where they fail nobody.
pub(crate) struct UserDrop;

impl UserDrop {
  /// Runs `body`, which drops one value of the user or calls it once more.
  ///
  /// # Errors
  ///
  /// Returns the payload when `body` panics.
  pub(crate) fn contain(body: impl FnOnce()) -> Result<(), PanicPayload> {
    let mut body = Some(body);
    execution_host().catch(&mut || {
      if let Some(body) = body.take() {
        body();
      }
    })
  }

  /// Drops `value`, and hands the panic of its `Drop` to `lost`.
  pub(crate) fn release<V>(value: V, lost: &mut dyn FnMut(PanicPayload)) {
    if let Err(payload) = Self::contain(move || drop(value)) {
      lost(payload);
    }
  }

  /// Drops the payload of a panic that nothing gets. A drop of it that panics
  /// does not unwind, and its own payload is leaked, as its drop may panic
  /// as well.
  pub(crate) fn discard(payload: PanicPayload) {
    if let Err(dropped) = Self::contain(move || drop(payload)) {
      forget(dropped);
    }
  }

  /// Publishes the panic of a dropped value as an `Error` of the actor behind `log`. A sink that
  /// fails does not stop the actor from dropping the rest.
  pub(crate) fn publish(log: &dyn ActorLogger, payload: PanicPayload) {
    let published = Self::contain(move || {
      let error = ActorError::from_panic_payload(payload);
      let error = log.describe_failure(&error).unwrap_or(error);
      let text = format!("failure during the drop of a value that the actor kept: {error}");
      log.log(LogLevel::Error, &text, Some(FailureCause::from(error)), None);
    });
    if let Err(failure) = published {
      Self::discard(failure);
    }
  }
}
