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

use fraktor_actor_kernel::kernel::{
  actor::supervision::{ActorError, FailureCause},
  catch_unwind, ignore_unwind,
};
use fraktor_actor_port::PanicPayload;

use crate::{
  internal::{UserSlot, UserValue},
  logging::{ActorLogger, LogLevel},
};

#[cfg(test)]
#[path = "user_drop_test.rs"]
mod tests;

/// Keeps the panic of a `Drop` of the user away from the actor, and from the drop of the next
/// value: a second panic during the unwind of the first one ends the process (#3906).
///
/// Pekko leaves these values to the garbage collector, where they fail nobody. The kernel contains
/// the panics. Only their way to the log of a typed actor is decided here.
pub(crate) struct UserDrop;

impl UserDrop {
  /// Drops `value`, and hands the panic of its `Drop` to `lost`.
  pub(crate) fn release<V>(value: V, lost: &mut dyn FnMut(PanicPayload)) {
    UserValue::new(value).release(lost);
  }

  /// Drops the value in `slot`, and hands the panic of its `Drop` to `lost`.
  ///
  /// Every function that a user hands over has a type of its own, and one test crate has thousands
  /// of them. So this is one function for all of them. A generic one gives the compiler a catcher,
  /// its closures and their landing pads for each type.
  pub(crate) fn empty(slot: &mut dyn UserSlot, lost: &mut dyn FnMut(PanicPayload)) {
    if let Err(payload) = catch_unwind(|| slot.empty()) {
      lost(payload);
    }
  }

  /// Drops the payload of a panic that nobody hears of. It may panic as well.
  pub(crate) fn discard(payload: PanicPayload) {
    ignore_unwind(move || drop(payload));
  }

  /// Publishes the panic of a dropped value as an `Error` of the actor behind `log`. A sink that
  /// fails does not stop the actor from dropping the rest.
  pub(crate) fn publish(log: &dyn ActorLogger, payload: PanicPayload) {
    ignore_unwind(move || {
      let error = ActorError::from_panic_payload(payload);
      let error = log.describe_failure(&error).unwrap_or(error);
      let text = format!("failure during the drop of a value that the actor kept: {error}");
      log.log(LogLevel::Error, &text, Some(FailureCause::from(error)), None);
    });
  }
}
