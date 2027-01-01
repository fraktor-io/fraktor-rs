// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Failure cause when snapshot loading or event replay exceeds `recovery-event-timeout`.

use alloc::string::String;
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;

/// Cause attached to [`EventSourcedSignal::RecoveryFailed`](crate::signal::EventSourcedSignal::RecoveryFailed)
/// and wrapped by [`JournalFailureError`](crate::JournalFailureError) when snapshot loading or event
/// replay stalls past `recovery-event-timeout` (`ReplayingSnapshot.scala:138-140`,
/// `ReplayingEvents.scala:244-247`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryTimedOutError {
  message: String,
}

impl RecoveryTimedOutError {
  /// Creates a recovery timeout error with `message`.
  #[must_use]
  pub const fn new(message: String) -> Self {
    Self { message }
  }

  /// Returns the timeout description.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for RecoveryTimedOutError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for RecoveryTimedOutError {}

/// Mirrors `RecoveryTimedOut(message) extends RuntimeException(message) with NoStackTrace`
/// (`PersistentActor.scala:116`).
impl NoStackTrace for RecoveryTimedOutError {}
