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

//! Pure state transition table for fatal error delivery (#1224, #2179).

/// State of fatal error delivery across the system lifecycle.
///
/// Follows the cycle `Idle -> Escaped -> Handling -> ShutdownRequested -> Handling -> Idle`,
/// mirroring `fatalRecordEscape`, `fatalBeginHandling`, `fatalRequestShutdown`,
/// `fatalBeginShutdown`, and `fatalFinish` in
/// `crates/actor/bundle/specs/interface/parallel_executor_lifecycle_contract.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FatalDeliveryState {
  /// No fatal error has escaped.
  Idle,
  /// A first fatal error has escaped and awaits handling.
  Escaped,
  /// A fatal error or its shutdown is currently being handled.
  Handling,
  /// Fatal shutdown has been requested and awaits settling.
  ShutdownRequested,
}

impl FatalDeliveryState {
  /// Records an escaped fatal error. Only the first escape from `Idle` is captured.
  #[must_use]
  pub const fn record_escape(self) -> (Self, bool) {
    match self {
      | Self::Idle => (Self::Escaped, true),
      | Self::Escaped | Self::Handling | Self::ShutdownRequested => (self, false),
    }
  }

  /// Transitions from `Escaped` into `Handling`. Refuses double handling from any other state.
  #[must_use]
  pub const fn begin_handling(self) -> (Self, bool) {
    match self {
      | Self::Escaped => (Self::Handling, true),
      | Self::Idle | Self::Handling | Self::ShutdownRequested => (self, false),
    }
  }

  /// Requests fatal shutdown while in `Handling`.
  #[must_use]
  pub const fn request_shutdown(self) -> (Self, bool) {
    match self {
      | Self::Handling => (Self::ShutdownRequested, true),
      | Self::Idle | Self::Escaped | Self::ShutdownRequested => (self, false),
    }
  }

  /// Claims a requested fatal shutdown and re-enters `Handling`.
  #[must_use]
  pub const fn begin_shutdown(self) -> (Self, bool) {
    match self {
      | Self::ShutdownRequested => (Self::Handling, true),
      | Self::Idle | Self::Escaped | Self::Handling => (self, false),
    }
  }

  /// Completes fatal handling and returns to `Idle`.
  #[must_use]
  pub const fn finish(self) -> (Self, bool) {
    match self {
      | Self::Handling => (Self::Idle, true),
      | Self::Idle | Self::Escaped | Self::ShutdownRequested => (self, false),
    }
  }

  /// Returns whether fatal shutdown is currently requested.
  #[must_use]
  pub const fn is_shutdown_requested(self) -> bool {
    matches!(self, Self::ShutdownRequested)
  }
}
