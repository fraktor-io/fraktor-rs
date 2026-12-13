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

//! Pure registration/unregistration lifecycle state machine for a dispatcher
//! observer (#1750).

/// Pure lifecycle state of one actor's `DispatcherObserver` (#1750).
///
/// Guarantees that:
/// - `register` is invoked at most once,
/// - `unregister` is never invoked before `register` finishes,
/// - a concurrent `close`/`drop` while `register` is in flight defers
///   `unregister` until `finish_register`, and
/// - a failed spawn that never calls `begin_register` never invokes
///   `unregister`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ObserverLifecycle {
  /// Neither `register` nor `unregister` has started.
  Pending,
  /// `close`/`drop` arrived while `Pending` (before `register` started).
  ClosedBeforeRegister,
  /// `register` callback is currently running; no `unregister` requested yet.
  Registering,
  /// `register` callback is currently running and `unregister` was requested.
  UnregisterPending,
  /// `register` callback completed; `unregister` has not been requested yet.
  Registered,
  /// Both `register` and `unregister` have been claimed; terminal state.
  Done,
}

impl ObserverLifecycle {
  /// Encodes the state as a compact `u8` for lock-free atomic storage.
  #[must_use]
  pub const fn to_u8(self) -> u8 {
    match self {
      | Self::Pending => 0,
      | Self::ClosedBeforeRegister => 1,
      | Self::Registering => 2,
      | Self::UnregisterPending => 3,
      | Self::Registered => 4,
      | Self::Done => 5,
    }
  }

  /// Decodes a `u8` produced by [`Self::to_u8`]. Unknown values map to `Done`.
  #[must_use]
  pub const fn from_u8(raw: u8) -> Self {
    match raw {
      | 0 => Self::Pending,
      | 1 => Self::ClosedBeforeRegister,
      | 2 => Self::Registering,
      | 3 => Self::UnregisterPending,
      | 4 => Self::Registered,
      | _ => Self::Done,
    }
  }

  /// Attempts to start the `register` callback. Returns `Some(next)` iff the
  /// caller must invoke `interceptor.register(actor)`.
  #[must_use]
  pub const fn begin_register(self) -> Option<Self> {
    match self {
      | Self::Pending => Some(Self::Registering),
      | Self::ClosedBeforeRegister => Some(Self::UnregisterPending),
      | Self::Registering | Self::UnregisterPending | Self::Registered | Self::Done => None,
    }
  }

  /// Completes the `register` callback. Returns `(next, should_unregister)`
  /// where `should_unregister` is `true` iff a concurrent `unregister` was
  /// deferred while registering and must now run.
  #[must_use]
  pub const fn finish_register(self) -> (Self, bool) {
    match self {
      | Self::Registering => (Self::Registered, false),
      | Self::UnregisterPending => (Self::Done, true),
      | Self::Pending | Self::ClosedBeforeRegister | Self::Registered | Self::Done => (self, false),
    }
  }

  /// Records a request to `unregister` (from `Mailbox::close` or `Drop`).
  /// Returns `(next, should_unregister)` where `should_unregister` is `true`
  /// only when `register` has already completed (`Registered`).
  #[must_use]
  pub const fn request_unregister(self) -> (Self, bool) {
    match self {
      | Self::Pending | Self::ClosedBeforeRegister => (Self::ClosedBeforeRegister, false),
      | Self::Registering | Self::UnregisterPending => (Self::UnregisterPending, false),
      | Self::Registered => (Self::Done, true),
      | Self::Done => (Self::Done, false),
    }
  }
}
