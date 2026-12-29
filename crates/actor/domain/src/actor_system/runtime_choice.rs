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

//! What a new actor system starts on (#3601).

/// The runtime a new actor system starts on, or why it starts on none.
///
/// A caller chooses with a boundary of its own or with a setup that brings a
/// runtime. A default that was linked into the binary counts only where the
/// caller chose nothing, as the default executor of Pekko runs only where no
/// `ExecutionContext` was given (`reference.conf:390-399`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RuntimeChoice {
  /// Start on the boundary the caller passed.
  UseBoundary,
  /// Start on the runtime of the setup.
  UseSetup,
  /// Start on the one default runtime of the binary.
  UseDefault,
  /// The caller chose nothing, and the binary has no default runtime.
  RefuseNoDefault,
  /// The caller passed a boundary and a setup that brings a runtime.
  RefuseBoth,
  /// The caller chose nothing, and the binary has more than one default runtime.
  RefuseAmbiguousDefault,
}

impl RuntimeChoice {
  /// Chooses between the boundary of the caller, the runtime of its setup, and
  /// the `default_runtime_count` runtimes that the binary has as defaults.
  #[must_use]
  pub const fn decide(has_runtime_setup: bool, default_runtime_count: usize, has_explicit_boundary: bool) -> Self {
    match (has_explicit_boundary, has_runtime_setup) {
      | (true, true) => Self::RefuseBoth,
      | (true, false) => Self::UseBoundary,
      | (false, true) => Self::UseSetup,
      | (false, false) => match default_runtime_count {
        | 0 => Self::RefuseNoDefault,
        | 1 => Self::UseDefault,
        | _ => Self::RefuseAmbiguousDefault,
      },
    }
  }
}
