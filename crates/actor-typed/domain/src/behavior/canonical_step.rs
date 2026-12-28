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

//! One step of resolving a returned behavior against the current one.

use crate::behavior::BehaviorTag;

/// What resolving a returned behavior against the current one does with a
/// behavior of a given kind.
///
/// Mirrors one match of `Behavior.canonicalize`: `same` and `unhandled`
/// resolve to the current behavior, a deferred behavior is built and
/// resolved again, and any other behavior resolves to itself.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum CanonicalStep {
  /// The current behavior stays (`SameBehavior`, `UnhandledBehavior`).
  ReturnCurrent,
  /// The deferred behavior is built, and what it builds is resolved with
  /// the deferred behavior as the current one.
  Expand,
  /// The behavior itself is the result.
  ReturnSelf,
}

impl CanonicalStep {
  /// Returns the step for a behavior of kind `tag`.
  pub const fn of(tag: BehaviorTag) -> Self {
    match tag {
      | BehaviorTag::Same | BehaviorTag::Unhandled => Self::ReturnCurrent,
      | BehaviorTag::Deferred => Self::Expand,
      | BehaviorTag::Extensible
      | BehaviorTag::Intercepted
      | BehaviorTag::Empty
      | BehaviorTag::Ignore
      | BehaviorTag::Stopped
      | BehaviorTag::Failed => Self::ReturnSelf,
    }
  }
}
