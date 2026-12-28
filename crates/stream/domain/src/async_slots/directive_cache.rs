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

//! The supervision directive cached for one failed element (`Ops.scala:1323-1337`).

use crate::supervision::SupervisionDirective;

/// Remembers the decider's answer for one element of `mapAsync`.
///
/// The stage fails fast when the decider says `Stop`, and looks at the failure again when it
/// reaches the head of the buffer. Pekko caches the directive in the element's holder so that
/// the decider runs at most once per element (#23888).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectiveCache {
  cached: Option<SupervisionDirective>,
}

impl DirectiveCache {
  /// Creates a cache that has not asked the decider yet.
  #[must_use]
  pub const fn new() -> Self {
    Self { cached: None }
  }

  /// Returns whether the decider still has to be asked.
  #[must_use]
  pub const fn needs_evaluation(self) -> bool {
    self.cached.is_none()
  }

  /// Returns the cached directive, or caches `fresh` when none was cached yet, and returns the
  /// cache with the directive the stage acts on (`supervisionDirectiveFor`).
  #[must_use]
  pub const fn resolve(self, fresh: SupervisionDirective) -> (Self, SupervisionDirective) {
    match self.cached {
      | Some(directive) => (self, directive),
      | None => (Self { cached: Some(fresh) }, fresh),
    }
  }
}

impl Default for DirectiveCache {
  fn default() -> Self {
    Self::new()
  }
}
