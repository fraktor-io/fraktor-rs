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

//! Kernel facts exposed to a parent's supervision decider.

use crate::kernel::actor::supervision::ActorKind;

/// Kernel facts about the parent and failing child available during
/// supervision decision-making.
///
/// Mirrors the `ActorCell` queries performed by Pekko's
/// `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:244-277`):
/// whether the parent is watching the failing child (`ActorCell.isWatching`)
/// and whether the child is a typed actor (`props.producer.actorClass`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SupervisionContext {
  is_watching: bool,
  child_kind: ActorKind,
}

impl SupervisionContext {
  pub(crate) const fn new(is_watching: bool, child_kind: ActorKind) -> Self {
    Self { is_watching, child_kind }
  }

  /// Returns whether the supervising parent is currently watching the failing
  /// child in the kernel's death-watch table.
  #[must_use]
  pub const fn is_watching(&self) -> bool {
    self.is_watching
  }

  /// Returns the [`ActorKind`] of the failing child from its recipe.
  #[must_use]
  pub const fn child_kind(&self) -> ActorKind {
    self.child_kind
  }
}
