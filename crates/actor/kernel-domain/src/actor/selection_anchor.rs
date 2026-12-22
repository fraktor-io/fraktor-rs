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

//! Pure anchor selection rules for actor selections.

#[cfg(test)]
#[path = "selection_anchor_test.rs"]
mod tests;

/// The anchor an actor selection starts from.
///
/// Mirrors the anchor decision of `ActorRefFactory.actorSelection` and
/// `LocalActorRefProvider.rootGuardianAt` (`ActorRefProvider.scala:262-278,561-563`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SelectionAnchor {
  /// The local root guardian (`/`).
  RootGuardian,
  /// The caller's lookup root (`/` for `ActorSystem`, `self` for `ActorContext`).
  LookupRoot,
  /// The local dead letters destination (`/deadLetters`).
  DeadLetters,
}

impl SelectionAnchor {
  /// Chooses the anchor for a relative actor path (`ActorRefProvider.scala:263-266`).
  ///
  /// An empty element list anchors at dead letters, a leading empty element (`/`
  /// or `""`) anchors at the root guardian, and any other relative path anchors
  /// at the caller's lookup root.
  #[must_use]
  pub const fn for_relative(has_elements: bool, head_is_empty: bool) -> Self {
    if !has_elements {
      Self::DeadLetters
    } else if head_is_empty {
      Self::RootGuardian
    } else {
      Self::LookupRoot
    }
  }

  /// Chooses the anchor for an absolute actor path (`ActorRefProvider.scala:267-268,561-563`).
  ///
  /// `LocalActorRefProvider.rootGuardianAt(address)` returns the local root
  /// guardian only when `address == rootPath.address`, and `deadLetters`
  /// otherwise.
  #[must_use]
  pub const fn for_address_match(is_local_address: bool) -> Self {
    if is_local_address {
      Self::RootGuardian
    } else {
      Self::DeadLetters
    }
  }

  /// Chooses the anchor for an unparseable selection string (`ActorRefProvider.scala:269-270`).
  #[must_use]
  pub const fn for_unparseable() -> Self {
    Self::DeadLetters
  }
}
