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

//! Whether a selection step asks a live cell or a terminated one.

/// The cell a selection step asks for its children.
///
/// Pekko walks a selection from the anchor's own cell
/// (`ActorSelection.deliverSelection`). A terminated cell has no children
/// left (`TerminatedChildrenContainer`) and no function references
/// (`Children.stopFunctionRefs`), so a step from it reaches nobody, even when
/// a later incarnation lives at the same path.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ParentCell {
  /// The incarnation the tree records at its path.
  Current,
  /// An incarnation that has been replaced or has terminated.
  Terminated,
}

impl ParentCell {
  /// Classifies a parent by whether it is the incarnation the tree records
  /// at its path.
  pub(crate) const fn from_current(is_current: bool) -> Self {
    if is_current {
      Self::Current
    } else {
      Self::Terminated
    }
  }

  /// Returns whether a step from this cell sees its children.
  pub(crate) const fn sees_children(self) -> bool {
    match self {
      | Self::Current => true,
      | Self::Terminated => false,
    }
  }
}
