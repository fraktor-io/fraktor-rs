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

//! Which stage of a source an operator may take instead of running the source
//! (`TraversalBuilder.scala:359-433`).

use super::SourceStageKind;

/// What the builder of a source tells about the stage in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceFinder {
  is_async: bool,
  stands_alone: bool,
}

impl SourceFinder {
  /// Creates the finder for a source.
  ///
  /// `is_async` says whether its attributes ask for an island. `stands_alone` says whether it holds one stage,
  /// without another stage and with the materialized value of that stage.
  #[must_use]
  pub const fn new(is_async: bool, stands_alone: bool) -> Self {
    Self { is_async, stands_alone }
  }

  /// Returns whether `getSingleSource` finds a stage of this `kind` (`TraversalBuilder.scala:359-389`).
  #[must_use]
  pub const fn finds_single(self, kind: SourceStageKind) -> bool {
    match kind {
      | SourceStageKind::Single => self.is_open(),
      | SourceStageKind::Empty | SourceStageKind::Iterable | SourceStageKind::Failed | SourceStageKind::Other => false,
    }
  }

  /// Returns whether `getValuePresentedSource` finds a stage of this `kind` (`TraversalBuilder.scala:396-433`).
  #[must_use]
  pub const fn finds_presented(self, kind: SourceStageKind) -> bool {
    match kind {
      | SourceStageKind::Empty | SourceStageKind::Single | SourceStageKind::Iterable | SourceStageKind::Failed => {
        self.is_open()
      },
      | SourceStageKind::Other => false,
    }
  }

  /// The stage is all that the source is, and it needs no actor of its own (`TraversalBuilder.scala:374-383`).
  const fn is_open(self) -> bool {
    self.stands_alone && !self.is_async
  }
}
