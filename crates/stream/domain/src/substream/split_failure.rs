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

//! What a split does when its predicate fails (`Split`, `StreamOfStreams.scala:642-655,729-755`).

use crate::supervision::SupervisionDirective;

/// The end of a `splitWhen` or `splitAfter` whose predicate failed, or none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitFailure {
  /// Fails the stage and its substream.
  FailStage,
  /// Drops the element and pulls the next one.
  DropElement,
}

impl SplitFailure {
  /// Decides by the directive of the supervision strategy.
  ///
  /// `None` says that no substream is open. The predicate then runs outside any `try` (`:646`), so
  /// the strategy is not asked. With a substream, `Restart` fails the stage as well (`:751`).
  #[must_use]
  pub const fn decide(directive: Option<SupervisionDirective>) -> Self {
    match directive {
      | Some(SupervisionDirective::Resume) => Self::DropElement,
      | None | Some(SupervisionDirective::Stop | SupervisionDirective::Restart) => Self::FailStage,
    }
  }
}
