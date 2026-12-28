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

//! `Terminated` filtering of the stage actor (`GraphStage.scala:283-296`).

/// What the stage actor does with a `Terminated` notice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminatedRouting {
  /// The stage watches the actor: unwatch it, then hand the notice to the current behaviour.
  UnwatchAndDeliver,
  /// The stage does not watch the actor (any more): drop the notice.
  Drop,
}

impl TerminatedRouting {
  /// Routes a `Terminated` notice by whether the stage actor watches its actor.
  #[must_use]
  pub const fn route(watching: bool) -> Self {
    if watching {
      Self::UnwatchAndDeliver
    } else {
      Self::Drop
    }
  }
}
