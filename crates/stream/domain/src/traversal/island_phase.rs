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

//! Phase that runs an island (`PhasedFusingActorMaterializer.scala:77,248`).

/// How the materializer runs the stages of an island.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IslandPhase {
  /// An actor runs the stages (`GraphStageTag -> DefaultPhase`, `PhasedFusingActorMaterializer.scala:110`).
  GraphStage,
}

impl IslandPhase {
  /// Name of the tag of an island of stages (`PhasedFusingActorMaterializer.scala:708`).
  const GRAPH_STAGE_TAG: &'static [u8] = b"GraphStageTag";

  /// Looks up the phase of the island tag with the UTF-8 `name`, as `phases(tag)` does
  /// (`PhasedFusingActorMaterializer.scala:248`).
  ///
  /// Returns `None` for a tag without a phase. The caller then refuses the island.
  #[must_use]
  pub fn of_tag(name: &[u8]) -> Option<Self> {
    if *name == *Self::GRAPH_STAGE_TAG {
      Some(Self::GraphStage)
    } else {
      None
    }
  }
}
