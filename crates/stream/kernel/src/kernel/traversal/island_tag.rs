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

//! Tag of an execution island (`PhasedFusingActorMaterializer.scala:666`).

/// Says how the materializer runs an island. Two tags are equal when their names are.
///
/// A materialization fails when it enters an island whose tag has no phase. The stages before that island are
/// created by then (`PhasedFusingActorMaterializer.scala:248`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IslandTag(&'static str);

impl IslandTag {
  /// An island of stages that an actor runs (`GraphStageTag`, `PhasedFusingActorMaterializer.scala:708`).
  pub const GRAPH_STAGE: Self = Self("GraphStageTag");

  /// Creates the tag `name`.
  #[must_use]
  pub const fn new(name: &'static str) -> Self {
    Self(name)
  }

  /// Returns the name of this tag.
  #[must_use]
  pub const fn name(self) -> &'static str {
    self.0
  }
}
