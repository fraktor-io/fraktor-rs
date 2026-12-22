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

//! A stage stopped before it finished (`AbruptStageTerminationException`, `ActorMaterializer.scala:172-175`).

use alloc::string::String;
use core::{error::Error, fmt};

/// Signals that a stage was stopped abruptly, for example by a materializer or actor system shutdown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbruptStageTerminationError {
  stage: String,
}

impl AbruptStageTerminationError {
  /// Creates the failure of the stage labelled `stage`.
  #[must_use]
  pub fn new(stage: impl Into<String>) -> Self {
    Self { stage: stage.into() }
  }
}

impl fmt::Display for AbruptStageTerminationError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "GraphStage [{}] terminated abruptly, caused by for example materializer or actor system termination.",
      self.stage
    )
  }
}

impl Error for AbruptStageTerminationError {}
