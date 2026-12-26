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

//! One async input of a stage (`AsyncInput`, `ActorGraphInterpreter.scala:624-650`).

use alloc::boxed::Box;

use super::StageContext;
use crate::kernel::error::StreamError;

pub(crate) type InputAction = Box<dyn FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send>;

pub(crate) enum AsyncInput {
  /// An event of an async callback, which costs one of the event limit (`AsyncInput`).
  Callback { stage: usize, action: InputAction },
  /// A signal of another island, which costs nothing itself (`SimpleBoundaryEvent`, `:70-79`).
  Boundary { stage: usize, action: InputAction },
  /// One drain batch of a lazy stage actor (`EventLimitHandler`).
  StageActorDrain { stage: usize },
  /// The end of the stream supervisor.
  Abort { error: StreamError },
}

impl AsyncInput {
  pub(crate) const fn callback(stage: usize, action: InputAction) -> Self {
    Self::Callback { stage, action }
  }

  pub(crate) const fn boundary(stage: usize, action: InputAction) -> Self {
    Self::Boundary { stage, action }
  }

  pub(crate) const fn stage(&self) -> Option<usize> {
    match self {
      | Self::Callback { stage, .. } | Self::Boundary { stage, .. } | Self::StageActorDrain { stage } => Some(*stage),
      | Self::Abort { .. } => None,
    }
  }
}
