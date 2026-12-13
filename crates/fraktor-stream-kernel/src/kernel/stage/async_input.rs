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

//! One queued async input of a stage (`GraphInterpreter.onAsyncInput`).

use alloc::boxed::Box;

use super::StageContext;
use crate::kernel::error::StreamError;

pub(crate) type InputAction = Box<dyn FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send>;

pub(crate) enum AsyncInput {
  Callback { stage: usize, action: InputAction },
  StageActorDrain { stage: usize },
  Abort { error: StreamError },
}

impl AsyncInput {
  pub(crate) const fn stage(&self) -> Option<usize> {
    match self {
      | Self::Callback { stage, .. } | Self::StageActorDrain { stage } => Some(*stage),
      | Self::Abort { .. } => None,
    }
  }
}
