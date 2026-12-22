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

//! Where the async callbacks of a started stage deliver (`GraphStageLogic.interpreter`).

use super::AsyncInputQueue;
use crate::kernel::sync::Weak;

/// The interpreter queue and the stage index an [`AsyncCallback`](super::callback::AsyncCallback) delivers to.
#[derive(Clone)]
pub(crate) struct AsyncBinding {
  queue: Weak<AsyncInputQueue>,
  stage: usize,
}

impl AsyncBinding {
  pub(crate) const fn new(queue: Weak<AsyncInputQueue>, stage: usize) -> Self {
    Self { queue, stage }
  }

  pub(crate) const fn queue(&self) -> &Weak<AsyncInputQueue> {
    &self.queue
  }

  pub(crate) const fn stage(&self) -> usize {
    self.stage
  }
}
