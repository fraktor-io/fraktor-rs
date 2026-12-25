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

//! An island that is ready to run (`GraphStageIsland`, `PhasedFusingActorMaterializer.scala:722-889`).

use crate::{
  async_time::StageTimerRegistry,
  kernel::{attributes::Attributes, error::StreamError, interpreter::GraphInterpreter},
};

/// The interpreter of an island, the effective attributes where the traversal entered it, and the
/// timers of its stages.
pub(crate) struct PhaseIsland {
  pub(crate) interpreter: GraphInterpreter,
  pub(crate) attributes: Attributes,
  pub(crate) timers: Option<StageTimerRegistry>,
}

impl PhaseIsland {
  /// Ends an island that will not run: clears its timers and aborts its stages with `error`.
  pub(crate) fn abandon(mut self, error: &StreamError) {
    if let Some(timers) = &self.timers {
      timers.clear_all();
    }
    self.interpreter.try_abort(error.clone());
  }
}
