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

//! The materialized completion that a sink's handler and its `postStop` hook share.

use super::SinkCompletion;
use crate::kernel::error::{AbruptStageTerminationError, StreamError};

/// Delivers the first terminal signal to a [`SinkCompletion`], which keeps it.
#[derive(Clone)]
pub(crate) struct CompletionCallback(SinkCompletion);

impl CompletionCallback {
  /// Delivers the terminal signal to `completion`.
  pub(crate) const fn from_sink(completion: SinkCompletion) -> Self {
    Self(completion)
  }

  /// Completes with `outcome` unless an earlier terminal signal already did.
  pub(crate) fn complete(&self, outcome: Result<(), StreamError>) {
    self.0.complete(outcome);
  }

  /// Reports abrupt stage termination when the stage stopped before any terminal signal
  /// (`GraphStages.scala:467`).
  pub(crate) fn abort(&self, stage: &str) {
    self.complete(Err(StreamError::from_error(AbruptStageTerminationError::new(stage))));
  }
}
