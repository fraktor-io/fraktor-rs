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

//! Output port callback trait (`OutHandler`, unified `Result<(), StreamError>` contract).

use super::StageContext;
use crate::kernel::error::StreamError;

/// Callbacks invoked on a stage's output port (`stage/GraphStage.scala`).
pub trait OutHandler: Send {
  /// Invoked when downstream pulls this outlet.
  ///
  /// # Errors
  /// Returns a stream error if the handler cannot process downstream demand.
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError>;

  /// Invoked when downstream cancels this outlet (default: `cancelStage(cause)` resolving the
  /// stage's cancellation strategy, `GraphStage.scala:1690`).
  ///
  /// # Errors
  /// Returns a stream error if the handler fails while handling cancellation.
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel_stage(cause);
    Ok(())
  }
}
