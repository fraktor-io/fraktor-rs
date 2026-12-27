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

//! Input port callback trait (`InHandler`, unified `Result<(), StreamError>` contract).

use super::StageContext;
use crate::kernel::error::StreamError;

/// Callbacks invoked on a stage's input port (`stage/GraphStage.scala`).
pub trait InHandler: Send {
  /// Invoked when an upstream element has been pushed and is ready to be grabbed.
  ///
  /// # Errors
  /// Returns a stream error if the handler cannot process the incoming element.
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError>;

  /// Invoked when upstream completes normally.
  ///
  /// # Errors
  /// Returns a stream error if the handler cannot finish after upstream completion.
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  /// Invoked when upstream fails with `error`.
  ///
  /// # Errors
  /// Returns a stream error if the handler itself fails while processing the upstream error.
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}
