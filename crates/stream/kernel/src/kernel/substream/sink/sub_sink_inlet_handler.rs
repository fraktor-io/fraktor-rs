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

//! Handler of a [`SubSinkInlet`](super::SubSinkInlet) (`InHandler`, `GraphStage.scala:1711-1735`).
use super::SubSinkInlet;
use crate::kernel::{error::StreamError, stage::StageContext};

/// Reacts, inside the parent stage, to elements and termination from a materialized
/// [`SubSink`](super::SubSink).
pub trait SubSinkInletHandler<T>: Send {
  /// Called when an element arrived while the inlet is open; take it with
  /// [`SubSinkInlet::grab`].
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] to fail the parent stage.
  fn on_push(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<T>) -> Result<(), StreamError>;

  /// Called once when the substream completes while the inlet is open; completes the parent
  /// stage by default.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] to fail the parent stage.
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>, _inlet: &SubSinkInlet<T>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  /// Called once when the substream fails while the inlet is open; fails the parent stage by
  /// default.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] to fail the parent stage.
  fn on_upstream_failure(
    &mut self,
    cx: &mut StageContext<'_>,
    _inlet: &SubSinkInlet<T>,
    error: StreamError,
  ) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}
