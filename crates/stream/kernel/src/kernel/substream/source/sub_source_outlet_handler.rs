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

//! Handler of a [`SubSourceOutlet`](super::SubSourceOutlet) (`OutHandler`, `GraphStage.scala:1785-1800`).
use super::SubSourceOutlet;
use crate::kernel::{error::StreamError, stage::StageContext};

/// Reacts, inside the parent stage, to demand and cancellation from a materialized
/// [`SubSource`](super::SubSource).
pub trait SubSourceOutletHandler<T>: Send {
  /// Called when the substream requests one element while the outlet is open.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] to fail the parent stage.
  fn on_pull(&mut self, cx: &mut StageContext<'_>, outlet: &SubSourceOutlet<T>) -> Result<(), StreamError>;

  /// Called once when the substream cancels while the outlet is open; cancels the parent stage
  /// by default.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] to fail the parent stage.
  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _outlet: &SubSourceOutlet<T>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    cx.cancel_stage(cause);
    Ok(())
  }
}
