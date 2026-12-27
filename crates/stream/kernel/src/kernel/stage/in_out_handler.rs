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

//! One handler for both ports of a linear stage (`GraphStageLogic with InHandler with OutHandler`,
//! `GraphStage.scala:694-697`).

use super::{InHandler, OutHandler, StageContext};
use crate::kernel::error::StreamError;

/// Callbacks of a stage with one inlet and one outlet that keeps its state in the handler.
///
/// Pekko writes such a stage as `new GraphStageLogic(shape) with InHandler with OutHandler`, with the
/// state in plain fields, and calls `setHandlers(in, out, this)` (`Ops.scala:68-87,100-130`). The
/// stage owns the handler and calls it for one event at a time, so the state needs no lock and need
/// not be `Sync`.
pub trait InOutHandler: Send {
  /// Invoked once before any event of the stage (`GraphStage.scala:1684`).
  ///
  /// # Errors
  /// Returns a stream error if the stage cannot start, which fails it.
  fn pre_start(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  /// Invoked when an upstream element has been pushed and is ready to be grabbed.
  ///
  /// # Errors
  /// Returns a stream error if the handler cannot process the incoming element.
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError>;

  /// Invoked when upstream completes normally (default: `completeStage()`,
  /// `GraphStage.scala:2128`).
  ///
  /// # Errors
  /// Returns a stream error if the handler cannot finish after upstream completion.
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  /// Invoked when upstream fails with `error` (default: `failStage(ex)`, `GraphStage.scala:2134`).
  ///
  /// # Errors
  /// Returns a stream error if the handler itself fails while processing the upstream error.
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }

  /// Invoked when downstream pulls the outlet.
  ///
  /// # Errors
  /// Returns a stream error if the handler cannot process downstream demand.
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError>;

  /// Invoked when downstream cancels the outlet (default: `cancelStage(cause)`,
  /// `GraphStage.scala:2154-2156`).
  ///
  /// # Errors
  /// Returns a stream error if the handler fails while handling cancellation.
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel_stage(cause);
    Ok(())
  }

  /// Invoked once after the last event of the stage (`GraphStage.scala:1690`).
  ///
  /// # Errors
  /// Returns a stream error if the stage cannot stop cleanly, which is logged.
  fn post_stop(&mut self) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The handler that takes the events of an inlet, borrowed from its stage: the one of both ports, or
/// the inlet's own.
pub(crate) enum InletHandler<'a> {
  Both(&'a mut dyn InOutHandler),
  Own(&'a mut dyn InHandler),
}

impl InHandler for InletHandler<'_> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self {
      | Self::Both(handler) => handler.on_push(cx),
      | Self::Own(handler) => handler.on_push(cx),
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self {
      | Self::Both(handler) => handler.on_upstream_finish(cx),
      | Self::Own(handler) => handler.on_upstream_finish(cx),
    }
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    match self {
      | Self::Both(handler) => handler.on_upstream_failure(cx, error),
      | Self::Own(handler) => handler.on_upstream_failure(cx, error),
    }
  }
}

/// The handler that takes the events of an outlet, borrowed from its stage: the one of both ports, or
/// the outlet's own.
pub(crate) enum OutletHandler<'a> {
  Both(&'a mut dyn InOutHandler),
  Own(&'a mut dyn OutHandler),
}

impl OutHandler for OutletHandler<'_> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self {
      | Self::Both(handler) => handler.on_pull(cx),
      | Self::Own(handler) => handler.on_pull(cx),
    }
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    match self {
      | Self::Both(handler) => handler.on_downstream_finish(cx, cause),
      | Self::Own(handler) => handler.on_downstream_finish(cx, cause),
    }
  }
}
