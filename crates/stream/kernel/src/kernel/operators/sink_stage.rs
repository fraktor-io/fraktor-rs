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

//! Sink blueprint creating a one-in [`StageLogic`] (`GraphStage[SinkShape]`).

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  stage::{CreateContext, StageLogic},
};

/// A reusable one-in sink operator blueprint that creates fresh [`StageLogic`] and its
/// materialized value at materialization.
pub trait SinkStage: Send + Sync + 'static {
  /// Value materialized alongside each [`StageLogic`].
  type Mat: Send + 'static;

  /// Default attributes of this sink stage (`GraphStage.initialAttributes`, `GraphStage.scala:73`).
  fn initial_attributes(&self) -> Attributes {
    Attributes::none()
  }

  /// Creates fresh stage logic and materialized value wired to `in_conn`.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if the stage cannot be materialized in `cx`.
  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError>;
}
