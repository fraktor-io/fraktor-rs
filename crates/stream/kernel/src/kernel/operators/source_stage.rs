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

//! A source operator wired into a linear island by its outlet connection.

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  stage::{CreateContext, StageLogic},
};

/// A reusable stage blueprint with one outlet and no inlet (`GraphStage[SourceShape[T]]`).
pub trait SourceStage: Send + Sync + 'static {
  /// Value materialized alongside each [`StageLogic`].
  type Mat: Send + 'static;

  /// Default attributes of this source stage (`GraphStage.initialAttributes`,
  /// `GraphStage.scala:73`).
  fn initial_attributes(&self) -> Attributes {
    Attributes::none()
  }

  /// Creates fresh stage logic and materialized value wired to `out_conn`.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if the stage cannot be materialized in `cx`.
  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError>;
}
