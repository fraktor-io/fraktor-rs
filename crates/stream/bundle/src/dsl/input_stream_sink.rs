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

//! The sink of `StreamConverters.asInputStream` (`Sink[ByteString, InputStream]`).

use std::time::Duration;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  io::input_stream_sink::InputStreamSinkStage,
  operators::SinkStage,
  stage::{CreateContext, StageLogic},
};

use crate::dsl::InputStream;

/// A sink that materializes an [`InputStream`] reading the bytes it receives.
#[derive(Clone)]
pub struct InputStreamSink {
  stage: InputStreamSinkStage,
  read_timeout: Duration,
}

impl InputStreamSink {
  pub(crate) fn new(read_timeout: Duration) -> Self {
    Self { stage: InputStreamSinkStage::new(), read_timeout }
  }
}

impl SinkStage for InputStreamSink {
  type Mat = InputStream;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, adapter) = self.stage.create_logic_and_materialized_value(in_conn, cx)?;
    Ok((logic, InputStream::new(adapter, self.read_timeout)))
  }
}
