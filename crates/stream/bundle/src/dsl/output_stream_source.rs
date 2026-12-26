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

//! The source of `StreamConverters.asOutputStream` (`Source[ByteString, OutputStream]`).

use std::time::Duration;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  io::output_stream_source::OutputStreamSourceStage,
  operators::SourceStage,
  stage::{CreateContext, StageLogic},
};

use crate::dsl::OutputStream;

/// A source that materializes an [`OutputStream`] feeding the bytes written to it downstream.
#[derive(Clone)]
pub struct OutputStreamSource {
  stage: OutputStreamSourceStage,
  write_timeout: Duration,
}

impl OutputStreamSource {
  pub(crate) fn new(write_timeout: Duration) -> Self {
    Self { stage: OutputStreamSourceStage::new(), write_timeout }
  }
}

impl SourceStage for OutputStreamSource {
  type Mat = OutputStream;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, adapter) = self.stage.create_logic_and_materialized_value(out_conn, cx)?;
    Ok((logic, OutputStream::new(adapter, self.write_timeout)))
  }
}
