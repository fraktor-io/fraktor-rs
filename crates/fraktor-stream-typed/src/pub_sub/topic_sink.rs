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

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{sink::ForeachSink, SinkStage},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Reusable sink built by [`PubSub::sink`](super::PubSub::sink).
#[derive(Clone)]
pub struct TopicSink<T> {
  pub(super) sink: ForeachSink<T>,
}

impl<T: Send + 'static> SinkStage for TopicSink<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, _) = self.sink.create_logic_and_materialized_value(in_conn, cx)?;
    Ok((logic, NotUsed))
  }
}
