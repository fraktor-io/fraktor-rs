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

//! A decoder of `Compression` as a stage between typed ports.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Tells the element types of a decoder, which `Compression` returns without them.
pub(crate) struct DecoderFlow(Arc<dyn FlowStage<Mat = NotUsed>>);

impl DecoderFlow {
  pub(crate) fn new(decoder: Arc<dyn FlowStage<Mat = NotUsed>>) -> Self {
    Self(decoder)
  }
}

impl TypedFlowStage for DecoderFlow {
  type In = ByteString;
  type Out = ByteString;
}

impl FlowStage for DecoderFlow {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(in_conn, out_conn, cx)
  }
}
