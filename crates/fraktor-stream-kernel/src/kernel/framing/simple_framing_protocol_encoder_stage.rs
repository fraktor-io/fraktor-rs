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

//! `Framing.simpleFramingProtocolEncoder` (`Framing.scala:184-207`).

use alloc::{boxed::Box, format, vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

use super::FramingError;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{FlowStage, PullUpstreamOutHandler, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Prefixes each message with its length as a 4-byte big-endian header.
#[derive(Clone)]
pub struct SimpleFramingProtocolEncoderStage {
  maximum_message_length: i64,
  attributes: Attributes,
}

impl SimpleFramingProtocolEncoderStage {
  /// Encoder that fails on messages longer than `maximum_message_length` bytes.
  #[must_use]
  pub fn new(maximum_message_length: i64) -> Self {
    Self { maximum_message_length, attributes: Attributes::none() }
  }
}

struct EncoderInHandler {
  maximum_message_length: i64,
}

impl InHandler for EncoderInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let message = cx.grab::<ByteString>(InletId::new(0))?;
    let size = i64::try_from(message.len()).unwrap_or(i64::MAX);
    if size > self.maximum_message_length {
      cx.fail_stage(StreamError::from_error(FramingError::new(format!(
        "Maximum allowed message size is {} but tried to send {size} bytes",
        self.maximum_message_length
      ))));
      return Ok(());
    }
    let header = (size as u32).to_be_bytes();
    let framed = ByteString::from_array(&header, 0, header.len()).concat(&message);
    cx.push(OutletId::new(0), framed).map_err(StreamError::from_protocol)
  }
}

impl TypedFlowStage for SimpleFramingProtocolEncoderStage {
  type In = ByteString;
  type Out = ByteString;
}

impl FlowStage for SimpleFramingProtocolEncoderStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("SimpleFramingProtocolEncoder");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(EncoderInHandler { maximum_message_length: self.maximum_message_length }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
