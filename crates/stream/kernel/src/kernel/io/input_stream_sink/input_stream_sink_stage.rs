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

//! `asInputStream`'s stage (`InputStreamSinkStage.scala:53-121`).

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::converters::SinkPullGate;

use super::{AdapterToStageMessage, InputStreamAdapter, SharedBuffer, StageEnd, StreamToAdapterMessage};
use crate::kernel::{
  attributes::{Attributes, InputBufferAttribute},
  error::StreamError,
  io::IllegalArgumentError,
  operators::SinkStage,
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

const IN: InletId = InletId::new(0);
const LABEL: &str = "inputStreamSink";
const DEFAULT_MAX_BUFFER: u32 = 16;

/// The sink that materializes an [`InputStreamAdapter`] reading the bytes it receives
/// (`StreamConverters.asInputStream`).
///
/// The queue between stage and reader holds the inherited `InputBuffer` maximum (default 16)
/// elements.
#[derive(Clone)]
pub struct InputStreamSinkStage {
  attributes: Attributes,
}

impl InputStreamSinkStage {
  /// The `inputStreamSink` stage.
  #[must_use]
  pub fn new() -> Self {
    Self { attributes: Attributes::name(LABEL) }
  }
}

impl Default for InputStreamSinkStage {
  fn default() -> Self {
    Self::new()
  }
}

fn pull_if_allowed(shared: &LockCell<SharedBuffer>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  let remaining = shared.with(|buffer| buffer.remaining_capacity());
  let gate = SinkPullGate::new(i32::try_from(remaining).unwrap_or(i32::MAX), cx.has_been_pulled(IN));
  if gate.may_pull() {
    cx.pull(IN).map_err(StreamError::from_protocol)?;
  }
  Ok(())
}

struct InputStreamSinkInHandler {
  shared: Arc<LockCell<SharedBuffer>>,
}

impl InHandler for InputStreamSinkInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.shared.with(|buffer| buffer.remaining_capacity()) <= 1 {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(
        "one queue slot stays free for Finished or Failed",
      )));
    }
    let bytes = cx.grab::<ByteString>(IN)?;
    if !bytes.is_empty() {
      SharedBuffer::notify(&self.shared, |buffer| buffer.offer(StreamToAdapterMessage::Data(bytes)));
    }
    pull_if_allowed(&self.shared, cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    SharedBuffer::notify(&self.shared, |buffer| buffer.signal_completion(StreamToAdapterMessage::Finished));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let failure = error.clone();
    SharedBuffer::notify(&self.shared, |buffer| buffer.signal_completion(StreamToAdapterMessage::Failed(failure)));
    cx.fail_stage(error);
    Ok(())
  }
}

impl SinkStage for InputStreamSinkStage {
  type Mat = InputStreamAdapter;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let max_buffer = effective.get::<InputBufferAttribute>().map_or(DEFAULT_MAX_BUFFER, InputBufferAttribute::max);
    let shared = Arc::new(LockCell::new(SharedBuffer::new(usize::try_from(max_buffer).unwrap_or(usize::MAX))));
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label(LABEL);
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    let start = shared.clone();
    logic.set_pre_start(move |stage_cx| {
      SharedBuffer::notify(&start, |buffer| buffer.offer(StreamToAdapterMessage::Initialized));
      stage_cx.pull(IN).map_err(StreamError::from_protocol)
    });
    let acknowledged = shared.clone();
    let callback = logic.async_callback(move |stage_cx, message: AdapterToStageMessage| match message {
      | AdapterToStageMessage::ReadElementAcknowledgement => pull_if_allowed(&acknowledged, stage_cx),
      | AdapterToStageMessage::Close => {
        stage_cx.complete_stage();
        Ok(())
      },
    });
    let end = StageEnd::new(shared.clone(), LABEL);
    logic.set_post_stop(move || drop(end));
    logic.set_in_handler(0, Box::new(InputStreamSinkInHandler { shared: shared.clone() }));
    Ok((logic, InputStreamAdapter::new(shared, callback)))
  }
}
