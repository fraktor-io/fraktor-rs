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

//! `asOutputStream`'s stage (`OutputStreamSourceStage.scala:37-74`).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

use super::{AdapterToStageMessage, OutputStreamAdapter, PermitPool, StageEnd};
use crate::kernel::{
  attributes::{Attributes, InputBufferAttribute},
  error::StreamError,
  io::IllegalArgumentError,
  operators::{SharedCore, SourceStage},
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  sync::Arc,
};

const OUT: OutletId = OutletId::new(0);
const LABEL: &str = "outputStreamSource";
const DEFAULT_MAX_BUFFER: u32 = 16;

/// The source that materializes an [`OutputStreamAdapter`] emitting the bytes written to it
/// (`StreamConverters.asOutputStream`, `OutputStreamSourceStage.scala:37-74`).
///
/// The internal buffer holds up to the inherited `InputBuffer` maximum (default 16) chunks;
/// writers acquire one permit per chunk and the stage releases that permit once the chunk is
/// pushed downstream.
#[derive(Clone)]
pub struct OutputStreamSourceStage {
  attributes: Attributes,
}

impl OutputStreamSourceStage {
  /// The `outputStreamSource` stage (`DefaultAttributes.outputStreamSource`).
  #[must_use]
  pub fn new() -> Self {
    Self { attributes: Attributes::name(LABEL) }
  }
}

impl Default for OutputStreamSourceStage {
  fn default() -> Self {
    Self::new()
  }
}

struct Core {
  queue: VecDeque<ByteString>,
  closing: bool,
  permits: Arc<PermitPool>,
}

impl Core {
  fn on_send(&mut self, cx: &mut StageContext<'_>, data: ByteString) -> Result<(), StreamError> {
    if cx.is_closed_out(OUT) {
      return Ok(());
    }
    if cx.is_available_out(OUT) && self.queue.is_empty() {
      cx.push(OUT, data).map_err(StreamError::from_protocol)?;
      self.permits.release();
    } else {
      self.queue.push_back(data);
    }
    Ok(())
  }

  fn on_close(&mut self, cx: &mut StageContext<'_>) {
    self.closing = true;
    if self.queue.is_empty() {
      cx.complete_stage();
    }
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(data) = self.queue.pop_front() {
      cx.push(OUT, data).map_err(StreamError::from_protocol)?;
      self.permits.release();
      if self.closing && self.queue.is_empty() {
        cx.complete_stage();
      }
    }
    Ok(())
  }
}

struct OutputStreamSourceOutHandler(SharedCore<Core>);

impl OutHandler for OutputStreamSourceOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| core.on_pull(cx))
  }
}

impl SourceStage for OutputStreamSourceStage {
  type Mat = OutputStreamAdapter;

  fn initial_attributes(&self) -> Attributes {
    self.attributes.clone()
  }

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let max_buffer = effective.get::<InputBufferAttribute>().map_or(DEFAULT_MAX_BUFFER, InputBufferAttribute::max);
    if max_buffer == 0 {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(
        "Buffer size must be greater than 0",
      )));
    }
    let capacity = usize::try_from(max_buffer).unwrap_or(usize::MAX);
    let permits = Arc::new(PermitPool::new(capacity));
    let shared = SharedCore::new(Core { queue: VecDeque::new(), closing: false, permits: permits.clone() }, LABEL);
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label(LABEL);
    logic.set_attributes(&effective);
    let callback_core = shared.clone();
    let callback = logic.async_callback(move |stage_cx, message: AdapterToStageMessage| {
      callback_core.run(|core| match message {
        | AdapterToStageMessage::Send(data) => core.on_send(stage_cx, data),
        | AdapterToStageMessage::Close => {
          core.on_close(stage_cx);
          Ok(())
        },
      })
    });
    let end = StageEnd::new(permits.clone());
    logic.set_post_stop(move || drop(end));
    logic.set_out_handler(0, Box::new(OutputStreamSourceOutHandler(shared)));
    Ok((logic, OutputStreamAdapter::new(permits, callback)))
  }
}
