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

//! `CompressionUtils.compressorFlow` (`CompressionUtils.scala:31-63`).

use alloc::{boxed::Box, vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::compression::CompressedOutput;

use crate::kernel::{
  attributes::Attributes,
  compression::Compressor,
  error::StreamError,
  operators::{FlowStage, PullUpstreamOutHandler, SharedCore},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

type CompressorFactory = Arc<dyn Fn() -> Result<Box<dyn Compressor>, StreamError> + Send + Sync>;

/// Compresses each element with a compressor created per materialization, flushing each element
/// when `auto_flush` is set, and emits the compressor's final block before it completes.
#[derive(Clone)]
pub struct CompressorStage {
  new_compressor: CompressorFactory,
  auto_flush: bool,
  attributes: Attributes,
}

impl CompressorStage {
  /// A reusable stage that compresses with the compressor `new_compressor` creates on each
  /// materialization.
  #[must_use]
  pub fn new(
    new_compressor: impl Fn() -> Result<Box<dyn Compressor>, StreamError> + Send + Sync + 'static,
    auto_flush: bool,
  ) -> Self {
    let boxed: Box<dyn Fn() -> Result<Box<dyn Compressor>, StreamError> + Send + Sync> = Box::new(new_compressor);
    Self { new_compressor: Arc::from(boxed), auto_flush, attributes: Attributes::name("compressor") }
  }
}

struct CompressorState {
  compressor: Option<Box<dyn Compressor>>,
  auto_flush: bool,
}

impl CompressorState {
  fn compressor(&mut self) -> Result<&mut Box<dyn Compressor>, StreamError> {
    self.compressor.as_mut().ok_or_else(|| StreamError::from_message("the compressor is closed"))
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let grabbed = cx.grab::<ByteString>(InletId::new(0))?;
    let auto_flush = self.auto_flush;
    let compressor = self.compressor()?;
    let data = if auto_flush { compressor.compress_and_flush(&grabbed)? } else { compressor.compress(&grabbed)? };
    match CompressedOutput::of(data.len()) {
      | CompressedOutput::Push => cx.push(OutletId::new(0), data).map_err(StreamError::from_protocol),
      | CompressedOutput::Pull => cx.pull(InletId::new(0)).map_err(StreamError::from_protocol),
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let data = self.compressor()?.finish()?;
    if !data.is_empty() {
      cx.emit(OutletId::new(0), data).map_err(StreamError::from_protocol)?;
    }
    cx.complete_stage();
    Ok(())
  }

  fn close(&mut self) {
    if let Some(mut compressor) = self.compressor.take() {
      compressor.close();
    }
  }
}

struct CompressorInHandler {
  state: SharedCore<CompressorState>,
}

impl InHandler for CompressorInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| StreamError::catching(|| state.on_push(cx)).and_then(|outcome| outcome))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| StreamError::catching(|| state.on_upstream_finish(cx)).and_then(|outcome| outcome))
  }
}

impl FlowStage for CompressorStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let created = StreamError::catching(|| (self.new_compressor)()).and_then(|created| created);
    let (compressor, setup_failure) = match created {
      | Ok(compressor) => (Some(compressor), None),
      | Err(error) => (None, Some(error)),
    };
    let state = SharedCore::new(CompressorState { compressor, auto_flush: self.auto_flush }, "Compressor");
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("Compressor");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    if let Some(error) = setup_failure {
      logic.set_pre_start(move |cx| {
        cx.fail_stage(error);
        Ok(())
      });
    }
    logic.set_in_handler(0, Box::new(CompressorInHandler { state: state.clone() }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    logic.set_post_stop_fallible(move || state.run(|state| StreamError::catching(|| state.close())));
    Ok((logic, NotUsed))
  }
}
