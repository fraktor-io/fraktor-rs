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

//! `OutputStreamGraphStage` (`impl/io/OutputStreamGraphStage.scala:34-109`).

use alloc::{boxed::Box, vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_port::BlockingByteSinkPort;

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::{close_port, port_call, IoOperationIncompleteError, IoResult, IoResultFuture},
  operators::{SharedCore, SinkStage},
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  sync::Arc,
};

type SinkFactory = Arc<dyn Fn() -> Result<Box<dyn BlockingByteSinkPort>, StreamError> + Send + Sync>;

/// Writes every element to a blocking byte sink, flushing after each when `auto_flush` is set.
#[derive(Clone)]
pub struct OutputStreamSinkStage {
  factory: SinkFactory,
  auto_flush: bool,
  attributes: Attributes,
}

impl OutputStreamSinkStage {
  /// The sink of the stream that `factory` opens when the stage starts.
  #[must_use]
  pub fn new(
    factory: impl Fn() -> Result<Box<dyn BlockingByteSinkPort>, StreamError> + Send + Sync + 'static,
    auto_flush: bool,
  ) -> Self {
    let boxed: Box<dyn Fn() -> Result<Box<dyn BlockingByteSinkPort>, StreamError> + Send + Sync> = Box::new(factory);
    Self { factory: Arc::from(boxed), auto_flush, attributes: Attributes::name("outputStreamSink") }
  }
}

struct OutputStreamSinkState {
  stream: Option<Box<dyn BlockingByteSinkPort>>,
  auto_flush: bool,
  bytes_written: u64,
  io_result: IoResultFuture,
}

impl OutputStreamSinkState {
  fn incomplete(&self, cause: StreamError) -> StreamError {
    StreamError::from_error(IoOperationIncompleteError::new(self.bytes_written, cause))
  }

  fn write(&mut self, bytes: &ByteString) -> Result<(), StreamError> {
    let Some(stream) = self.stream.as_mut() else { return Ok(()) };
    port_call(|| stream.write_all(&bytes.to_vec()))?;
    if self.auto_flush {
      port_call(|| stream.flush())?;
    }
    Ok(())
  }
}

struct OutputStreamSinkInHandler {
  state: SharedCore<OutputStreamSinkState>,
}

impl InHandler for OutputStreamSinkInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let next = cx.grab::<ByteString>(InletId::new(0))?;
    self.state.run(|state| match state.write(&next) {
      | Ok(()) => {
        state.bytes_written += next.len() as u64;
        cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
      },
      | Err(error) => {
        let failure = state.incomplete(error.clone());
        state.io_result.try_complete(Err(failure));
        cx.fail_stage(error);
        Ok(())
      },
    })
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.state.run(|state| {
      let failure = state.incomplete(error);
      state.io_result.try_complete(Err(failure));
      Ok(())
    })
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| {
      if let Some(Err(error)) = state.stream.as_mut().map(|stream| port_call(|| stream.flush())) {
        let failure = state.incomplete(error);
        state.io_result.try_complete(Err(failure));
      }
      Ok(())
    })
  }
}

impl SinkStage for OutputStreamSinkStage {
  type Mat = IoResultFuture;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let io_result = IoResultFuture::new();
    let state = SharedCore::new(
      OutputStreamSinkState {
        stream: None,
        auto_flush: self.auto_flush,
        bytes_written: 0,
        io_result: io_result.clone(),
      },
      "OutputStreamSink",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label("outputStreamSink");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    let factory = self.factory.clone();
    let start = state.clone();
    logic.set_pre_start(move |cx| {
      start.run(|state| match StreamError::catching(|| factory()).and_then(|opened| opened) {
        | Ok(stream) => {
          state.stream = Some(stream);
          cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
        },
        | Err(error) => {
          let failure = state.incomplete(error.clone());
          state.io_result.try_complete(Err(failure));
          cx.fail_stage(error);
          Ok(())
        },
      })
    });
    let stop = state.clone();
    logic.set_post_stop_fallible(move || {
      stop.run(|state| {
        let closed = match state.stream.take() {
          // The original closes only after a successful flush (`OutputStreamGraphStage.scala:89-93`);
          // close is tried after a failed flush too so a custom port is not left open, and the
          // flush failure stays the outcome.
          | Some(mut stream) => {
            let flushed = port_call(|| stream.flush());
            let closed = close_port(stream, |stream| stream.close());
            flushed.and(closed)
          },
          | None => Ok(()),
        };
        match closed {
          | Ok(()) => {
            state.io_result.try_complete(Ok(IoResult::successful(state.bytes_written)));
          },
          | Err(error) => {
            let failure = state.incomplete(error);
            state.io_result.try_complete(Err(failure));
          },
        }
        Ok(())
      })
    });
    logic.set_in_handler(0, Box::new(OutputStreamSinkInHandler { state }));
    Ok((logic, io_result))
  }
}
