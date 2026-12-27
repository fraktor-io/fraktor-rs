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

//! `InputStreamSource` (`impl/io/InputStreamSource.scala:36-142`).

use alloc::{boxed::Box, format, vec, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_port::BlockingByteSourcePort;

use crate::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  dsl::Source,
  error::{AbruptTerminationError, StreamError},
  graph_ops::{GraphFragment, GraphStage},
  io::{close_port, port_call, IllegalArgumentError, IoOperationIncompleteError, IoResult, IoResultFuture},
  operators::{SharedCore, SourceStage},
  shape::{Outlet, OutletId},
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  sync::Arc,
};

type SourceFactory = Arc<dyn Fn() -> Result<Box<dyn BlockingByteSourcePort>, StreamError> + Send + Sync>;

/// Emits the bytes of a blocking byte source in chunks of at most `chunk_size` bytes.
#[derive(Clone)]
pub struct InputStreamSourceStage {
  factory: SourceFactory,
  chunk_size: usize,
  attributes: Attributes,
}

impl InputStreamSourceStage {
  /// The source of the stream that `factory` opens when the stage starts.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`] when `chunk_size` is zero (`InputStreamSource.scala:43`).
  pub fn new(
    factory: impl Fn() -> Result<Box<dyn BlockingByteSourcePort>, StreamError> + Send + Sync + 'static,
    chunk_size: usize,
  ) -> Result<Self, StreamError> {
    if chunk_size == 0 {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(&format!(
        "chunkSize must be > 0 (was {chunk_size})"
      ))));
    }
    let boxed: Box<dyn Fn() -> Result<Box<dyn BlockingByteSourcePort>, StreamError> + Send + Sync> = Box::new(factory);
    let attributes = Attributes::name("inputStreamSource")
      .and_attribute(DispatcherAttribute::blocking_io_or_override(&Attributes::none()));
    Ok(Self { factory: Arc::from(boxed), chunk_size, attributes })
  }

  /// Adds `attributes`, for example a dispatcher overriding `ActorAttributes.IODispatcher`
  /// (`InputStreamSource.scala:49`, `Stages.scala:143`).
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Returns this stage's configured attributes, including `DefaultAttributes.inputStreamSource`.
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Wraps this stage into a [`Source`] preserving its default `IODispatcher` attributes and
  /// async island isolation (`InputStreamSource.scala:49`, `Stages.scala:143`).
  #[must_use]
  pub fn into_source(self) -> Source<ByteString, IoResultFuture> {
    Source::from_graph(GraphFragment::from_stage(self))
  }
}

struct InputStreamSourceState {
  buffer: Vec<u8>,
  read_bytes_total: u64,
  stream: Option<Box<dyn BlockingByteSourcePort>>,
  io_result: IoResultFuture,
}

impl InputStreamSourceState {
  fn close_input_stream(&mut self, cx: &mut StageContext<'_>) {
    if let Some(stream) = self.stream.take() {
      if let Err(error) = close_port(stream, |stream| stream.close()) {
        self.io_result.try_complete(Err(StreamError::from_error(IoOperationIncompleteError::new(
          self.read_bytes_total,
          error.clone(),
        ))));
        cx.fail_stage(error);
      }
    }
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let read = match self.stream.as_mut() {
      | Some(stream) => port_call(|| stream.read(&mut self.buffer)),
      | None => Ok(0),
    };
    match read {
      | Ok(0) => {
        self.close_input_stream(cx);
        self.io_result.try_complete(Ok(IoResult::successful(self.read_bytes_total)));
        cx.complete_stage();
        Ok(())
      },
      | Ok(read) => {
        self.read_bytes_total += read as u64;
        cx.push(OutletId::new(0), ByteString::from_array(&self.buffer, 0, read)).map_err(StreamError::from_protocol)
      },
      | Err(error) => {
        self.close_input_stream(cx);
        self.io_result.try_complete(Err(StreamError::from_error(IoOperationIncompleteError::new(
          self.read_bytes_total,
          error.clone(),
        ))));
        cx.fail_stage(error);
        Ok(())
      },
    }
  }
}

struct InputStreamSourceOutHandler {
  state: SharedCore<InputStreamSourceState>,
}

impl OutHandler for InputStreamSourceOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| state.on_pull(cx))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.state.run(|state| {
      if !state.io_result.is_completed() {
        state.close_input_stream(cx);
        if StageContext::cancel_cause_kind(cause.as_ref()).is_normal_cancellation() {
          state.io_result.try_complete(Ok(IoResult::successful(state.read_bytes_total)));
        } else if let Some(error) = cause.clone() {
          state.io_result.try_complete(Err(StreamError::from_error(IoOperationIncompleteError::with_message(
            "Downstream failed before input stream reached end",
            state.read_bytes_total,
            error,
          ))));
        }
      }
      cx.cancel_stage(cause);
      Ok(())
    })
  }
}

impl SourceStage for InputStreamSourceStage {
  type Mat = IoResultFuture;

  fn initial_attributes(&self) -> Attributes {
    self.attributes.clone()
  }

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = self.attributes.and(cx.inherited());
    let io_result = IoResultFuture::new();
    let state = SharedCore::new(
      InputStreamSourceState {
        buffer: vec![0; self.chunk_size],
        read_bytes_total: 0,
        stream: None,
        io_result: io_result.clone(),
      },
      "InputStreamSource",
    );
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label("inputStreamSource");
    logic.set_attributes(&effective);
    let factory = self.factory.clone();
    let start = state.clone();
    logic.set_pre_start(move |cx| {
      start.run(|state| {
        match StreamError::catching(|| factory()).and_then(|opened| opened) {
          | Ok(stream) => state.stream = Some(stream),
          | Err(error) => {
            state
              .io_result
              .try_complete(Err(StreamError::from_error(IoOperationIncompleteError::new(0, error.clone()))));
            cx.fail_stage(error);
          },
        }
        Ok(())
      })
    });
    let stop = state.clone();
    logic.set_post_stop_fallible(move || {
      stop.run(|state| {
        if !state.io_result.is_completed() {
          if let Some(stream) = state.stream.take() {
            drop(close_port(stream, |stream| stream.close()));
          }
          state.io_result.try_complete(Err(StreamError::from_error(AbruptTerminationError::new(
            "Processor actor terminated abruptly (InputStreamSource)",
          ))));
        }
        Ok(())
      })
    });
    logic.set_out_handler(0, Box::new(InputStreamSourceOutHandler { state }));
    Ok((logic, io_result))
  }
}

impl GraphStage for InputStreamSourceStage {
  type Mat = IoResultFuture;
  type Shape = Outlet<ByteString>;

  fn initial_attributes(&self) -> Attributes {
    self.attributes.clone()
  }

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    SourceStage::create_logic_and_materialized_value(self, out_connections[0], cx)
  }
}
