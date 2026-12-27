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

//! `FileSource` (`impl/io/IOSources.scala:47-162`).

use alloc::{boxed::Box, collections::VecDeque, format, string::String, vec, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::file_io::ChunkRead;
use fraktor_stream_port::{
  file::{FileChannelOpenerPort, FileChannelPort},
  IoErrorKind, PortIoError,
};

use crate::kernel::{
  attributes::{Attributes, DispatcherAttribute, InputBufferAttribute},
  dsl::Source,
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  io::{close_port, port_call, IllegalArgumentError, IoOperationIncompleteError, IoResult, IoResultFuture},
  operators::{SharedCore, SourceStage},
  shape::{Outlet, OutletId},
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  sync::Arc,
};

const DEFAULT_READ_AHEAD: usize = 16;

/// Reads a file in chunks of `chunk_size` bytes, from `start_position`, through a
/// [`FileChannelOpenerPort`].
#[derive(Clone)]
pub struct FileSourceStage {
  opener: Arc<dyn FileChannelOpenerPort>,
  path: String,
  chunk_size: usize,
  start_position: u64,
  attributes: Attributes,
}

impl FileSourceStage {
  /// The source of `path`.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`] when `chunk_size` is zero (`IOSources.scala:55`).
  pub fn new(
    opener: Arc<dyn FileChannelOpenerPort>,
    path: impl Into<String>,
    chunk_size: usize,
    start_position: u64,
  ) -> Result<Self, StreamError> {
    if chunk_size == 0 {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(
        "chunkSize must be greater than 0",
      )));
    }
    let attributes =
      Attributes::name("fileSource").and_attribute(DispatcherAttribute::blocking_io_or_override(&Attributes::none()));
    Ok(Self { opener, path: path.into(), chunk_size, start_position, attributes })
  }

  /// Adds `attributes`, for example an input buffer that bounds the read-ahead or a dispatcher
  /// overriding `ActorAttributes.IODispatcher` (`FileIO.scala:64`, `Stages.scala:145`).
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Returns this stage's configured attributes, including `DefaultAttributes.fileSource`.
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Wraps this stage into a [`Source`] preserving its default `IODispatcher` attributes and
  /// async island isolation (`FileIO.scala:64`, `Stages.scala:145`).
  #[must_use]
  pub fn into_source(self) -> Source<ByteString, IoResultFuture> {
    Source::from_graph(GraphFragment::from_stage(self))
  }
}

struct FileSourceState {
  chunk_size: usize,
  max_read_ahead: usize,
  channel: Option<Box<dyn FileChannelPort>>,
  position: u64,
  eof_encountered: bool,
  emitting: VecDeque<ByteString>,
  io_result: IoResultFuture,
}

impl FileSourceState {
  fn success(&mut self, cx: &mut StageContext<'_>) {
    cx.complete_stage();
    self.io_result.try_complete(Ok(IoResult::successful(self.position)));
  }

  fn read_ahead(&mut self, cx: &mut StageContext<'_>) -> Result<Vec<ByteString>, StreamError> {
    let mut chunks = Vec::new();
    let mut buffer = vec![0_u8; self.chunk_size];
    let chunk_size = i32::try_from(self.chunk_size).unwrap_or(i32::MAX);
    while chunks.len() < self.max_read_ahead && !self.eof_encountered {
      let Some(channel) = self.channel.as_mut() else { break };
      let position = self.position;
      let read = match port_call(|| channel.read_at(&mut buffer, position)) {
        | Ok(read) => read,
        | Err(error) => {
          cx.fail_stage(error.clone());
          self.io_result.try_complete(Ok(IoResult::failed(self.position, error.clone())));
          return Err(error);
        },
      };
      let outcome = ChunkRead::new(i32::try_from(read).unwrap_or(i32::MAX), chunk_size);
      if outcome.has_data() {
        self.position += read as u64;
        chunks.push(ByteString::from_array(&buffer, 0, read));
      }
      if outcome.is_end_of_file() {
        self.eof_encountered = true;
      }
    }
    Ok(chunks)
  }

  // `emitMultiple(out, chunks, andThen)` (`IOSources.scala:103-106`): the completion runs right
  // after the last chunk is pushed.
  fn emit_next(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(chunk) = self.emitting.pop_front() {
      cx.push(OutletId::new(0), chunk).map_err(StreamError::from_protocol)?;
    }
    if self.emitting.is_empty() && self.eof_encountered {
      self.success(cx);
    }
    Ok(())
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.emitting.is_empty() {
      return self.emit_next(cx);
    }
    let chunks = if self.eof_encountered { Vec::new() } else { self.read_ahead(cx)? };
    if !chunks.is_empty() {
      self.emitting = chunks.into();
      self.emit_next(cx)
    } else {
      if self.eof_encountered {
        self.success(cx);
      }
      Ok(())
    }
  }

  fn close_channel(&mut self) {
    if let Some(channel) = self.channel.take() {
      drop(close_port(channel, |channel| channel.close()));
    }
  }
}

// `preStart` (`IOSources.scala:78-80`): a missing file is `NoSuchFileException`, a directory or an
// unreadable file fails the `require` checks with `IllegalArgumentException`.
fn open_failure(path: &str, error: StreamError) -> StreamError {
  match error.downcast_ref::<PortIoError>().map(PortIoError::kind) {
    | Some(IoErrorKind::IsDirectory) => {
      StreamError::from_error(IllegalArgumentError::requirement_failed(&format!("Path '{path}' is a directory")))
    },
    | Some(IoErrorKind::PermissionDenied) => StreamError::from_error(IllegalArgumentError::requirement_failed(
      &format!("Missing read permission for '{path}'"),
    )),
    | _ => error,
  }
}

struct FileSourceOutHandler {
  state: SharedCore<FileSourceState>,
}

impl OutHandler for FileSourceOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| state.on_pull(cx))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.state.run(|state| {
      let normal = StageContext::cancel_cause_kind(cause.as_ref()).is_normal_cancellation();
      match cause {
        | Some(error) if !normal => {
          state.io_result.try_complete(Err(StreamError::from_error(IoOperationIncompleteError::with_message(
            "Downstream failed before reaching file end",
            state.position,
            error,
          ))));
          cx.complete_stage();
        },
        | _ => state.success(cx),
      }
      Ok(())
    })
  }
}

impl SourceStage for FileSourceStage {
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
    let max_read_ahead =
      effective.get::<InputBufferAttribute>().map_or(DEFAULT_READ_AHEAD, |buffer| buffer.max() as usize);
    let io_result = IoResultFuture::new();
    let state = SharedCore::new(
      FileSourceState {
        chunk_size: self.chunk_size,
        max_read_ahead,
        channel: None,
        position: self.start_position,
        eof_encountered: false,
        emitting: VecDeque::new(),
        io_result: io_result.clone(),
      },
      "FileSource",
    );
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label("fileSource");
    logic.set_attributes(&effective);
    let opener = self.opener.clone();
    let path = self.path.clone();
    let start = state.clone();
    logic.set_pre_start(move |_cx| {
      start.run(|state| match port_call(|| opener.open_read(&path)) {
        | Ok(channel) => {
          state.channel = Some(channel);
          Ok(())
        },
        | Err(error) => {
          let error = open_failure(&path, error);
          state.io_result.try_complete(Ok(IoResult::failed(state.position, error.clone())));
          Err(error)
        },
      })
    });
    let stop = state.clone();
    logic.set_post_stop_fallible(move || {
      stop.run(|state| {
        state.io_result.try_complete(Ok(IoResult::successful(state.position)));
        state.close_channel();
        Ok(())
      })
    });
    logic.set_out_handler(0, Box::new(FileSourceOutHandler { state }));
    Ok((logic, io_result))
  }
}

impl GraphStage for FileSourceStage {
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
