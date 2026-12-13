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

//! `FileOutputStage` (`impl/io/FileOutputStage.scala:40-128`).

use alloc::{boxed::Box, string::String, vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_port::{FileChannelOpenerPort, FileChannelPort, FileWriteOptions};

use crate::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  io::{close_port, port_call, IoOperationIncompleteError, IoResult, IoResultFuture},
  operators::{SharedCore, SinkStage},
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
  sync::Arc,
};

/// Writes every element to a file opened through a [`FileChannelOpenerPort`].
pub struct FileSinkStage {
  opener: Arc<dyn FileChannelOpenerPort>,
  path: String,
  options: FileWriteOptions,
  start_position: u64,
  io_result: IoResultFuture,
  attributes: Attributes,
}

impl FileSinkStage {
  /// The sink writing `path` opened with `options`, from `start_position`.
  #[must_use]
  pub fn new(
    opener: Arc<dyn FileChannelOpenerPort>,
    path: impl Into<String>,
    options: FileWriteOptions,
    start_position: u64,
  ) -> Self {
    Self {
      opener,
      path: path.into(),
      options,
      start_position,
      io_result: IoResultFuture::new(),
      attributes: Attributes::name("fileSink"),
    }
  }

  /// Adds `attributes`.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// The materialized value: the bytes written, or the failure wrapped in
  /// [`IoOperationIncompleteError`].
  #[must_use]
  pub fn io_result(&self) -> IoResultFuture {
    self.io_result.clone()
  }
}

struct FileSinkState {
  channel: Option<Box<dyn FileChannelPort>>,
  bytes_written: u64,
  io_result: IoResultFuture,
}

impl FileSinkState {
  // `closeFile` (`FileOutputStage.scala:113-125`).
  fn close_file(&mut self, failed: Option<StreamError>) {
    let closed = self.channel.take().map_or(Ok(()), |channel| close_port(channel, |channel| channel.close()));
    match (closed, failed) {
      | (Ok(()), Some(error)) | (Err(_), Some(error)) => {
        self.io_result.try_complete(Err(error));
      },
      | (Ok(()), None) => {
        self.io_result.try_complete(Ok(IoResult::successful(self.bytes_written)));
      },
      | (Err(close_error), None) => {
        self.io_result.try_complete(Err(close_error));
      },
    }
  }

  fn incomplete(&self, cause: StreamError) -> StreamError {
    StreamError::from_error(IoOperationIncompleteError::new(self.bytes_written, cause))
  }

  fn fail(&mut self, cx: &mut StageContext<'_>, cause: StreamError) {
    let failure = self.incomplete(cause.clone());
    self.close_file(Some(failure));
    cx.fail_stage(cause);
  }
}

struct FileSinkInHandler {
  state: SharedCore<FileSinkState>,
}

impl InHandler for FileSinkInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let next = cx.grab::<ByteString>(InletId::new(0))?;
    self.state.run(|state| {
      let written = match state.channel.as_mut() {
        | Some(channel) => port_call(|| channel.write_all(&next.to_vec())),
        | None => Ok(()),
      };
      match written {
        | Ok(()) => {
          state.bytes_written += next.len() as u64;
          cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
        },
        | Err(error) => {
          state.fail(cx, error);
          Ok(())
        },
      }
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.state.run(|state| {
      state.fail(cx, error);
      Ok(())
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| {
      state.close_file(None);
      cx.complete_stage();
      Ok(())
    })
  }
}

impl SinkStage for FileSinkStage {
  fn create_logic(self: Box<Self>, in_conn: usize, inherited: &Attributes) -> StageLogic {
    let effective = inherited.and(&self.attributes);
    let state =
      SharedCore::new(FileSinkState { channel: None, bytes_written: 0, io_result: self.io_result.clone() }, "FileSink");
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label("fileSink");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    let opener = self.opener;
    let path = self.path;
    let options = self.options;
    let start_position = self.start_position;
    let start = state.clone();
    logic.set_pre_start(move |cx| {
      start.run(|state| match port_call(|| opener.open_write(&path, options, start_position)) {
        | Ok(channel) => {
          state.channel = Some(channel);
          cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
        },
        | Err(error) => {
          state.fail(cx, error);
          Ok(())
        },
      })
    });
    let stop = state.clone();
    logic.set_post_stop_fallible(move || {
      stop.run(|state| {
        if !state.io_result.is_completed() {
          let failure =
            StreamError::from_error(AbruptTerminationError::new("Processor actor terminated abruptly (FileSink)"));
          state.close_file(Some(failure.clone()));
          state.io_result.try_complete(Err(failure));
        }
        Ok(())
      })
    });
    logic.set_in_handler(0, Box::new(FileSinkInHandler { state }));
    logic
  }
}
