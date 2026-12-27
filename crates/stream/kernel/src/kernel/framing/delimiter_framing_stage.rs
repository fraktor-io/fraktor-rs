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

//! `Framing.delimiter` (`Framing.scala:209-361`).

use alloc::{boxed::Box, collections::VecDeque, format, vec, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::framing::FrameLengthLimit;

use super::FramingError;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::IllegalArgumentError,
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const INDEX_CAPACITY: usize = 256;

/// Splits a byte stream into frames ended by a delimiter.
pub struct DelimiterFramingStage {
  delimiter: ByteString,
  limit: FrameLengthLimit,
  allow_truncation: bool,
  attributes: Attributes,
}

impl DelimiterFramingStage {
  /// Frames ended by `delimiter`, at most `maximum_frame_length` bytes each; with
  /// `allow_truncation` the bytes after the last delimiter are emitted as a final frame.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`] when `delimiter` is empty. The original fails when it reads
  /// the first byte of the delimiter (`Framing.scala:224`).
  pub fn new(delimiter: ByteString, maximum_frame_length: i32, allow_truncation: bool) -> Result<Self, StreamError> {
    if delimiter.is_empty() {
      return Err(StreamError::from_error(IllegalArgumentError::new("delimiter must not be empty")));
    }
    Ok(Self {
      delimiter,
      limit: FrameLengthLimit::new(maximum_frame_length),
      allow_truncation,
      attributes: Attributes::name("delimiterFraming"),
    })
  }
}

struct DelimiterFramingState {
  delimiter: ByteString,
  first_delimiter_byte: u8,
  limit: FrameLengthLimit,
  allow_truncation: bool,
  buffer: ByteString,
  next_possible_match: usize,
  indices: Vec<(usize, usize)>,
  emitting: VecDeque<ByteString>,
}

fn to_i32(value: usize) -> i32 {
  i32::try_from(value).unwrap_or(i32::MAX)
}

impl DelimiterFramingState {
  fn previous_end(&self) -> usize {
    self.indices.last().map_or(0, |(_, end)| end + self.delimiter.len())
  }

  fn too_long(&self, run: usize) -> FramingError {
    FramingError::new(format!(
      "Read {run} bytes which is more than {} without seeing a line terminator",
      self.limit.maximum
    ))
  }

  fn search_indices(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    loop {
      let from = self.next_possible_match;
      let possible = self.buffer.drop(from).index_of(self.first_delimiter_byte).map(|index| index + from);
      let previous = self.previous_end();
      match possible {
        | Some(position) if self.limit.is_exceeded_by(to_i32(position - previous)) => {
          cx.fail_stage(StreamError::from_error(self.too_long(position - previous)));
          return Ok(());
        },
        | None => {
          let run = self.buffer.len() - previous;
          if self.limit.is_exceeded_by(to_i32(run)) {
            cx.fail_stage(StreamError::from_error(self.too_long(run)));
            return Ok(());
          }
          self.next_possible_match = self.buffer.len();
          return self.do_parse(cx);
        },
        | Some(position) if position + self.delimiter.len() > self.buffer.len() => {
          self.next_possible_match = position;
          return self.do_parse(cx);
        },
        | Some(position) if self.buffer.slice(position, position + self.delimiter.len()) == self.delimiter => {
          self.indices.push((previous, position));
          self.next_possible_match = position + self.delimiter.len();
          if self.next_possible_match == self.buffer.len() || self.indices.len() == INDEX_CAPACITY {
            return self.do_parse(cx);
          }
        },
        // The original steps one byte past `nextPossibleMatch` (`Framing.scala:302-305`); no
        // delimiter byte lies before `position`, so stepping past `position` finds the same frames.
        | Some(position) => self.next_possible_match = position + 1,
      }
    }
  }

  fn do_parse(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.indices.len() {
      | 0 => self.try_pull(cx),
      | 1 => {
        let (start, end) = self.indices[0];
        let frame = self.buffer.slice(start, end).compact();
        cx.push(OutletId::new(0), frame).map_err(StreamError::from_protocol)?;
        self.reset();
        if cx.is_closed_in(InletId::new(0)) && self.buffer.is_empty() {
          cx.complete_stage();
        }
        Ok(())
      },
      | _ => {
        self.emitting = self.indices.iter().map(|(start, end)| self.buffer.slice(*start, *end).compact()).collect();
        if cx.is_available_out(OutletId::new(0)) {
          self.emit_next(cx)?;
        }
        Ok(())
      },
    }
  }

  // The `emitMultiple` of the original: frames go out one per pull, and the buffer is reset only
  // after the last one, so an upstream finish meanwhile waits (`Framing.scala:318-323`).
  fn emit_next(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(frame) = self.emitting.pop_front() {
      cx.push(OutletId::new(0), frame).map_err(StreamError::from_protocol)?;
    }
    if self.emitting.is_empty() {
      self.reset();
      if cx.is_closed_in(InletId::new(0)) && self.buffer.is_empty() {
        cx.complete_stage();
      }
    }
    Ok(())
  }

  fn reset(&mut self) {
    let previous = self.previous_end();
    self.buffer = self.buffer.drop(previous).compact();
    self.indices.clear();
    self.next_possible_match = 0;
  }

  fn try_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_closed_in(InletId::new(0)) {
      if self.allow_truncation {
        let frame = self.buffer.clone();
        cx.push(OutletId::new(0), frame).map_err(StreamError::from_protocol)?;
        cx.complete_stage();
      } else {
        cx.fail_stage(StreamError::from_error(FramingError::new(
          "Stream finished but there was a truncated final frame in the buffer",
        )));
      }
      Ok(())
    } else {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
    }
  }
}

struct DelimiterInHandler {
  state: SharedCore<DelimiterFramingState>,
}

impl InHandler for DelimiterInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk = cx.grab::<ByteString>(InletId::new(0))?;
    self.state.run(|state| {
      state.buffer = state.buffer.concat(&chunk);
      state.search_indices(cx)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| {
      if state.buffer.is_empty() {
        cx.complete_stage();
        Ok(())
      } else if cx.is_available_out(OutletId::new(0)) {
        state.search_indices(cx)
      } else {
        Ok(())
      }
    })
  }
}

struct DelimiterOutHandler {
  state: SharedCore<DelimiterFramingState>,
}

impl OutHandler for DelimiterOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| if state.emitting.is_empty() { state.search_indices(cx) } else { state.emit_next(cx) })
  }
}

impl FlowStage for DelimiterFramingStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let first_delimiter_byte = self.delimiter.head().unwrap_or_default();
    let state = SharedCore::new(
      DelimiterFramingState {
        delimiter: self.delimiter.clone(),
        first_delimiter_byte,
        limit: self.limit,
        allow_truncation: self.allow_truncation,
        buffer: ByteString::empty(),
        next_possible_match: 0,
        indices: Vec::with_capacity(INDEX_CAPACITY),
        emitting: VecDeque::new(),
      },
      "DelimiterFraming",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("DelimiterFraming");
    logic.set_attributes(&effective);
    logic.set_in_handler(0, Box::new(DelimiterInHandler { state: state.clone() }));
    logic.set_out_handler(0, Box::new(DelimiterOutHandler { state }));
    Ok((logic, NotUsed))
  }
}
