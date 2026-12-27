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

//! `Framing.lengthField` (`Framing.scala:363-468`).

use alloc::{boxed::Box, format, vec};

use fraktor_actor_kernel::kernel::bytes::{byte_iterator::ByteOrder, byte_string::ByteString};
use fraktor_stream_kernel_domain::framing::LengthFieldDecision;

use super::FramingError;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::IllegalArgumentError,
  operators::{FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

type BoxedComputeFrameSize = Box<dyn Fn(&[u8], i32) -> i32 + Send + Sync>;
type ComputeFrameSize = Arc<dyn Fn(&[u8], i32) -> i32 + Send + Sync>;

/// Splits a byte stream into frames whose size is read from a length field in each header.
#[derive(Clone)]
pub struct LengthFieldFramingStage {
  field_length: usize,
  field_offset: usize,
  maximum_frame_length: i32,
  byte_order: ByteOrder,
  compute_frame_size: Option<ComputeFrameSize>,
  attributes: Attributes,
}

impl LengthFieldFramingStage {
  /// Frames whose payload length is the `field_length`-byte field at `field_offset`, in
  /// `byte_order`; a frame is the header and the payload (`Framing.lengthField`).
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`] unless `field_length` is 1, 2, 3 or 4 (`Framing.scala:73`).
  pub fn new(
    field_length: usize,
    field_offset: usize,
    maximum_frame_length: i32,
    byte_order: ByteOrder,
  ) -> Result<Self, StreamError> {
    if !(1..=4).contains(&field_length) {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(
        "Length field length must be 1, 2, 3 or 4.",
      )));
    }
    Ok(Self {
      field_length,
      field_offset,
      maximum_frame_length,
      byte_order,
      compute_frame_size: None,
      attributes: Attributes::name("lengthFieldFraming"),
    })
  }

  /// As [`Self::new`], with the frame size computed from the bytes before the length field and the
  /// decoded length; negative lengths are then not rejected (`Framing.scala:101-112`, #27884).
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`] unless `field_length` is 1, 2, 3 or 4 (`Framing.scala:104`).
  pub fn with_compute_frame_size(
    field_length: usize,
    field_offset: usize,
    maximum_frame_length: i32,
    byte_order: ByteOrder,
    compute_frame_size: impl Fn(&[u8], i32) -> i32 + Send + Sync + 'static,
  ) -> Result<Self, StreamError> {
    let mut stage = Self::new(field_length, field_offset, maximum_frame_length, byte_order)?;
    let boxed: BoxedComputeFrameSize = Box::new(compute_frame_size);
    stage.compute_frame_size = Some(Arc::from(boxed));
    Ok(stage)
  }
}

struct LengthFieldState {
  field_length: usize,
  field_offset: usize,
  minimum_chunk_size: usize,
  maximum_frame_length: i32,
  byte_order: ByteOrder,
  compute_frame_size: Option<ComputeFrameSize>,
  buffer: ByteString,
  frame_size: i64,
}

impl LengthFieldState {
  // `bigEndianDecoder` and `littleEndianDecoder` (`Framing.scala:144-166`): the field read as an
  // unsigned value of `field_length` bytes, seen as a 32-bit `Int`.
  fn decode_length(&self) -> i32 {
    let mut decoded: u32 = 0;
    for index in 0..self.field_length {
      let byte = u32::from(self.buffer.get(self.field_offset + index).unwrap_or_default());
      decoded = match self.byte_order {
        | ByteOrder::BigEndian => (decoded << 8) | byte,
        | ByteOrder::LittleEndian => decoded | (byte << (8 * index)),
      };
    }
    i32::from_ne_bytes(decoded.to_ne_bytes())
  }

  fn push_frame(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let size = usize::try_from(self.frame_size).unwrap_or(usize::MAX);
    let frame = self.buffer.take(size).compact();
    self.buffer = self.buffer.drop(size);
    self.frame_size = i64::from(i32::MAX);
    cx.push(OutletId::new(0), frame).map_err(StreamError::from_protocol)?;
    if self.buffer.is_empty() && cx.is_closed_in(InletId::new(0)) {
      cx.complete_stage();
    }
    Ok(())
  }

  fn try_push_frame(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let buffered = self.buffer.len();
    let buffered_i64 = i64::try_from(buffered).unwrap_or(i64::MAX);
    if buffered_i64 >= self.frame_size {
      return self.push_frame(cx);
    }
    if buffered < self.minimum_chunk_size {
      return Self::try_pull(cx);
    }
    let parsed_length = self.decode_length();
    let minimum = i32::try_from(self.minimum_chunk_size).unwrap_or(i32::MAX);
    let frame_size = match self.compute_frame_size.as_ref() {
      | Some(compute) => compute(&self.buffer.take(self.field_offset).to_vec(), parsed_length),
      | None => parsed_length.wrapping_add(minimum),
    };
    self.frame_size = i64::from(frame_size);
    let computed = self.compute_frame_size.is_some();
    match LengthFieldDecision::decide(parsed_length, frame_size, minimum, self.maximum_frame_length, computed) {
      | LengthFieldDecision::FrameTooLarge => {
        cx.fail_stage(StreamError::from_error(FramingError::new(format!(
          "Maximum allowed frame size is {} but decoded frame header reported size {frame_size}",
          self.maximum_frame_length
        ))));
        Ok(())
      },
      | LengthFieldDecision::NegativeLength => {
        cx.fail_stage(StreamError::from_error(FramingError::new(format!(
          "Decoded frame header reported negative size {parsed_length}"
        ))));
        Ok(())
      },
      | LengthFieldDecision::BelowMinimumChunk => {
        cx.fail_stage(StreamError::from_error(FramingError::new(format!(
          "Computed frame size {frame_size} is less than minimum chunk size {minimum}"
        ))));
        Ok(())
      },
      | LengthFieldDecision::Accept if buffered_i64 >= self.frame_size => self.push_frame(cx),
      | LengthFieldDecision::Accept => Self::try_pull(cx),
    }
  }

  fn try_pull(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_closed_in(InletId::new(0)) {
      cx.fail_stage(StreamError::from_error(FramingError::new(
        "Stream finished but there was a truncated final frame in the buffer",
      )));
      Ok(())
    } else {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
    }
  }
}

struct LengthFieldInHandler {
  state: SharedCore<LengthFieldState>,
}

impl InHandler for LengthFieldInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk = cx.grab::<ByteString>(InletId::new(0))?;
    self.state.run(|state| {
      state.buffer = state.buffer.concat(&chunk);
      state.try_push_frame(cx)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| {
      if state.buffer.is_empty() {
        cx.complete_stage();
        Ok(())
      } else if cx.is_available_out(OutletId::new(0)) {
        state.try_push_frame(cx)
      } else {
        Ok(())
      }
    })
  }
}

struct LengthFieldOutHandler {
  state: SharedCore<LengthFieldState>,
}

impl OutHandler for LengthFieldOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| state.try_push_frame(cx))
  }
}

impl TypedFlowStage for LengthFieldFramingStage {
  type In = ByteString;
  type Out = ByteString;
}

impl FlowStage for LengthFieldFramingStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let state = SharedCore::new(
      LengthFieldState {
        field_length: self.field_length,
        field_offset: self.field_offset,
        minimum_chunk_size: self.field_offset + self.field_length,
        maximum_frame_length: self.maximum_frame_length,
        byte_order: self.byte_order,
        compute_frame_size: self.compute_frame_size.clone(),
        buffer: ByteString::empty(),
        frame_size: i64::from(i32::MAX),
      },
      "LengthFieldFraming",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("LengthFieldFramingStage");
    logic.set_attributes(&effective);
    logic.set_in_handler(0, Box::new(LengthFieldInHandler { state: state.clone() }));
    logic.set_out_handler(0, Box::new(LengthFieldOutHandler { state }));
    Ok((logic, NotUsed))
  }
}
