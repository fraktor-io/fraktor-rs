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

//! `scaladsl.Framing` (`Framing.scala:30-142`).

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::{byte_iterator::ByteOrder, byte_string::ByteString};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  framing::{DelimiterFramingStage, LengthFieldFramingStage, SimpleFramingProtocolEncoderStage},
  graph_ops::{BidiFlow, GraphFlow},
  operators::{FlowStage, MapStage},
  traversal::NotUsed,
};

fn strip_length_header(frame: ByteString) -> ByteString {
  frame.drop(4)
}

/// Reusable byte framing operators, each a `Flow[ByteString, ByteString]`.
pub struct Framing;

impl Framing {
  /// Splits on `delimiter`, failing on frames longer than `maximum_frame_length`
  /// (`Framing.delimiter`).
  ///
  /// # Errors
  ///
  /// Returns an [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError)
  /// when `delimiter` is empty.
  pub fn delimiter(
    delimiter: ByteString,
    maximum_frame_length: i32,
    allow_truncation: bool,
  ) -> Result<Arc<dyn FlowStage<Mat = NotUsed>>, StreamError> {
    Ok(Arc::new(DelimiterFramingStage::new(delimiter, maximum_frame_length, allow_truncation)?))
  }

  /// Splits on a length field of `field_length` bytes at `field_offset` (`Framing.lengthField`).
  ///
  /// # Errors
  ///
  /// Returns an [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError)
  /// unless `field_length` is 1, 2, 3 or 4.
  pub fn length_field(
    field_length: usize,
    field_offset: usize,
    maximum_frame_length: i32,
    byte_order: ByteOrder,
  ) -> Result<Arc<dyn FlowStage<Mat = NotUsed>>, StreamError> {
    Ok(Arc::new(LengthFieldFramingStage::new(field_length, field_offset, maximum_frame_length, byte_order)?))
  }

  /// As [`Self::length_field`], with the frame size computed by `compute_frame_size`.
  ///
  /// # Errors
  ///
  /// Returns an [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError)
  /// unless `field_length` is 1, 2, 3 or 4.
  pub fn length_field_with_compute_frame_size(
    field_length: usize,
    field_offset: usize,
    maximum_frame_length: i32,
    byte_order: ByteOrder,
    compute_frame_size: impl Fn(&[u8], i32) -> i32 + Send + Sync + 'static,
  ) -> Result<Arc<dyn FlowStage<Mat = NotUsed>>, StreamError> {
    Ok(Arc::new(LengthFieldFramingStage::with_compute_frame_size(
      field_length,
      field_offset,
      maximum_frame_length,
      byte_order,
      compute_frame_size,
    )?))
  }

  /// Prefixes each message with a 4-byte big-endian length (`simpleFramingProtocolEncoder`).
  #[must_use]
  pub fn simple_framing_protocol_encoder(maximum_message_length: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Arc::new(SimpleFramingProtocolEncoderStage::new(i64::from(maximum_message_length)))
  }

  /// Decodes messages framed by the encoder: `lengthField(4, 0, max + 4, BIG_ENDIAN)` then
  /// `map(_.drop(4))` (`simpleFramingProtocolDecoder`).
  #[must_use]
  pub fn simple_framing_protocol_decoder(maximum_message_length: i32) -> Vec<Arc<dyn FlowStage<Mat = NotUsed>>> {
    vec![Arc::new(Self::decoding_length_field(maximum_message_length)), Arc::new(MapStage::new(strip_length_header))]
  }

  /// Encodes outgoing messages and decodes the incoming length-prefixed byte stream.
  #[must_use]
  pub fn simple_framing_protocol(
    maximum_message_length: i32,
  ) -> BidiFlow<ByteString, ByteString, ByteString, ByteString, NotUsed> {
    let encoder = GraphFlow::from_flow_stage(SimpleFramingProtocolEncoderStage::new(i64::from(maximum_message_length)));
    let decoder = GraphFlow::from_flow_stage(Self::decoding_length_field(maximum_message_length))
      .via(GraphFlow::from_fn(strip_length_header));
    BidiFlow::from_flows(encoder, decoder)
  }

  fn decoding_length_field(maximum_message_length: i32) -> LengthFieldFramingStage {
    LengthFieldFramingStage::new(4, 0, maximum_message_length.saturating_add(4), ByteOrder::BigEndian)
      .expect("a length field of 4 bytes is valid")
  }
}
