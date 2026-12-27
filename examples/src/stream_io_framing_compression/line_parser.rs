// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Lines from a byte stream (`RecipeParseLines.scala:28-46`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::Framing;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  error::StreamError,
  traversal::NotUsed,
};

use super::ByteText;
use crate::stream_io_support::ByteOperator;

/// Splits a byte stream into lines, however the bytes are chunked.
pub struct LineParser;

impl LineParser {
  /// The chunks of the recipe. Their borders fall inside lines and inside a delimiter.
  #[must_use]
  pub fn raw_data() -> Source<ByteString> {
    let chunks = ["Hello World", "\r", "!\r", "\nHello Pekko!\r\nHello Streams!", "\r\n\r\n"];
    Source::from_vec(chunks.map(ByteString::from_string).to_vec())
  }

  /// Emits each line without its `delimiter`. The last line may lack the delimiter.
  ///
  /// The stream fails with a `FramingError` when a line is longer than `maximum_frame_length` bytes.
  ///
  /// # Errors
  ///
  /// Returns a [`StreamError`] when `delimiter` is empty.
  pub fn lines(delimiter: &str, maximum_frame_length: i32) -> Result<Flow<ByteString, String, NotUsed>, StreamError> {
    let framing = Framing::delimiter(ByteString::from_string(delimiter), maximum_frame_length, true)?;
    Ok(ByteOperator::flow(framing).via(ByteText::decode()))
  }
}
