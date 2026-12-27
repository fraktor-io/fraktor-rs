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

//! `scaladsl.StreamConverters` (`StreamConverters.scala`): `std::io` streams as stream ends.

use std::{
  io::{self, Read, Write},
  time::Duration,
};

use fraktor_stream_adaptor_std::{StdBlockingByteSink, StdBlockingByteSource};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  io::{InputStreamSourceStage, OutputStreamSinkStage},
};
use fraktor_stream_port::{BlockingByteSinkPort, BlockingByteSourcePort};

use crate::dsl::{InputStreamSink, OutputStreamSource};

const DEFAULT_CHUNK_SIZE: usize = 8192;
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// Factories that bridge blocking `std::io` streams and streams of bytes.
pub struct StreamConverters;

fn read_in_default_chunks<R: Read + Send + 'static>(
  factory: impl Fn() -> io::Result<R> + Send + Sync + 'static,
) -> InputStreamSourceStage {
  StreamConverters::from_input_stream_with(factory, DEFAULT_CHUNK_SIZE).expect("the default chunk size is positive")
}

impl StreamConverters {
  /// Reads the stream `factory` opens, in chunks of 8192 bytes (`fromInputStream(in)`).
  #[must_use]
  pub fn from_input_stream<R: Read + Send + 'static>(
    factory: impl Fn() -> io::Result<R> + Send + Sync + 'static,
  ) -> InputStreamSourceStage {
    read_in_default_chunks(factory)
  }

  /// Reads the stream `factory` opens, in chunks of `chunk_size` bytes (`fromInputStream(in,
  /// chunkSize)`).
  ///
  /// # Errors
  ///
  /// Returns an [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError)
  /// when `chunk_size` is zero.
  pub fn from_input_stream_with<R: Read + Send + 'static>(
    factory: impl Fn() -> io::Result<R> + Send + Sync + 'static,
    chunk_size: usize,
  ) -> Result<InputStreamSourceStage, StreamError> {
    InputStreamSourceStage::new(
      move || {
        factory()
          .map(|reader| Box::new(StdBlockingByteSource::new(reader)) as Box<dyn BlockingByteSourcePort>)
          .map_err(StreamError::from_error)
      },
      chunk_size,
    )
  }

  /// A source whose materialized [`OutputStream`](crate::dsl::OutputStream) feeds written bytes
  /// downstream (`asOutputStream()`). A write can block up to 5 seconds waiting for buffer space
  /// and stage acceptance.
  #[must_use]
  pub fn as_output_stream() -> OutputStreamSource {
    Self::as_output_stream_with(DEFAULT_WRITE_TIMEOUT)
  }

  /// A source whose materialized [`OutputStream`](crate::dsl::OutputStream) feeds written bytes
  /// downstream (`asOutputStream(writeTimeout)`). A write can block up to `write_timeout` waiting
  /// for buffer space and stage acceptance.
  /// If the deadline exceeds the range of the system clock, the write waits without a timeout.
  #[must_use]
  pub fn as_output_stream_with(write_timeout: Duration) -> OutputStreamSource {
    OutputStreamSource::new(write_timeout)
  }

  /// Writes to the stream `factory` opens (`fromOutputStream(out, autoFlush)`).
  #[must_use]
  pub fn from_output_stream<W: Write + Send + 'static>(
    factory: impl Fn() -> io::Result<W> + Send + Sync + 'static,
    auto_flush: bool,
  ) -> OutputStreamSinkStage {
    OutputStreamSinkStage::new(
      move || {
        factory()
          .map(|writer| Box::new(StdBlockingByteSink::new(writer)) as Box<dyn BlockingByteSinkPort>)
          .map_err(StreamError::from_error)
      },
      auto_flush,
    )
  }

  /// A sink whose materialized [`InputStream`](crate::dsl::InputStream) reads the bytes it receives
  /// (`asInputStream()`). A read can wait up to 5 seconds for stage initialization and then
  /// up to another 5 seconds for data.
  #[must_use]
  pub fn as_input_stream() -> InputStreamSink {
    Self::as_input_stream_with(DEFAULT_READ_TIMEOUT)
  }

  /// A sink whose materialized [`InputStream`](crate::dsl::InputStream) reads the bytes it receives
  /// (`asInputStream(readTimeout)`). A read can wait up to `read_timeout` for stage initialization
  /// and then up to another `read_timeout` for data.
  /// If the deadline exceeds the range of the system clock, the read waits without a timeout.
  #[must_use]
  pub fn as_input_stream_with(read_timeout: Duration) -> InputStreamSink {
    InputStreamSink::new(read_timeout)
  }
}
