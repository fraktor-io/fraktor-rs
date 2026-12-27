// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A gzip file of lines, written and read by streams (`StreamFileDocSpec.scala:58-80`).

use std::path::PathBuf;

use fraktor_stream::dsl::FileIO;
use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Source},
  error::StreamError,
  io::IoResultFuture,
  traversal::Keep,
};

use super::{ByteText, CompressionFlows, LineParser};

const MAXIMUM_LINE_LENGTH: i32 = 256;

/// The path of a gzip file whose lines end with a line feed.
pub struct LineFile {
  path: PathBuf,
}

impl LineFile {
  /// Names the file. Nothing is opened before a stream runs.
  #[must_use]
  pub const fn new(path: PathBuf) -> Self {
    Self { path }
  }

  /// Compresses `lines` into the file and materializes the result of the writes (`FileIO.toPath`).
  ///
  /// # Errors
  ///
  /// Returns a [`StreamError`] when the path is not valid UTF-8.
  pub fn write(&self, lines: Vec<String>) -> Result<RunnableGraph<IoResultFuture>, StreamError> {
    let sink = FileIO::to_path(&self.path).map_err(StreamError::from_error)?.into_sink();
    let bytes = Source::from_vec(lines).via(ByteText::encode()).via(CompressionFlows::gzip());
    Ok(bytes.to_mat(sink, Keep::right))
  }

  /// Emits the lines of the file and materializes the result of the reads (`FileIO.fromPath`).
  ///
  /// # Errors
  ///
  /// Returns a [`StreamError`] when the path is not valid UTF-8.
  pub fn read(&self) -> Result<Source<String, IoResultFuture>, StreamError> {
    let bytes = FileIO::from_path(&self.path)?.into_source();
    Ok(bytes.via(CompressionFlows::gunzip()).via(LineParser::lines("\n", MAXIMUM_LINE_LENGTH)?))
  }
}
