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

//! `Compressor` (`Compressor.scala:24-54`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

use crate::kernel::error::StreamError;

/// A stateful object representing ongoing compression.
pub trait Compressor: Send {
  /// Compresses `input`; the compressor may buffer output (`compress`).
  ///
  /// # Errors
  /// Returns the codec failure.
  fn compress(&mut self, input: &ByteString) -> Result<ByteString, StreamError>;

  /// Returns the buffered compressed data (`flush`).
  ///
  /// # Errors
  /// Returns the codec failure.
  fn flush(&mut self) -> Result<ByteString, StreamError>;

  /// Ends the compressed stream and returns the remaining data (`finish`); the compressor cannot
  /// be used afterwards.
  ///
  /// # Errors
  /// Returns the codec failure.
  fn finish(&mut self) -> Result<ByteString, StreamError>;

  /// `compress` and then `flush` (`compressAndFlush`).
  ///
  /// # Errors
  /// Returns the codec failure.
  fn compress_and_flush(&mut self, input: &ByteString) -> Result<ByteString, StreamError>;

  /// `compress` and then `finish` (`compressAndFinish`).
  ///
  /// # Errors
  /// Returns the codec failure.
  fn compress_and_finish(&mut self, input: &ByteString) -> Result<ByteString, StreamError>;

  /// Releases the native resources (`close`).
  fn close(&mut self);
}
