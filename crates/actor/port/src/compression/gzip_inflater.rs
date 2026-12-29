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

//! The port that reads a gzip stream.

use super::InflateError;

/// Reads the payload of one gzip stream in chunks, as `java.util.zip.GZIPInputStream` does for
/// `Decompression.gunzip` (`Decompression.scala:61-76`).
///
/// The reader decides how far it goes. An implementation produces no more than one `read` asks for, so that a
/// payload that expands beyond the limit of the reader costs no memory.
pub trait GzipInflater {
  /// Writes the next bytes of the payload to the start of `buffer` and returns how many there are.
  ///
  /// `buffer` is not empty. Zero means that the stream has ended and that all its checksums matched. A member
  /// that follows another one continues the payload, and any other bytes behind a member are ignored.
  ///
  /// # Errors
  ///
  /// Returns why the stream is not a gzip stream. Bytes that come before the damage are returned first. After
  /// an error there is nothing more to read.
  fn read(&mut self, buffer: &mut [u8]) -> Result<usize, InflateError>;
}
