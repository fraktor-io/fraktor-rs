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

//! Why a gzip stream could not be read.

use core::{error::Error, fmt};

/// The damage of a gzip stream, where Pekko's `Decompression.gunzip` lets the `java.io.IOException` of
/// `java.util.zip.GZIPInputStream` through.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InflateError {
  /// The magic number is not the one of gzip.
  NotGzip,
  /// The compression method is not deflate.
  UnsupportedMethod,
  /// The checksum of the header does not match.
  CorruptHeader,
  /// The deflate data are not valid.
  CorruptData,
  /// The checksum or the length of the payload does not match.
  CorruptTrailer,
  /// The stream ends too early.
  Truncated,
}

impl fmt::Display for InflateError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(match self {
      | Self::NotGzip => "Not in GZIP format",
      | Self::UnsupportedMethod => "Unsupported compression method",
      | Self::CorruptHeader => "Corrupt GZIP header",
      | Self::CorruptData => "Corrupt GZIP data",
      | Self::CorruptTrailer => "Corrupt GZIP trailer",
      | Self::Truncated => "Unexpected end of GZIP stream",
    })
  }
}

impl Error for InflateError {}
