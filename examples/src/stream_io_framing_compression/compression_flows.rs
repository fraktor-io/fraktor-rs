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

//! Compression and decompression (`RecipeDecompress.scala:26-38`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::Compression;
use fraktor_stream_kernel::kernel::{dsl::Flow, traversal::NotUsed};

use crate::stream_io_support::ByteOperator;

/// The gzip and deflate operators as typed flows with the default settings.
pub struct CompressionFlows;

impl CompressionFlows {
  /// `Compression.gzip`.
  #[must_use]
  pub fn gzip() -> Flow<ByteString, ByteString, NotUsed> {
    ByteOperator::flow(Compression::gzip())
  }

  /// `Compression.gzipDecompress()`. The stream fails when its input is not gzip data.
  #[must_use]
  pub fn gunzip() -> Flow<ByteString, ByteString, NotUsed> {
    ByteOperator::flow(Compression::gzip_decompress(Compression::MAX_BYTES_PER_CHUNK_DEFAULT))
  }

  /// `Compression.deflate`.
  #[must_use]
  pub fn deflate() -> Flow<ByteString, ByteString, NotUsed> {
    ByteOperator::flow(Compression::deflate())
  }

  /// `Compression.inflate()`. The stream fails when its input is not zlib data.
  #[must_use]
  pub fn inflate() -> Flow<ByteString, ByteString, NotUsed> {
    ByteOperator::flow(Compression::inflate(Compression::MAX_BYTES_PER_CHUNK_DEFAULT))
  }
}
