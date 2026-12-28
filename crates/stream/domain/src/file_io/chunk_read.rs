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

//! One positional read of a file source (`IOSources.scala:111-128`).

/// The outcome of reading up to `chunk_size` bytes from the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkRead {
  /// Bytes the read returned; zero or negative at the end of the file.
  pub read_bytes: i32,
  /// Bytes the read asked for (`chunkSize`, greater than zero).
  pub chunk_size: i32,
}

impl ChunkRead {
  /// Records a read of `read_bytes` for a chunk of `chunk_size`.
  #[must_use]
  pub const fn new(read_bytes: i32, chunk_size: i32) -> Self {
    Self { read_bytes, chunk_size }
  }

  /// Returns `true` when the read yields a chunk to emit (`IOSources.scala:117`).
  #[must_use]
  pub const fn has_data(self) -> bool {
    self.read_bytes > 0
  }

  /// Returns `true` when the file has no more bytes after this read: a read of zero or fewer bytes,
  /// or a read shorter than the chunk (`IOSources.scala:117-128`).
  #[must_use]
  pub const fn is_end_of_file(self) -> bool {
    self.read_bytes <= 0 || self.read_bytes < self.chunk_size
  }
}
