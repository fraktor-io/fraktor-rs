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

//! The outcome of one zstd streaming decompression call (`decompressByteBufferStream`).

/// How far one zstd decompression call got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZstdDecompressProgress {
  /// Bytes of the input the call consumed.
  pub consumed: usize,
  /// Bytes the call wrote to the output buffer.
  pub produced: usize,
  /// `true` when a frame was completed and fully flushed (the call returned 0).
  pub frame_complete: bool,
}
