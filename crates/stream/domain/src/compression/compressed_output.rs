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

//! What the compressor stage does with the output of one element (`CompressionUtils.scala:39-48`,
//! `io_compression.qnt` `encPushData` and `encPushEmpty`).

/// The reaction of the compressor stage to a compressed element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressedOutput {
  /// The compressor returned bytes: push them.
  Push,
  /// The compressor buffered everything: pull the next element.
  Pull,
}

impl CompressedOutput {
  /// Decides on an output of `length` bytes.
  #[must_use]
  pub const fn of(length: usize) -> Self {
    if length > 0 {
      Self::Push
    } else {
      Self::Pull
    }
  }
}
