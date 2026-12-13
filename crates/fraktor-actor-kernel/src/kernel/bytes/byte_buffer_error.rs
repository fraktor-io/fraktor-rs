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

//! Bounds failures reported by a byte buffer.

use core::{error::Error, fmt};

/// A read or write that exceeds the bytes remaining before the buffer limit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ByteBufferError {
  /// A write needs more bytes than the buffer can hold before its limit.
  Overflow,
  /// A read needs more bytes than remain before the buffer limit.
  Underflow,
}

impl fmt::Display for ByteBufferError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(match self {
      | Self::Overflow => "byte buffer overflow",
      | Self::Underflow => "byte buffer underflow",
    })
  }
}

impl Error for ByteBufferError {}
