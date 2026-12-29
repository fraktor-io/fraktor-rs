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

//! Count of the readers at the oldest element (`ResizableMultiReaderRingBuffer.scala:51-53,89-92,145-165`).

/// How many readers of a `ResizableMultiReaderRingBuffer` are at `read_ix`, the oldest element.
///
/// Only the last reader that leaves `read_ix` can free elements, so the buffer looks at every cursor
/// only then. A scan at each step of each reader would make the broadcast of one element to N equally
/// paced readers O(N^2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadersAtReadIx {
  /// No scan has counted the readers yet.
  Unknown,
  /// This many readers are at `read_ix`.
  Known(usize),
}

impl ReadersAtReadIx {
  /// Counts a reader that joins at `read_ix` (`ResizableMultiReaderRingBuffer.scala:89-92`).
  ///
  /// An unknown count stays unknown. So does one that `usize` cannot hold, and the next reader that
  /// leaves makes the buffer scan.
  #[must_use]
  pub const fn join(self) -> Self {
    match self {
      | Self::Known(readers) if readers < usize::MAX => Self::Known(readers + 1),
      | Self::Known(_) | Self::Unknown => Self::Unknown,
    }
  }

  /// Takes out a reader that leaves `read_ix` (`ResizableMultiReaderRingBuffer.scala:145-146`).
  ///
  /// Returns the new count while another reader is still there, so that `read_ix` stays. `None` means
  /// that the buffer has to scan every cursor for the new `read_ix`.
  #[must_use]
  pub const fn leave(self) -> Option<Self> {
    match self {
      | Self::Known(readers) if readers > 1 => Some(Self::Known(readers - 1)),
      | Self::Known(_) | Self::Unknown => None,
    }
  }
}
