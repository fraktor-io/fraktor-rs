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

//! Scan for the oldest readers (`ResizableMultiReaderRingBuffer.scala:150-160`).

use super::ReadersAtReadIx;

/// The oldest position among the cursors that a scan has visited, and the readers that are there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OldestReaders {
  position: u64,
  readers: usize,
}

impl OldestReaders {
  /// Starts a scan of a buffer whose next element goes to `write_ix`: without a reader, nothing is unread.
  #[must_use]
  pub const fn new(write_ix: u64) -> Self {
    Self { position: write_ix, readers: 0 }
  }

  /// Visits the cursor of one reader.
  #[must_use]
  pub const fn visit(self, cursor: u64) -> Self {
    if cursor < self.position {
      Self { position: cursor, readers: 1 }
    } else if cursor == self.position {
      Self { position: self.position, readers: self.readers + 1 }
    } else {
      self
    }
  }

  /// Returns the oldest position, which is the new `read_ix`.
  #[must_use]
  pub const fn position(self) -> u64 {
    self.position
  }

  /// Returns the count of the readers at the oldest position.
  #[must_use]
  pub const fn count(self) -> ReadersAtReadIx {
    ReadersAtReadIx::Known(self.readers)
  }
}
