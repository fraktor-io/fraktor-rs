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

//! Reader cursor handle for [`ResizableMultiReaderRingBuffer`](super::ResizableMultiReaderRingBuffer).

/// Handle identifying a registered reader cursor inside a multi-reader ring buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct RingCursor {
  id: u64,
}

impl RingCursor {
  /// Constructs a `RingCursor` with the given identifier.
  #[must_use]
  pub const fn new(id: u64) -> Self {
    Self { id }
  }

  /// Returns the cursor identifier.
  #[must_use]
  pub const fn id(self) -> u64 {
    self.id
  }
}
