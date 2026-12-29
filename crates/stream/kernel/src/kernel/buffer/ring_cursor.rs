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

//! Position of one reader of a [`ResizableMultiReaderRingBuffer`](super::ResizableMultiReaderRingBuffer).

/// Position that a reader owns and the buffer manages (`ResizableMultiReaderRingBuffer.Cursor`,
/// `ResizableMultiReaderRingBuffer.scala:182-185`).
pub trait RingCursor {
  /// Returns the index of the next element that this reader reads.
  fn cursor(&self) -> u64;

  /// Moves this reader to `index`. Only the buffer calls it.
  fn set_cursor(&mut self, index: u64);
}
