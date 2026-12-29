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

//! Readers of a [`ResizableMultiReaderRingBuffer`](super::ResizableMultiReaderRingBuffer).

use alloc::collections::BTreeMap;

use super::RingCursor;

/// Every current reader of one buffer (`ResizableMultiReaderRingBuffer.Cursors`,
/// `ResizableMultiReaderRingBuffer.scala:179-181`).
///
/// The owner of the readers lends them to the buffer for each call that needs all of them.
pub trait RingCursors {
  /// Names one reader.
  type Key: Copy;
  /// A reader with its position.
  type Cursor: RingCursor;

  /// Returns the reader that `key` names.
  fn cursor_mut(&mut self, key: Self::Key) -> Option<&mut Self::Cursor>;

  /// Calls `visit` once with each reader.
  fn for_each_cursor(&mut self, visit: impl FnMut(&mut Self::Cursor));
}

impl<K: Copy + Ord, C: RingCursor> RingCursors for BTreeMap<K, C> {
  type Cursor = C;
  type Key = K;

  fn cursor_mut(&mut self, key: K) -> Option<&mut C> {
    self.get_mut(&key)
  }

  fn for_each_cursor(&mut self, visit: impl FnMut(&mut C)) {
    self.values_mut().for_each(visit);
  }
}
