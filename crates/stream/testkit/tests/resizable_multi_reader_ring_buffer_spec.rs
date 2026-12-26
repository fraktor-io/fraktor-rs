// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/ResizableMultiReaderRingBufferSpec.scala` (#1888).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::buffer::{BufferError, ResizableMultiReaderRingBuffer};

#[test]
fn validates_power_of_two_bounds_and_rejects_empty_reads_or_full_writes() {
  for (initial_size, max_size) in [(0, 4), (3, 4), (8, 4)] {
    let refused = ResizableMultiReaderRingBuffer::<u32>::new(initial_size, max_size).err();
    assert_eq!(refused, Some(BufferError::InvalidRingBounds { initial_size, max_size }));
  }

  let mut ring = ResizableMultiReaderRingBuffer::<u32>::new(2, 4).unwrap();
  assert!(ring.is_empty());
  let c1 = ring.init_cursor();
  assert!(ring.read(c1).is_err());

  for i in 0..4 {
    assert!(ring.write(i));
  }
  assert_eq!(ring.capacity(), 4);
  assert_eq!(ring.len(), 4);
  assert!(!ring.write(99));
}

#[test]
fn multi_reader_oldest_cursor_tracking_growth_and_removal() {
  let mut ring = ResizableMultiReaderRingBuffer::<u32>::new(2, 8).unwrap();
  let c1 = ring.init_cursor();
  assert!(ring.write(10));
  assert!(ring.write(20));
  let c2 = ring.init_cursor();
  assert_eq!(ring.read(c1).unwrap(), 10);
  // c2 is still at 0 so read_ix stays at 0
  assert_eq!(ring.read_ix(), 0);
  // Writing 30 triggers doubling to 4 and rebasing while keeping c1/c2 unread counts intact
  assert!(ring.write(30));
  assert_eq!(ring.capacity(), 4);
  assert_eq!(ring.remaining_for(c1), 2);
  assert_eq!(ring.remaining_for(c2), 3);

  // Removing slower c2 advances read_ix to c1
  ring.on_cursor_removed(c2);
  assert_eq!(ring.len(), 2);
  assert_eq!(ring.read(c1).unwrap(), 20);
  assert_eq!(ring.read(c1).unwrap(), 30);
  assert!(ring.is_empty());
}
