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
//!
//! "keep cursor reads linear when equally paced readers consume an element" (`:132-153`) is not ported: it counts the
//! calls of a `Cursor` that the test implements, while this buffer owns its cursors and hands out opaque handles.

extern crate fraktor_actor;

use std::{
  collections::hash_map::RandomState,
  hash::{BuildHasher, Hasher},
};

use fraktor_stream_kernel::kernel::buffer::{BufferError, ResizableMultiReaderRingBuffer, RingCursor};

/// The state that Pekko's `TestBuffer.inspect` prints (`ResizableMultiReaderRingBufferSpec.scala:278-282`), read from
/// the `Debug` output of the buffer. An empty slot is a zero.
fn inspect(ring: &ResizableMultiReaderRingBuffer<u32>, cursors: usize) -> String {
  let debug = format!("{ring:?}");
  let slots = debug.split_once("slots: [").and_then(|(_, rest)| rest.split_once(']')).expect("the slots").0;
  let slots: Vec<String> =
    slots.split(", ").map(|slot| slot.trim_start_matches("Some(").trim_end_matches(')').replace("None", "0")).collect();
  format!(
    "{} (size={}, writeIx={}, readIx={}, cursors={cursors})",
    slots.join(" "),
    ring.len(),
    ring.write_ix(),
    ring.read_ix()
  )
}

/// Pekko's `Test` (`ResizableMultiReaderRingBufferSpec.scala:284-289`): a buffer with a fixed number of cursors.
struct Fixture {
  ring: ResizableMultiReaderRingBuffer<u32>,
  cursors: Vec<RingCursor>,
}

impl Fixture {
  fn new(initial_size: u32, max_size: u32, cursor_count: usize) -> Self {
    let mut ring = ResizableMultiReaderRingBuffer::new(initial_size, max_size).expect("valid sizes");
    let cursors = (0..cursor_count).map(|_| ring.init_cursor()).collect();
    Self { ring, cursors }
  }

  fn write(&mut self, elements: impl IntoIterator<Item = u32>) {
    for element in elements {
      assert!(self.ring.write(element), "no space for {element}");
    }
  }

  /// Reads `expected` with one cursor, one element after the other.
  fn read(&mut self, cursor: usize, expected: impl IntoIterator<Item = u32>) {
    for element in expected {
      assert_eq!(self.ring.read(self.cursors[cursor]).ok(), Some(element));
    }
  }

  fn nothing_to_read(&mut self, cursor: usize) {
    assert_eq!(self.ring.read(self.cursors[cursor]).ok(), None);
  }

  fn inspect(&self, expected: &str) {
    assert_eq!(inspect(&self.ring, self.cursors.len()), expected);
  }
}

/// `ResizableMultiReaderRingBufferSpec.scala:28-30`.
#[test]
fn initially_be_empty_1() {
  Fixture::new(2, 4, 1).inspect("0 0 (size=0, writeIx=0, readIx=0, cursors=1)");
}

/// `ResizableMultiReaderRingBufferSpec.scala:32-34`.
#[test]
fn initially_be_empty_2() {
  Fixture::new(4, 4, 3).inspect("0 0 0 0 (size=0, writeIx=0, readIx=0, cursors=3)");
}

/// `ResizableMultiReaderRingBufferSpec.scala:36-56`.
#[test]
fn fail_reads_if_nothing_can_be_read() {
  let mut test = Fixture::new(4, 4, 3);
  test.write(1..=3);
  test.inspect("1 2 3 0 (size=3, writeIx=3, readIx=0, cursors=3)");
  test.read(0, [1, 2]);
  test.read(1, [1]);
  test.inspect("1 2 3 0 (size=3, writeIx=3, readIx=0, cursors=3)");
  test.read(0, [3]);
  test.nothing_to_read(0);
  test.read(1, [2]);
  test.inspect("1 2 3 0 (size=3, writeIx=3, readIx=0, cursors=3)");
  test.read(2, [1]);
  test.inspect("0 2 3 0 (size=2, writeIx=3, readIx=1, cursors=3)");
  test.read(1, [3]);
  test.nothing_to_read(1);
  test.read(2, [2, 3]);
  test.inspect("0 0 0 0 (size=0, writeIx=3, readIx=3, cursors=3)");
}

/// `ResizableMultiReaderRingBufferSpec.scala:58-96`.
#[test]
fn fail_writes_if_there_is_no_more_space() {
  let mut test = Fixture::new(4, 4, 2);
  test.write(1..=4);
  assert!(!test.ring.write(5));
  test.read(0, [1]);
  assert!(!test.ring.write(5));
  test.read(1, [1]);
  test.write([5]);
  test.read(0, [2, 3, 4]);
  test.read(1, [2]);
  test.write([6]);
  test.inspect("5 6 3 4 (size=4, writeIx=6, readIx=2, cursors=2)");
  test.read(0, [5, 6]);
  test.nothing_to_read(0);
  test.read(1, [3, 4, 5, 6]);
  test.nothing_to_read(1);
  test.inspect("0 0 0 0 (size=0, writeIx=6, readIx=6, cursors=2)");
  test.write(7..=9);
  test.inspect("9 0 7 8 (size=3, writeIx=9, readIx=6, cursors=2)");
  for cursor in 0..2 {
    test.read(cursor, [7, 8, 9]);
    test.nothing_to_read(cursor);
  }
  test.inspect("0 0 0 0 (size=0, writeIx=9, readIx=9, cursors=2)");
}

/// `ResizableMultiReaderRingBufferSpec.scala:98-130`.
#[test]
fn automatically_grow_if_possible() {
  let mut test = Fixture::new(2, 8, 2);
  test.write([1]);
  test.inspect("1 0 (size=1, writeIx=1, readIx=0, cursors=2)");
  test.write([2]);
  test.inspect("1 2 (size=2, writeIx=2, readIx=0, cursors=2)");
  test.write([3]);
  test.inspect("1 2 3 0 (size=3, writeIx=3, readIx=0, cursors=2)");
  test.write([4]);
  test.inspect("1 2 3 4 (size=4, writeIx=4, readIx=0, cursors=2)");
  test.read(0, [1, 2, 3]);
  test.read(1, [1, 2]);
  test.write([5]);
  test.inspect("5 0 3 4 (size=3, writeIx=5, readIx=2, cursors=2)");
  test.write([6]);
  test.inspect("5 6 3 4 (size=4, writeIx=6, readIx=2, cursors=2)");
  test.write([7]);
  test.inspect("3 4 5 6 7 0 0 0 (size=5, writeIx=5, readIx=0, cursors=2)");
  test.read(0, 4..=7);
  test.nothing_to_read(0);
  test.read(1, 3..=7);
  test.nothing_to_read(1);
  test.inspect("0 0 0 0 0 0 0 0 (size=0, writeIx=5, readIx=5, cursors=2)");
}

/// `ResizableMultiReaderRingBufferSpec.scala:155-208`.
#[test]
fn track_the_oldest_readers_across_joining_removal_growth_and_wraparound() {
  let mut ring = ResizableMultiReaderRingBuffer::<u32>::new(2, 4).expect("valid sizes");
  let fast = ring.init_cursor();
  let slow = ring.init_cursor();
  assert!(ring.write(1));
  assert!(ring.write(2));
  assert_eq!(ring.read(fast).ok(), Some(1));
  assert_eq!(ring.read(fast).ok(), Some(2));

  let joining = ring.init_cursor();
  ring.on_cursor_removed(slow);
  assert_eq!(ring.len(), 2);
  assert!(ring.write(3));
  assert_eq!(ring.read(fast).ok(), Some(3));
  assert_eq!(ring.read(joining).ok(), Some(1));
  assert_eq!(ring.len(), 2);

  let late = ring.init_cursor();
  assert_eq!(ring.read(joining).ok(), Some(2));
  ring.on_cursor_removed(joining);
  assert_eq!(ring.len(), 2);
  assert_eq!(ring.read(late).ok(), Some(2));
  assert_eq!(ring.len(), 1);
  assert_eq!(ring.read(late).ok(), Some(3));
  assert!(ring.is_empty());
  ring.on_cursor_removed(late);

  for element in 4..=12 {
    assert!(ring.write(element));
    assert_eq!(ring.read(fast).ok(), Some(element));
    assert!(ring.is_empty());
  }
  assert!(ring.write(13));
  ring.on_cursor_removed(fast);
  assert!(ring.is_empty());
  assert!(inspect(&ring, 0).starts_with("0 0 0 0 "));

  let late = ring.init_cursor();
  assert!(ring.write(14));
  assert_eq!(ring.read(late).ok(), Some(14));
  assert!(ring.is_empty());
}

/// Pekko's `StressTestCursor` (`ResizableMultiReaderRingBufferSpec.scala:220-241`).
struct StressCursor {
  cursor: RingCursor,
  counter: u32,
}

/// `ResizableMultiReaderRingBufferSpec.scala:210-275`: 1 to 8 cursors and a writer take turns at random, and each
/// cursor reads every element in order.
#[test]
fn pass_the_stress_test() {
  const MAX_SIZE_BIT_LIMIT: u32 = 6;
  const COUNTER_LIMIT: u32 = 200;
  let seed = RandomState::new().build_hasher().finish() | 1;
  let mut state = seed;
  // xorshift64
  let mut next_int = move |bound: usize| {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    ((state >> 32) as usize) % bound
  };

  for bit in (1..=MAX_SIZE_BIT_LIMIT).flat_map(|bit| [bit; 2]) {
    let mut ring = ResizableMultiReaderRingBuffer::<u32>::new(1, 1 << bit).expect("valid sizes");
    let mut counter = 1;
    let mut active: Vec<StressCursor> =
      (0..=next_int(8)).map(|_| StressCursor { cursor: ring.init_cursor(), counter: 1 }).collect();
    let mut still_writing = 2;
    while !active.is_empty() {
      let index = next_int(active.len() + still_writing);
      if index >= active.len() {
        if ring.write(counter) {
          counter += 1;
        } else if counter == COUNTER_LIMIT {
          still_writing = 0;
        }
      } else if let Ok(element) = ring.read(active[index].cursor) {
        assert_eq!(element, active[index].counter, "seed {seed}, max size {}, cursor {index}: {ring:?}", 1 << bit);
        active[index].counter += 1;
        if active[index].counter == COUNTER_LIMIT {
          ring.on_cursor_removed(active.remove(index).cursor);
        }
      }
    }
  }
}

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
