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

//! Port of `stream-tests/.../impl/FixedBufferSpec.scala` (#1888).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::MaxFixedBufferSizeAttribute,
  buffer::{BufferError, BufferFactory, FixedSizeBuffer, StreamBuffer},
};

const SIZES: [usize; 5] = [1, 3, 4, 7, 8];

#[test]
fn start_as_empty() {
  for size in SIZES {
    let buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    assert!(buf.is_empty());
    assert!(!buf.is_full());
    assert_eq!(buf.used(), 0);
  }
}

#[test]
fn become_nonempty_after_enqueueing() {
  for size in SIZES {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    buf.enqueue(1).unwrap();
    assert!(!buf.is_empty());
    assert_eq!(buf.used(), 1);
    assert_eq!(buf.peek(), Some(&1));
  }
}

#[test]
fn become_full_after_size_elements_are_enqueued() {
  for size in SIZES {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    for i in 0..size {
      buf.enqueue(i).unwrap();
    }
    assert!(buf.is_full());
    assert_eq!(buf.used(), size);
    assert!(buf.enqueue(999).is_err());
  }
}

#[test]
fn become_empty_after_enqueueing_and_tail_drop() {
  for size in SIZES {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    buf.enqueue(1).unwrap();
    buf.drop_tail();
    assert!(buf.is_empty());
    assert!(!buf.is_full());
    assert_eq!(buf.used(), 0);
  }
}

#[test]
fn become_empty_after_enqueueing_and_head_drop() {
  for size in SIZES {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    buf.enqueue(1).unwrap();
    buf.drop_head();
    assert!(buf.is_empty());
    assert!(!buf.is_full());
    assert_eq!(buf.used(), 0);
  }
}

#[test]
fn drop_head_properly() {
  for size in [2usize, 3, 4, 7, 8] {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    buf.enqueue(1).unwrap();
    buf.enqueue(2).unwrap();
    buf.drop_head();
    assert_eq!(buf.used(), 1);
    assert_eq!(buf.dequeue(), Some(2));
    assert!(buf.is_empty());
  }
}

#[test]
fn drop_tail_properly() {
  for size in [2usize, 3, 4, 7, 8] {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    buf.enqueue(1).unwrap();
    buf.enqueue(2).unwrap();
    buf.drop_tail();
    assert_eq!(buf.used(), 1);
    assert_eq!(buf.dequeue(), Some(1));
    assert!(buf.is_empty());
  }
}

#[test]
fn become_non_full_after_tail_dropped_from_full_buffer() {
  for size in SIZES {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    for i in 0..size {
      buf.enqueue(i).unwrap();
    }
    assert!(buf.is_full());
    buf.drop_tail();
    assert!(!buf.is_full());
    assert_eq!(buf.used(), size - 1);
  }
}

#[test]
fn become_non_full_after_head_dropped_from_full_buffer() {
  for size in SIZES {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    for i in 0..size {
      buf.enqueue(i).unwrap();
    }
    assert!(buf.is_full());
    buf.drop_head();
    assert!(!buf.is_full());
    assert_eq!(buf.used(), size - 1);
  }
}

#[test]
fn work_properly_with_full_range_filling_draining_cycles() {
  for size in SIZES {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    for cycle in 0..10 {
      for i in 0..size {
        buf.enqueue(cycle * 100 + i).unwrap();
      }
      assert!(buf.is_full());
      for i in 0..size {
        assert_eq!(buf.dequeue(), Some(cycle * 100 + i));
      }
      assert!(buf.is_empty());
    }
  }
}

#[test]
fn work_when_indexes_wrap_around_at_int_max_value() {
  for size in [3usize, 5, 7] {
    let mut buf = FixedSizeBuffer::<u64>::new(size).unwrap();
    assert!(buf.is_modulo_fixed());
    let shift_multiple = (i32::MAX as u64) - ((i32::MAX as u64) % (size as u64));
    buf.advance_indices_for_wrap_test(shift_multiple);
    for v in 0..(size as u64) {
      buf.enqueue(100 + v).unwrap();
    }
    for v in 0..(size as u64) {
      assert_eq!(buf.dequeue(), Some(100 + v));
    }
    assert!(buf.read_idx() < i32::MAX as u64);
    assert!(buf.is_empty());
  }
}

#[test]
fn default_to_one_billion_for_max_fixed_buffer_size() {
  assert_eq!(MaxFixedBufferSizeAttribute::DEFAULT_SIZE, 1_000_000_000);
}

#[test]
fn produce_bounded_buffers_when_capacity_exceeds_max_fixed_buffer_size() {
  let buf = BufferFactory::create::<u32>(256, 128).unwrap();
  assert!(buf.is_bounded());
}

#[test]
fn produce_fixed_size_buffers_when_capacity_below_max_fixed_buffer_size() {
  let default_max = MaxFixedBufferSizeAttribute::DEFAULT_SIZE;
  let modulo = BufferFactory::create::<u32>(1_000, default_max).unwrap();
  assert!(modulo.is_modulo_fixed());
  let pow2 = BufferFactory::create::<u32>(1_024, default_max).unwrap();
  assert!(pow2.is_power_of_two_fixed());
}

#[test]
fn produce_fixed_size_buffers_when_max_fixed_buffer_size_below_bounded_buffer_size() {
  // Pekko `FixedBufferSpec.scala:152-156`: capacities `<= FIXED_QUEUE_SIZE` (128) still produce
  // `FixedSizeBuffer` even when `size > max_fixed_buffer_size` (e.g. capacity 10 with max 9).
  assert_eq!(BufferFactory::create::<u32>(0, 9).err(), Some(BufferError::ZeroSize));
  let small_mod = BufferFactory::create::<u32>(10, 9).unwrap();
  assert!(small_mod.is_modulo_fixed());
  let small_pow2 = BufferFactory::create::<u32>(16, 9).unwrap();
  assert!(small_pow2.is_power_of_two_fixed());
}
