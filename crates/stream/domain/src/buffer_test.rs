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

use super::{BufferAllocationKind, BufferSelection, ModuloRebase, OldestReaders, ReadersAtReadIx, RingBufferBounds};

#[test]
fn zero_capacity_has_no_buffer_strategy() {
  assert_eq!(BufferSelection::select(0, u32::MAX), None);
}

#[test]
fn fixed_buffers_use_bitmask_or_modulo_below_either_threshold() {
  for (size, max_fixed, expected) in [
    (1, 0, BufferAllocationKind::PowerOfTwoFixed),
    (127, 0, BufferAllocationKind::ModuloFixed),
    (128, 128, BufferAllocationKind::Bounded),
    (128, 129, BufferAllocationKind::PowerOfTwoFixed),
    (255, 256, BufferAllocationKind::ModuloFixed),
    (256, 256, BufferAllocationKind::Bounded),
    (1 << 31, u32::MAX, BufferAllocationKind::PowerOfTwoFixed),
    (u32::MAX, u32::MAX, BufferAllocationKind::Bounded),
  ] {
    assert_eq!(BufferSelection::select(size, max_fixed), Some(expected), "size={size}, max_fixed={max_fixed}");
  }
}

#[test]
fn modulo_shift_rounds_down_to_a_capacity_multiple() {
  assert_eq!(ModuloRebase::compute_shift(u64::MAX, 0), None);
  assert_eq!(ModuloRebase::compute_shift(0, 1), Some(0));
  assert_eq!(ModuloRebase::compute_shift(1, 10), Some(0));
  assert_eq!(ModuloRebase::compute_shift(u64::MAX, 1), Some(u64::MAX));
  assert_eq!(ModuloRebase::compute_shift(u64::MAX, 10), Some(u64::MAX - 5));
}

#[test]
fn rebasing_near_the_unsigned_maximum_preserves_distance_and_ring_positions() {
  let shift = ModuloRebase::compute_shift(u64::MAX, 10).unwrap();

  assert_eq!(
    ModuloRebase::rebase_indices(u64::MAX - 3, u64::MAX, shift),
    Some(ModuloRebase { read_idx: 2, write_idx: 5 })
  );
  assert_eq!(ModuloRebase::rebase_indices(0, 1, 0), Some(ModuloRebase { read_idx: 0, write_idx: 1 }));
  assert_eq!(
    ModuloRebase::rebase_indices(u64::MAX, u64::MAX, u64::MAX),
    Some(ModuloRebase { read_idx: 0, write_idx: 0 })
  );
}

#[test]
fn rebasing_rejects_shifts_past_the_read_cursor_and_reversed_cursors() {
  assert_eq!(ModuloRebase::rebase_indices(0, 1, 1), None);
  assert_eq!(ModuloRebase::rebase_indices(1, 0, 0), None);
}

#[test]
fn power_of_two_requires_exactly_one_set_bit() {
  for (size, expected) in [(0, false), (1, true), (2, true), (3, false), (1 << 31, true), (u32::MAX, false)] {
    assert_eq!(RingBufferBounds::is_power_of_two(size), expected, "size={size}");
  }
}

#[test]
fn ring_bounds_accept_one_and_the_largest_supported_power_of_two() {
  for (initial_size, max_size) in [(1, 1), (1, 1 << 29), (1 << 29, 1 << 29)] {
    assert_eq!(RingBufferBounds::validate(initial_size, max_size), Some(RingBufferBounds { initial_size, max_size }));
  }
}

#[test]
fn ring_bounds_reject_zero_reversed_non_power_of_two_and_oversized_capacities() {
  for (initial, max) in [(0, 1), (1, 0), (2, 1), (3, 4), (1, 3), (1, 1 << 30)] {
    assert_eq!(RingBufferBounds::validate(initial, max), None, "initial={initial}, max={max}");
  }
}

#[test]
fn ring_buffer_growth_stops_at_the_maximum() {
  assert!(RingBufferBounds::can_grow(1, 2));
  assert!(!RingBufferBounds::can_grow(2, 2));
  assert!(!RingBufferBounds::can_grow(4, 2));
}

#[test]
fn a_joining_reader_is_counted_only_when_the_count_is_known() {
  for (before, after) in [
    (ReadersAtReadIx::Unknown, ReadersAtReadIx::Unknown),
    (ReadersAtReadIx::Known(0), ReadersAtReadIx::Known(1)),
    (ReadersAtReadIx::Known(1), ReadersAtReadIx::Known(2)),
    (ReadersAtReadIx::Known(usize::MAX - 1), ReadersAtReadIx::Known(usize::MAX)),
    (ReadersAtReadIx::Known(usize::MAX), ReadersAtReadIx::Unknown),
  ] {
    assert_eq!(before.join(), after, "{before:?}");
  }
}

#[test]
fn only_the_last_reader_that_leaves_asks_for_a_scan() {
  for (before, after) in [
    (ReadersAtReadIx::Unknown, None),
    (ReadersAtReadIx::Known(0), None),
    (ReadersAtReadIx::Known(1), None),
    (ReadersAtReadIx::Known(2), Some(ReadersAtReadIx::Known(1))),
    (ReadersAtReadIx::Known(usize::MAX), Some(ReadersAtReadIx::Known(usize::MAX - 1))),
  ] {
    assert_eq!(before.leave(), after, "{before:?}");
  }
}

#[test]
fn a_scan_finds_the_oldest_position_and_counts_its_readers() {
  for (write_ix, cursors, position, readers) in [
    (5, &[][..], 5, 0),
    (5, &[5, 5], 5, 2),
    (5, &[4, 3, 4, 3], 3, 2),
    (5, &[3, 5, 0], 0, 1),
    (u64::MAX, &[u64::MAX, u64::MAX - 1], u64::MAX - 1, 1),
  ] {
    let oldest = cursors.iter().fold(OldestReaders::new(write_ix), |oldest, cursor| oldest.visit(*cursor));
    assert_eq!(oldest.position(), position, "{cursors:?}");
    assert_eq!(oldest.count(), ReadersAtReadIx::Known(readers), "{cursors:?}");
  }
}
