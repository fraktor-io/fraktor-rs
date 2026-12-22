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

//! Unit tests for [`ByteIterator`](super::ByteIterator).

use alloc::{sync::Arc, vec, vec::Vec};

use super::ByteIterator;
use crate::kernel::bytes::byte_iterator::ByteOrder;

use core::iter;
fn over(arrays: &[&[u8]]) -> ByteIterator {
  ByteIterator::over_arrays(arrays.iter().map(|array| Arc::from(*array)).collect())
}

#[test]
fn a_byte_that_is_absent_is_not_found() {
  assert_eq!(ByteIterator::from_array(&[1, 2, 3]).index_of(9), None);
  assert_eq!(ByteIterator::from_array(&[]).index_of(0), None);
}

#[test]
fn a_byte_before_the_start_position_is_not_found() {
  assert_eq!(ByteIterator::from_array(&[7, 1, 1]).index_of_from(7, 1), None);
}

#[test]
fn a_start_position_past_the_end_finds_nothing() {
  assert_eq!(ByteIterator::from_array(&[1, 2]).index_of_from(1, 5), None);
}

#[test]
fn a_search_consumes_the_bytes_up_to_the_match() {
  let mut iterator = ByteIterator::from_array(&[1, 2, 3, 2]);
  assert_eq!(iterator.index_of(2), Some(1));
  assert_eq!(iterator.collect::<Vec<_>>(), vec![3, 2]);
}

#[test]
fn the_index_counts_across_arrays() {
  assert_eq!(over(&[&[1, 2], &[], &[3, 4]]).index_of(4), Some(3));
  assert_eq!(over(&[&[5], &[5, 5]]).index_of_from(5, 2), Some(2));
}

#[test]
fn iteration_yields_every_array_in_order_and_skips_empty_ones() {
  assert_eq!(over(&[&[], &[1], &[], &[2, 3], &[]]).collect::<Vec<_>>(), vec![1, 2, 3]);
}

#[test]
fn copying_fills_the_buffer_across_arrays() {
  let mut iterator = over(&[&[1, 2], &[3], &[4, 5]]);
  let mut buffer = [0_u8; 4];
  assert_eq!(iterator.copy_into(&mut buffer), 4);
  assert_eq!(buffer, [1, 2, 3, 4]);
  assert!(iterator.has_next());
  assert_eq!(iterator.copy_into(&mut buffer), 1);
  assert_eq!(buffer[0], 5);
  assert!(!iterator.has_next());
  assert_eq!(iterator.copy_into(&mut buffer), 0);
}

#[test]
fn skipping_moves_across_arrays_and_stops_at_the_end() {
  let mut iterator = over(&[b"ab", b"", b"cde"]);
  assert_eq!(iterator.skip_bytes(3), 3);
  assert_eq!(iterator.next(), Some(b'd'));
  assert_eq!(iterator.skip_bytes(5), 1);
  assert!(!iterator.has_next());
  assert_eq!(iterator.skip_bytes(1), 0);
}

#[test]
fn numbers_are_read_in_the_given_byte_order_across_arrays() {
  let bytes = [0x81, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];
  let split = || over(&[&bytes[..3], &bytes[3..]]);
  assert_eq!(split().get_short(ByteOrder::BigEndian), Some(i16::from_be_bytes([0x81, 0x02])));
  assert_eq!(split().get_short(ByteOrder::LittleEndian), Some(i16::from_le_bytes([0x81, 0x02])));
  assert_eq!(split().get_int(ByteOrder::BigEndian), Some(i32::from_be_bytes([0x81, 0x02, 0x03, 0x04])));
  assert_eq!(split().get_int(ByteOrder::LittleEndian), Some(i32::from_le_bytes([0x81, 0x02, 0x03, 0x04])));
  assert_eq!(split().get_long(ByteOrder::BigEndian), Some(i64::from_be_bytes(bytes)));
  assert_eq!(split().get_long(ByteOrder::LittleEndian), Some(i64::from_le_bytes(bytes)));
}

#[test]
fn a_read_consumes_the_number_and_the_next_read_continues_after_it() {
  let mut iterator = over(&[&[0x00, 0x01, 0x00], &[0x02, 0x09]]);
  assert_eq!(iterator.get_short(ByteOrder::BigEndian), Some(1));
  assert_eq!(iterator.get_short(ByteOrder::BigEndian), Some(2));
  assert_eq!(iterator.next(), Some(0x09));
}

#[test]
fn a_read_with_too_few_bytes_left_returns_none_and_consumes_nothing() {
  let mut iterator = over(&[&[0x01, 0x02], &[0x03]]);
  assert_eq!(iterator.get_int(ByteOrder::BigEndian), None);
  assert_eq!(iterator.get_long(ByteOrder::LittleEndian), None);
  assert_eq!(iterator.collect::<Vec<u8>>(), vec![0x01, 0x02, 0x03]);
}

#[test]
fn remaining_saturates_instead_of_wrapping_when_the_lengths_exceed_usize() {
  assert_eq!(super::remaining_of([usize::MAX, 1].into_iter(), 0, usize::MAX), usize::MAX);
  assert_eq!(super::remaining_of([usize::MAX, usize::MAX].into_iter(), 1, usize::MAX), usize::MAX);
  assert_eq!(super::remaining_of([3, 4].into_iter(), 1, usize::MAX), 6);
}

#[test]
fn remaining_stops_counting_at_the_limit() {
  // The lengths after the limit is reached are never read.
  let lengths = [2, 2].into_iter().chain(iter::from_fn(|| panic!("read past the limit")));
  assert_eq!(super::remaining_of(lengths, 0, 3), 3);
  assert_eq!(super::remaining_of(core::iter::from_fn(|| panic!("read for a zero limit")), 0, 0), 0);
  assert_eq!(over(&[&[1, 2], &[3]]).remaining_up_to(10), 3);
  assert_eq!(over(&[&[1, 2], &[3]]).remaining_up_to(2), 2);
}

#[test]
fn asking_for_more_bytes_than_any_buffer_can_hold_answers_none_without_allocating() {
  let mut iterator = over(&[b"a"]);
  assert_eq!(iterator.get_bytes(usize::MAX), None);
  assert_eq!(iterator.next(), Some(b'a'));
}
