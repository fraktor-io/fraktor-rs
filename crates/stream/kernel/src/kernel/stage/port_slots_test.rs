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

use alloc::{sync::Arc, vec, vec::Vec};

use super::PortSlots;

#[test]
fn from_fn_makes_one_value_per_port_in_order() {
  for len in [0, 1, 2, 5] {
    let mut calls = Vec::new();
    let slots = PortSlots::from_fn(len, |index| {
      calls.push(index);
      index * 10
    });
    let expected: Vec<usize> = (0..len).map(|index| index * 10).collect();
    assert_eq!(slots.as_slice(), expected);
    assert_eq!(calls, (0..len).collect::<Vec<_>>());
  }
}

#[test]
fn from_vec_keeps_the_heap_block_only_for_two_or_more_values() {
  assert!(matches!(PortSlots::<usize>::from_vec(Vec::with_capacity(4)), PortSlots::Empty));
  assert!(matches!(PortSlots::from_vec(vec![7]), PortSlots::One(7)));
  for len in [2, 5] {
    let values: Vec<usize> = (0..len).collect();
    let block = values.as_ptr();
    let slots = PortSlots::from_vec(values);
    assert!(matches!(slots, PortSlots::Many(_)));
    assert_eq!(slots.as_ptr(), block);
    assert_eq!(slots.as_slice(), (0..len).collect::<Vec<_>>());
  }
}

#[test]
fn a_write_reaches_only_its_port() {
  for len in [1, 2, 5] {
    let mut slots = PortSlots::from_fn(len, |_| 0);
    slots[len - 1] = 9;
    let mut expected = vec![0; len];
    expected[len - 1] = 9;
    assert_eq!(slots.as_slice(), expected);
    slots.iter_mut().for_each(|slot| *slot += 1);
    expected.iter_mut().for_each(|slot| *slot += 1);
    assert_eq!(slots.as_mut_slice(), expected);
  }
}

#[test]
fn a_port_out_of_range_has_no_value() {
  for len in [0, 1, 2, 5] {
    let slots = PortSlots::from_fn(len, |index| index);
    assert_eq!(slots.len(), len);
    assert_eq!(slots.get(len), None);
  }
}

#[test]
#[should_panic(expected = "index out of bounds")]
fn indexing_a_port_out_of_range_panics() {
  let slots = PortSlots::from_vec(vec![1]);
  assert_eq!(slots[1], 0);
}

#[test]
fn every_value_is_dropped_once() {
  let token = Arc::new(());
  for len in [0, 1, 2, 5] {
    let made = PortSlots::from_fn(len, |_| Arc::clone(&token));
    let moved = PortSlots::from_vec(vec![Arc::clone(&token); len]);
    assert_eq!(Arc::strong_count(&token), 1 + 2 * len);
    drop(made);
    assert_eq!(Arc::strong_count(&token), 1 + len);
    drop(moved);
    assert_eq!(Arc::strong_count(&token), 1);
  }
}
