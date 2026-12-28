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

use std::cell::Cell;

use fraktor_distributed_data_kernel_domain::lww_register::{DefaultClock, LwwRegister, LwwRegisterClock, ReverseClock};

use crate::support::{Node, NODE_1, NODE_2};

const NOW: i64 = 1_700_000_000_000;

/// Counts up, as the iterator of the original does.
struct Counting(Cell<i64>);

impl LwwRegisterClock<&str> for Counting {
  fn next_timestamp(&self, _current: i64, _value: &&str) -> i64 {
    self.0.replace(self.0.get() + 1)
  }
}

struct Always(i64);

impl<A> LwwRegisterClock<A> for Always {
  fn next_timestamp(&self, _current: i64, _value: &A) -> i64 {
    self.0
  }
}

fn merged<A: Clone>(mine: &LwwRegister<Node, A>, theirs: &LwwRegister<Node, A>) -> LwwRegister<Node, A> {
  let mut result = mine.clone();
  result.merge(theirs.clone());
  result
}

#[test]
fn use_latest_of_successive_assignments() {
  let clock = DefaultClock::at(NOW);
  let last = (1..=100).fold(LwwRegister::new(NODE_1, 0, &clock), |register, n| {
    assert_eq!(*register.value(), n - 1);
    let next = register.clone().with_value(NODE_1, n, &clock);
    assert_eq!(*merged(&register, &next).value(), n);
    next
  });
  assert_eq!(*last.value(), 100);
}

#[test]
fn merge_by_picking_max_timestamp() {
  let clock = Counting(Cell::new(100));
  let r1 = LwwRegister::new(NODE_1, "A", &clock);
  assert_eq!(r1.timestamp(), 100);
  let r2 = r1.clone().with_value(NODE_2, "B", &clock);
  assert_eq!(r2.timestamp(), 101);
  for merge in [merged(&r1, &r2), merged(&r2, &r1)] {
    assert_eq!(*merge.value(), "B");
    assert_eq!(merge.timestamp(), 101);
    assert_eq!(*merge.updated_by(), NODE_2);
  }
}

#[test]
fn merge_by_picking_least_address_when_same_timestamp() {
  let r1 = LwwRegister::new(NODE_1, "A", &Always(100));
  let r2 = LwwRegister::new(NODE_2, "B", &Always(100));
  assert_eq!(*merged(&r1, &r2).value(), "A");
  assert_eq!(*merged(&r2, &r1).value(), "A");
}

#[test]
fn use_monotonically_increasing_default_clock() {
  let clock = DefaultClock::at(NOW);
  (1..=100).fold(LwwRegister::new(NODE_1, 0, &clock), |register, n| {
    assert_eq!(*register.value(), n - 1);
    let timestamp = register.timestamp();
    let next = register.with_value(NODE_1, n, &clock);
    assert!(next.timestamp() > timestamp);
    next
  });
}

#[test]
fn can_be_used_as_first_write_wins_register() {
  let clock = ReverseClock::at(NOW);
  let last = (1..=100).fold(LwwRegister::new(NODE_1, 0, &clock), |register, n| {
    assert_eq!(*register.value(), 0);
    let kept = merged(&register, &register.clone().with_value(NODE_1, n, &clock));
    assert_eq!(kept, register);
    kept
  });
  assert_eq!(*last.value(), 0);
}

#[test]
fn a_clock_gets_the_timestamp_and_the_new_value() {
  struct Asked;
  impl LwwRegisterClock<i64> for Asked {
    fn next_timestamp(&self, current: i64, value: &i64) -> i64 {
      current * 10 + value
    }
  }
  let register = LwwRegister::new(NODE_1, 7, &Asked);
  assert_eq!(register.timestamp(), 7);
  assert_eq!(register.with_value(NODE_1, 5, &Asked).timestamp(), 75);
}

#[test]
fn the_wall_clock_moves_the_timestamp_when_it_is_ahead() {
  let register = LwwRegister::new(NODE_1, "A", &DefaultClock::at(NOW));
  assert_eq!(register.timestamp(), NOW);
  let register = register.with_value(NODE_1, "B", &DefaultClock::at(NOW - 5));
  assert_eq!(register.timestamp(), NOW + 1);
  let register = register.with_value(NODE_1, "C", &DefaultClock::at(NOW + 9));
  assert_eq!(register.timestamp(), NOW + 9);
  assert_eq!(LwwRegister::new(NODE_1, "A", &ReverseClock::at(NOW)).timestamp(), -NOW);
}

#[test]
fn timestamps_wrap_as_a_long_does() {
  let last = LwwRegister::from_parts(NODE_1, "A", i64::MAX);
  assert_eq!(last.with_value(NODE_1, "B", &DefaultClock::at(NOW)).timestamp(), NOW);
  let first = LwwRegister::from_parts(NODE_1, "A", i64::MIN);
  assert_eq!(first.with_value(NODE_1, "B", &ReverseClock::at(NOW)).timestamp(), -NOW);
  assert_eq!(LwwRegister::new(NODE_1, "A", &ReverseClock::at(i64::MIN)).timestamp(), i64::MIN);
}

#[test]
fn a_merge_reports_whether_it_changed_the_register() {
  let mut mine = LwwRegister::from_parts(NODE_2, "A", 100);
  assert!(!mine.merge(mine.clone()));
  assert!(!mine.merge(LwwRegister::from_parts(NODE_1, "B", 99)));
  assert!(mine.merge(LwwRegister::from_parts(NODE_1, "C", 100)));
  assert!(mine.merge(LwwRegister::from_parts(NODE_2, "D", 101)));
  assert_eq!(mine, LwwRegister::from_parts(NODE_2, "D", 101));
}

#[test]
fn each_side_keeps_its_value_when_one_node_wrote_twice_with_one_timestamp() {
  let one = LwwRegister::from_parts(NODE_1, "A", 100);
  let other = LwwRegister::from_parts(NODE_1, "B", 100);
  assert_eq!(merged(&one, &other), one);
  assert_eq!(merged(&other, &one), other);
}

#[test]
fn the_signed_uid_decides_between_two_incarnations() {
  let restarted = Node { uid: -1, ..NODE_1 };
  let one = LwwRegister::from_parts(NODE_1, "A", 100);
  let other = LwwRegister::from_parts(restarted, "B", 100);
  assert_eq!(merged(&one, &other), other);
  assert_eq!(merged(&other, &one), other);
}
