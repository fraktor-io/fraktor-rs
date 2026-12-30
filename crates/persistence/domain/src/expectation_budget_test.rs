// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::ExpectationBudget;

const MS: u64 = ExpectationBudget::LEAST_INTERVAL;

#[test]
fn a_limit_of_zero_is_used_up_before_the_first_turn() {
  let budget = ExpectationBudget::new(0, 100 * MS);
  assert!(budget.is_used_up());
  assert_eq!(budget.next_wait(), 0);
  assert_eq!(budget.after_turn(u64::MAX), budget);
}

#[test]
fn an_interval_below_the_least_one_is_raised_to_it() {
  for interval in [0, 1, MS - 1, MS] {
    assert_eq!(ExpectationBudget::new(3 * MS, interval).next_wait(), MS);
  }
  assert_eq!(ExpectationBudget::new(3 * MS, MS + 1).next_wait(), MS + 1);
}

#[test]
fn a_turn_costs_its_time_up_to_one_interval() {
  let budget = ExpectationBudget::new(300 * MS, 100 * MS);
  for (elapsed, cost) in [(0, 0), (1, 1), (100 * MS - 1, 100 * MS - 1), (100 * MS, 100 * MS), (100 * MS + 1, 100 * MS)]
  {
    assert_eq!(budget.after_turn(elapsed), ExpectationBudget::new(300 * MS - cost, 100 * MS), "{elapsed}");
  }
  assert_eq!(budget.after_turn(u64::MAX), ExpectationBudget::new(200 * MS, 100 * MS));
}

#[test]
fn the_last_wait_is_the_rest_of_the_time() {
  let budget = ExpectationBudget::new(250 * MS, 100 * MS).after_turn(u64::MAX).after_turn(u64::MAX);
  assert_eq!(budget.next_wait(), 50 * MS);
  assert!(!budget.after_turn(50 * MS - 1).is_used_up());
  assert!(budget.after_turn(50 * MS).is_used_up());
}

#[test]
fn the_highest_numbers_do_not_wrap() {
  let budget = ExpectationBudget::new(u64::MAX, u64::MAX);
  assert_eq!(budget.next_wait(), u64::MAX);
  assert_eq!(budget.after_turn(0), budget);
  assert!(budget.after_turn(u64::MAX).is_used_up());
  assert_eq!(ExpectationBudget::new(u64::MAX, MS).after_turn(u64::MAX), ExpectationBudget::new(u64::MAX - MS, MS));
}

/// For every small limit and interval, turns that wait as told end after `limit / interval` turns,
/// rounded up, however much longer they take.
#[test]
fn turns_that_wait_as_told_end_after_the_intervals_of_the_limit() {
  for limit in 0..12 {
    for interval in 1..6 {
      for late in 0..3 {
        let mut budget = ExpectationBudget::new(limit * MS, interval * MS);
        let mut turns = 0;
        while !budget.is_used_up() {
          budget = budget.after_turn(budget.next_wait() + late * MS);
          turns += 1;
          assert!(turns <= limit, "{limit} {interval} {late}");
        }
        assert_eq!(turns, limit.div_ceil(interval), "{limit} {interval} {late}");
      }
    }
  }
}
