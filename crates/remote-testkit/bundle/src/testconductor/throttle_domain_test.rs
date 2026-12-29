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

use super::{Consumption, Direction, ThrottleMode, TokenBucket};

const HALF_SECOND: u64 = 500_000_000;

/// `TokenBucket(100, 100, last, available)`: 100 tokens per second are 800 bits per second.
fn bucket(last_send_nanos: u64, available: i32) -> ThrottleMode {
  ThrottleMode::TokenBucket(TokenBucket { capacity: 100, bits_per_second: 800, last_send_nanos, available })
}

fn check(start: ThrottleMode, steps: &[(u64, u32, ThrottleMode, bool)]) {
  let mut mode = start;
  for &(now, tokens, next, admitted) in steps {
    assert_eq!(mode.try_consume(now, tokens), Consumption { next, admitted }, "{tokens} tokens at {now}");
    mode = next;
  }
}

/// `ThrottleModeSpec.scala:32-37`.
#[test]
fn allow_consumption_of_infinite_amount_of_tokens_when_unthrottled() {
  let mode = ThrottleMode::Unthrottled;
  check(mode, &[(0, 100, mode, true), (100_000, 1_000, mode, true), (1_000_000, 10_000, mode, true)]);
}

/// `ThrottleModeSpec.scala:39-56`.
#[test]
fn in_tokenbucket_mode_allow_consuming_tokens_up_to_capacity() {
  let steps = [
    (0, 10, bucket(0, 90), true),
    (0, 40, bucket(0, 50), true),
    (0, 50, bucket(0, 0), true),
    (0, 1, bucket(0, 0), false),
  ];
  check(bucket(0, 100), &steps);
}

/// `ThrottleModeSpec.scala:58-75`.
#[test]
fn accurately_replenish_tokens() {
  let steps = [
    (0, 0, bucket(0, 0), true),
    (HALF_SECOND, 0, bucket(HALF_SECOND, 50), true),
    (2 * HALF_SECOND, 0, bucket(2 * HALF_SECOND, 100), true),
    (3 * HALF_SECOND, 0, bucket(3 * HALF_SECOND, 100), true),
  ];
  check(bucket(0, 0), &steps);
}

/// `ThrottleModeSpec.scala:77-94`.
#[test]
fn accurately_interleave_replenish_and_consume() {
  let steps = [
    (0, 10, bucket(0, 10), true),
    (HALF_SECOND, 60, bucket(HALF_SECOND, 0), true),
    (2 * HALF_SECOND, 40, bucket(2 * HALF_SECOND, 10), true),
    (3 * HALF_SECOND, 70, bucket(2 * HALF_SECOND, 10), false),
  ];
  check(bucket(0, 20), &steps);
}

/// `ThrottleModeSpec.scala:96-113`.
#[test]
fn allow_oversized_packets_through_by_loaning() {
  let steps = [
    (0, 30, bucket(0, 20), false),
    (HALF_SECOND, 110, bucket(HALF_SECOND, -40), true),
    (2 * HALF_SECOND, 20, bucket(HALF_SECOND, -40), false),
    (3 * HALF_SECOND, 20, bucket(3 * HALF_SECOND, 40), true),
  ];
  check(bucket(0, 20), &steps);
}

#[test]
fn rates_choose_the_mode() {
  assert_eq!(ThrottleMode::from_bits_per_second(-1), ThrottleMode::Unthrottled);
  assert_eq!(ThrottleMode::from_bits_per_second(0), ThrottleMode::Blackhole);
  let fresh = TokenBucket { capacity: 1000, bits_per_second: 10_000, last_send_nanos: 0, available: 0 };
  assert_eq!(ThrottleMode::from_bits_per_second(10_000), ThrottleMode::TokenBucket(fresh));
  // 1000 octets at 1250 octets per second.
  assert_eq!(fresh.nanos_to_available(0, 1000), 800_000_000);
}

#[test]
fn extreme_numbers_have_a_result() {
  for bits_per_second in [0, 1, u64::MAX] {
    for available in [i32::MIN, 0, i32::MAX] {
      for (now, tokens) in [(0, u32::MAX), (u64::MAX, 0), (u64::MAX, u32::MAX)] {
        let bucket = TokenBucket { capacity: u32::MAX, bits_per_second, last_send_nanos: 0, available };
        bucket.consume(now, tokens);
        bucket.nanos_to_available(now, tokens);
      }
    }
  }
}

#[test]
fn both_includes_each_direction() {
  let all = [Direction::Send, Direction::Receive, Direction::Both];
  let included = all.map(|direction| all.map(|other| direction.includes(other)));
  assert_eq!(included, [[true, false, false], [false, true, false], [true, true, true]]);
}
