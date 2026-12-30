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

//! Tests of `CacheLifetime`, over the smallest and largest times.

use alloc::vec::Vec;

use super::CacheLifetime;

const TIMES: [i64; 6] = [i64::MIN, -1, 0, 1, 5000, i64::MAX];

#[test]
fn never_is_expired_when_it_is_put() {
  for now in TIMES {
    let deadline = CacheLifetime::Never.deadline(now);
    assert!(!deadline.is_live_at(now), "put at {now}");
    assert_eq!(deadline.is_live_at(i64::MIN), now > i64::MIN + 1, "only a clock set back sees it: {now}");
  }
}

#[test]
fn forever_does_not_depend_on_the_time() {
  for now in TIMES {
    let deadline = CacheLifetime::Forever.deadline(now);
    assert!(deadline.is_live_at(i64::MAX - 1));
    assert_eq!(deadline, CacheLifetime::Forever.deadline(0));
  }
}

#[test]
fn milliseconds_count_from_the_time_of_the_put() {
  for now in TIMES {
    for millis in TIMES {
      let until = i128::from(now) + i128::from(millis);
      let until = until.clamp(i128::from(i64::MIN), i128::from(i64::MAX));
      for seen in TIMES {
        let live = CacheLifetime::Millis(millis).deadline(now).is_live_at(seen);
        assert_eq!(live, i128::from(seen) < until, "put at {now} for {millis}, seen at {seen}");
      }
    }
  }
}

// The order of `CachePolicyIsOrdered`: every lifetime against every other one.
#[test]
fn lifetimes_are_ordered_from_never_to_forever() {
  let ordered =
    [CacheLifetime::Never].into_iter().chain(TIMES.map(CacheLifetime::Millis)).chain([CacheLifetime::Forever]);
  let ordered: Vec<_> = ordered.collect();
  for (place, lifetime) in ordered.iter().enumerate() {
    for (other_place, other) in ordered.iter().enumerate() {
      assert_eq!(lifetime.is_shorter_than(*other), place < other_place, "{lifetime:?} and {other:?}");
    }
  }
}
