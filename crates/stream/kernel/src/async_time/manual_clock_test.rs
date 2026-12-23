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

use core::time::Duration;
use std::sync::Barrier;
use std::thread;

use super::ManualClock;

#[test]
fn contexts_that_advance_at_the_same_time_all_move_the_clock() {
  const CONTEXTS: u64 = 4;
  const ADVANCES: u64 = 20_000;
  let clock = ManualClock::new(Duration::ZERO);
  let start = Barrier::new(CONTEXTS as usize);

  thread::scope(|scope| {
    for _ in 0..CONTEXTS {
      scope.spawn(|| {
        start.wait();
        for _ in 0..ADVANCES {
          clock.advance(Duration::from_nanos(1));
        }
      });
    }
  });

  assert_eq!(clock.now(), Duration::from_nanos(CONTEXTS * ADVANCES));
}

#[test]
fn advance_saturates_at_the_largest_time() {
  let clock = ManualClock::new(Duration::from_nanos(u64::MAX - 1));

  clock.advance(Duration::from_nanos(5));
  assert_eq!(clock.now(), Duration::from_nanos(u64::MAX));
  clock.advance(Duration::MAX);
  assert_eq!(clock.now(), Duration::from_nanos(u64::MAX));
}
