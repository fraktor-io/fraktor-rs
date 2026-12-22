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

use super::{calculate_delay, seed_calculate_delay};

mod retry_mbt_test;

fn jittered() -> Duration {
  calculate_delay(0, Duration::from_millis(100), Duration::from_secs(1), 1.0)
}

// Regression (#2401): the jitter follows the seed a runtime gives, so
// processes seeded apart retry apart, as `ThreadLocalRandom` makes them in
// Pekko's `RetrySupport.calculateDelay`.
#[test]
fn the_jitter_follows_the_seed() {
  seed_calculate_delay(7);
  let first = jittered();
  seed_calculate_delay(7);
  assert_eq!(jittered(), first, "the same seed gives the same delay");
  seed_calculate_delay(8);
  assert_ne!(jittered(), first, "another seed gives another delay");
  assert_eq!(calculate_delay(2, Duration::from_millis(100), Duration::from_secs(1), 0.0), Duration::from_millis(400));
}
