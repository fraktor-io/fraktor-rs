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

//! Real-time waits of the specs, scaled by `FRAKTOR_TEST_TIME_FACTOR` as `TestKitSettings.dilated`
//! scales them (`TestKitSettings.scala`), without the actor testkit this crate may not depend on.

use std::{env, time::Duration};

/// Scales real-time waits by `FRAKTOR_TEST_TIME_FACTOR` (1.0 when unset or invalid).
pub(crate) struct TestTime;

impl TestTime {
  /// `duration` times the test time factor, which is at least 1.
  pub(crate) fn dilated(duration: Duration) -> Duration {
    let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
      .ok()
      .and_then(|value| value.trim().parse::<f64>().ok())
      .filter(|factor| factor.is_finite() && *factor > 0.0)
      .map_or(1.0, |factor| factor.max(1.0));
    Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
  }
}
