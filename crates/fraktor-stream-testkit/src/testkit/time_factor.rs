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

//! Scaling of probe waits by `FRAKTOR_TEST_TIME_FACTOR`, which stands in for the
//! `pekko.test.timefactor` that Pekko's test kit applies to every wait (`Duration.dilated`).

use std::{env, time::Duration};

const TEST_TIME_FACTOR_ENV: &str = "FRAKTOR_TEST_TIME_FACTOR";

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`, clamped to at least 1.0 (1.0 when unset or
/// not a finite positive number), saturating to [`Duration::MAX`].
pub(crate) fn dilated(duration: Duration) -> Duration {
  let factor = env::var(TEST_TIME_FACTOR_ENV)
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}
