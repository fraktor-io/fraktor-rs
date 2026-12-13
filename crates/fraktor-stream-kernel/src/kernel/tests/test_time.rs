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

//! `FRAKTOR_TEST_TIME_FACTOR` dilation of test waits (`TestKitSettings.TestTimeFactor`).

use std::{env, time::Duration};

/// Scales the waits of the actor interop tests by `FRAKTOR_TEST_TIME_FACTOR` (1.0 when unset or invalid).
pub(crate) struct TestTime;

impl TestTime {
  pub(crate) fn factor() -> f64 {
    env::var("FRAKTOR_TEST_TIME_FACTOR")
      .ok()
      .and_then(|text| text.parse::<f64>().ok())
      .filter(|factor| factor.is_finite() && *factor > 0.0)
      .unwrap_or(1.0)
  }

  pub(crate) fn dilated(duration: Duration) -> Duration {
    duration.mul_f64(Self::factor())
  }
}
