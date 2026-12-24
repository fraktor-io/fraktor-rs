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

use super::ClockCorrection;

#[test]
fn clock_correction_preserves_wrapped_time_across_replacements() {
  let last_positive = Duration::from_nanos(i64::MAX as u64);
  let one_nanosecond = Duration::from_nanos(1);
  let first = ClockCorrection::ZERO.compose(ClockCorrection::between(last_positive, Duration::ZERO));
  assert_eq!(first.apply(Duration::ZERO), i64::MAX);
  assert_eq!(first.apply(one_nanosecond), i64::MIN);

  let second = first.compose(ClockCorrection::between(one_nanosecond, Duration::ZERO));
  assert_eq!(second.apply(Duration::ZERO), i64::MIN);
  assert_eq!(second.apply(one_nanosecond), i64::MIN + 1);
}
