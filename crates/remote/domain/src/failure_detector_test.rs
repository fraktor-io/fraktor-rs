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

use super::HeartbeatIntervalVerdict::{self, Excluded, Recorded, RecordedWithWarning};

#[test]
fn an_interval_warns_from_two_thirds_of_the_pause_on() {
  for (pause, limit) in [(3_000, 2_000), (3_001, 2_000), (3_002, 2_000), (8, 4), (3, 2)] {
    assert_eq!(HeartbeatIntervalVerdict::of(true, true, limit - 1, pause), Recorded, "below, pause {pause}");
    assert_eq!(HeartbeatIntervalVerdict::of(true, true, limit, pause), RecordedWithWarning, "at, pause {pause}");
    assert_eq!(HeartbeatIntervalVerdict::of(true, true, limit + 1, pause), RecordedWithWarning, "above, pause {pause}");
  }
}

#[test]
fn a_pause_below_three_milliseconds_warns_of_every_interval() {
  for pause in 0..3 {
    assert_eq!(HeartbeatIntervalVerdict::of(true, true, 0, pause), RecordedWithWarning);
  }
}

#[test]
fn the_largest_values_do_not_overflow() {
  assert_eq!(HeartbeatIntervalVerdict::of(true, true, u64::MAX, u128::MAX), Recorded);
  assert_eq!(HeartbeatIntervalVerdict::of(true, true, u64::MAX, u128::from(u64::MAX)), RecordedWithWarning);
}

#[test]
fn an_interval_after_an_outage_or_without_an_event_stream_does_not_warn() {
  for interval in [0, 2_000, u64::MAX] {
    assert_eq!(HeartbeatIntervalVerdict::of(true, false, interval, 3_000), Recorded);
    assert_eq!(HeartbeatIntervalVerdict::of(false, true, interval, 3_000), Excluded);
    assert_eq!(HeartbeatIntervalVerdict::of(false, false, interval, 3_000), Excluded);
  }
}
