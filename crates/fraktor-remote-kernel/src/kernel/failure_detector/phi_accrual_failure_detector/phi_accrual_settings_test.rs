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

use alloc::{vec, vec::Vec};
use core::cell::Cell;

use fraktor_remote_port::RemoteClockPort;

use super::super::{PhiAccrualFailureDetector, PhiAccrualSettings};
use crate::kernel::failure_detector::{FailureDetector, FailureDetectorError};

struct FakeClock(Vec<u64>, Cell<usize>);

impl RemoteClockPort for FakeClock {
  fn now_nanos(&self) -> u64 {
    let idx = self.1.get();
    self.1.set(idx + 1);
    self.0[idx.min(self.0.len() - 1)] * 1_000_000
  }
}

#[test]
fn with_threshold_accepts_positive_infinity_and_keeps_detector_available() {
  let settings =
    PhiAccrualSettings::default().with_threshold(f64::INFINITY).expect("positive infinity threshold must be accepted");
  let clock = FakeClock(vec![0, 1000, 1100, 8100, 8100], Cell::new(0));
  let mut fd = PhiAccrualFailureDetector::new(settings, clock).expect("valid");
  for _ in 0..3 {
    fd.heartbeat();
  }
  assert!(fd.phi() > 8.0);
  assert!(fd.is_available());
}

#[test]
fn with_threshold_rejects_non_positive_and_nan() {
  for invalid in [0.0, -0.0, -1.0, f64::NEG_INFINITY, f64::NAN] {
    assert_eq!(
      PhiAccrualSettings::default().with_threshold(invalid),
      Err(FailureDetectorError::NonPositiveThreshold),
      "expected NonPositiveThreshold for threshold {invalid:?}"
    );
  }
}
