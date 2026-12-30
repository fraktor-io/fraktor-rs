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

//! Unit tests for [`SelectorCapacity`](super::SelectorCapacity).

use crate::io::{CapacityVerdict, SelectorCapacity};

#[test]
fn a_full_handler_retries_and_then_refuses() {
  let mut capacity = SelectorCapacity::new(Some(2));
  let verdicts = [0, 0, 2, 1, 0].map(|retries| capacity.admit(retries));
  assert_eq!(
    verdicts,
    [
      CapacityVerdict::Start,
      CapacityVerdict::Start,
      CapacityVerdict::Retry(1),
      CapacityVerdict::Retry(0),
      CapacityVerdict::Refuse
    ]
  );
  assert_eq!(capacity.taken(), 2);
}

#[test]
fn a_released_place_is_taken_again() {
  let mut capacity = SelectorCapacity::new(Some(1));
  assert_eq!(capacity.admit(0), CapacityVerdict::Start);
  capacity.release();
  assert_eq!((capacity.taken(), capacity.admit(0)), (0, CapacityVerdict::Start));
}

#[test]
fn a_handler_without_a_limit_counts_nothing() {
  let mut capacity = SelectorCapacity::new(None);
  assert_eq!([0, 5].map(|retries| capacity.admit(retries)), [CapacityVerdict::Start; 2]);
  capacity.release();
  assert_eq!((capacity.taken(), capacity.is_limited()), (0, false));
}

#[test]
fn a_limit_of_zero_refuses_everything() {
  let mut capacity = SelectorCapacity::new(Some(0));
  assert_eq!(
    [0, u32::MAX].map(|retries| capacity.admit(retries)),
    [CapacityVerdict::Refuse, CapacityVerdict::Retry(u32::MAX - 1)]
  );
}
