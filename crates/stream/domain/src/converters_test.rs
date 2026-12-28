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

use super::{OutputStreamPermits, PermitAcquisition};

#[test]
fn permits_are_given_until_none_is_free() {
  let (one_left, first) = OutputStreamPermits::new(2).acquire();
  let (none_left, second) = one_left.acquire();
  assert_eq!((first, second), (PermitAcquisition::Acquired, PermitAcquisition::Acquired));
  assert_eq!(none_left.acquire(), (none_left, PermitAcquisition::Exhausted));
  assert_eq!(none_left.release(), one_left);
}

#[test]
fn an_empty_pool_gives_its_first_permit_after_a_release() {
  let empty = OutputStreamPermits::new(0);
  assert_eq!(empty.acquire(), (empty, PermitAcquisition::Exhausted));
  assert_eq!(empty.release().acquire(), (empty, PermitAcquisition::Acquired));
}

#[test]
fn a_stopped_stage_gives_no_permit_and_takes_none_back() {
  for available in [0, 1, usize::MAX] {
    let stopped = OutputStreamPermits::new(available).stop();
    assert_eq!(stopped.acquire(), (stopped, PermitAcquisition::Detached));
    assert_eq!(stopped.release(), stopped);
    assert_eq!(stopped.stop(), stopped);
  }
}

#[test]
fn a_release_at_the_maximum_does_not_overflow() {
  let full = OutputStreamPermits::new(usize::MAX);
  assert_eq!(full.release(), full);
  assert_eq!(OutputStreamPermits::new(usize::MAX - 1).release(), full);
}
