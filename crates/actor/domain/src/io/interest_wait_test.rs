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

//! Unit tests for [`InterestWait`](super::InterestWait).

use crate::io::InterestWait;

#[test]
fn a_readiness_is_told_once_for_each_request() {
  let mut wait = InterestWait::IDLE;
  assert!(!wait.ready(1));
  wait.enable(1);
  assert!(wait.is_enabled());
  assert_eq!([1, 1].map(|op| wait.ready(op)), [true, false]);
  assert!(!wait.is_enabled());
  assert!(!wait.disable());
}

#[test]
fn a_late_readiness_leaves_the_new_request_enabled() {
  let mut wait = InterestWait::IDLE;
  wait.enable(1);
  assert!(wait.disable());
  wait.enable(2);
  assert!(wait.ready(1));
  assert!(wait.is_enabled());
  assert_eq!([1, 3, 2].map(|op| wait.ready(op)), [false, false, true]);
  assert!(!wait.is_enabled());
}

#[test]
fn a_readiness_that_an_other_overtook_is_not_told() {
  let mut wait = InterestWait::IDLE;
  wait.enable(1);
  wait.enable(2);
  assert_eq!([2, 1].map(|op| wait.ready(op)), [true, false]);
}
