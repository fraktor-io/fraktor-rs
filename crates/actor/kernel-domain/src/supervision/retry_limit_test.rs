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

use super::RetryLimit;

#[test]
fn a_zero_limit_forbids_the_first_restart_with_or_without_a_window() {
  let limit = RetryLimit::new(0);
  assert!(limit.forbids_restart());
  assert!(!limit.is_unlimited());
  assert!(!limit.permits(1));
  assert!(limit.for_window().forbids_restart());
}

#[test]
fn a_finite_limit_includes_its_maximum_with_or_without_a_window() {
  let limit = RetryLimit::new(2);
  for allowance in [limit, limit.for_window()] {
    assert_eq!(allowance.maximum(), Some(2));
    assert!(!allowance.forbids_restart());
    assert!(allowance.permits(2));
    assert!(!allowance.permits(3));
  }
}

#[test]
fn an_unlimited_allowance_permits_even_the_largest_count() {
  let limit = RetryLimit::unlimited();
  assert_eq!(limit.maximum(), None);
  assert!(limit.is_unlimited());
  assert!(!limit.forbids_restart());
  assert!(limit.permits(u32::MAX));
}

#[test]
fn a_window_with_no_explicit_limit_allows_only_one_restart() {
  let limit = RetryLimit::unlimited().for_window();
  assert_eq!(limit.maximum(), Some(1));
  assert!(limit.permits(1));
  assert!(!limit.permits(2));
}
