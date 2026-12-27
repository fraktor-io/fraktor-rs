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

use super::PayloadSizeReport;

/// The maximum after the first message of `size` bytes.
fn maximum_after(size: i32) -> i32 {
  match PayloadSizeReport::of(i32::MIN, None, size) {
    | PayloadSizeReport::First { maximum } => maximum,
    | report => panic!("the first message is logged, got {report:?}"),
  }
}

#[test]
fn only_a_message_that_reaches_the_threshold_is_logged() {
  assert_eq!(PayloadSizeReport::of(1000, None, 999), PayloadSizeReport::Silent);
  assert_eq!(PayloadSizeReport::of(1000, Some(10), 999), PayloadSizeReport::Silent);
  assert_eq!(PayloadSizeReport::of(1000, None, 1000), PayloadSizeReport::First { maximum: 1100 });
  assert_eq!(PayloadSizeReport::of(0, None, 0), PayloadSizeReport::First { maximum: 0 });
}

#[test]
fn only_a_message_above_the_maximum_is_logged_again() {
  assert_eq!(PayloadSizeReport::of(1000, Some(1100), 1099), PayloadSizeReport::Silent);
  assert_eq!(PayloadSizeReport::of(1000, Some(1100), 1100), PayloadSizeReport::Silent);
  assert_eq!(PayloadSizeReport::of(1000, Some(1100), 1101), PayloadSizeReport::NewMaximum { maximum: 1211 });
  assert_eq!(PayloadSizeReport::of(1000, Some(i32::MAX), i32::MAX), PayloadSizeReport::Silent);
}

/// `as` converts like Scala's `toInt`: it cuts the fraction off and stops at the ends of the type.
#[test]
fn the_maximum_is_what_pekko_computes_with_doubles() {
  let limit = 1_952_257_861; // The largest size whose maximum fits an `i32`.
  assert_eq!([limit - 1, limit, limit + 1].map(maximum_after), [i32::MAX - 1, i32::MAX, i32::MAX]);
  let near = [0, limit, i32::MAX - 1000, i32::MIN + 1000].into_iter().flat_map(|size| size - 1000..=size + 1000);
  let spread = (i32::MIN..=i32::MAX).step_by(9973);
  for size in near.chain(spread).chain([i32::MIN, i32::MAX]) {
    assert_eq!(maximum_after(size), (f64::from(size) * 1.1) as i32, "{size}");
  }
}
