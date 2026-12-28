// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::SettingBound;

#[test]
fn a_bound_admits_the_values_up_to_its_edge() {
  let cases: [(SettingBound, &[u128], &[u128]); 4] = [
    (SettingBound::MoreThan(0), &[1, u128::MAX], &[0]),
    (SettingBound::AtLeast(32), &[32, 33], &[0, 31]),
    (SettingBound::LessThan(20), &[0, 19], &[20, 21]),
    (SettingBound::Within(1, 10), &[1, 10], &[0, 11]),
  ];
  for (bound, admitted, refused) in cases {
    assert!(admitted.iter().all(|value| bound.admits(*value)), "{bound:?}");
    assert!(!refused.iter().any(|value| bound.admits(*value)), "{bound:?}");
  }
}
