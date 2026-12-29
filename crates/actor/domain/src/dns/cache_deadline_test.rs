// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Tests of `CacheDeadline`, over the times around each deadline.

use super::super::CacheLifetime;

#[test]
fn an_entry_is_live_before_its_deadline_and_not_at_it() {
  for (deadline, until) in
    [(CacheLifetime::Millis(5000).deadline(0), 5000), (CacheLifetime::Forever.deadline(0), i64::MAX)]
  {
    assert!(deadline.is_live_at(i64::MIN));
    assert!(deadline.is_live_at(until - 1));
    assert!(!deadline.is_live_at(until));
  }
}

#[test]
fn deadlines_are_ordered_by_time() {
  let never = CacheLifetime::Never.deadline(0);
  let zero = CacheLifetime::Millis(0).deadline(0);
  let short = CacheLifetime::Millis(1).deadline(0);
  assert!(never < zero && zero < short && short < CacheLifetime::Forever.deadline(0));
  assert_eq!(short, CacheLifetime::Millis(0).deadline(1), "the way to a deadline does not matter");
}
