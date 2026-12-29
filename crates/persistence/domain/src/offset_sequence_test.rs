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

use super::OffsetSequence;

#[test]
fn a_write_gets_the_next_offsets() {
  let (first, after) = OffsetSequence::START.reserve(1).unwrap();
  assert_eq!((first, after.last()), (1, 1));
  let (first, after) = after.reserve(3).unwrap();
  assert_eq!((first, after.last()), (2, 4));
  assert_eq!(after.reserve(0), None);
}

#[test]
fn the_highest_offset_is_the_last_one() {
  let almost = OffsetSequence::new(u64::MAX - 2);
  assert_eq!(almost.reserve(2), Some((u64::MAX - 1, OffsetSequence::new(u64::MAX))));
  assert_eq!(almost.reserve(3), None);
  assert_eq!(OffsetSequence::new(u64::MAX).reserve(1), None);
  assert_eq!(OffsetSequence::START.reserve(u64::MAX), Some((1, OffsetSequence::new(u64::MAX))));
}

#[test]
fn a_recovered_offset_never_lowers_the_sequence() {
  assert_eq!(OffsetSequence::START.recover(7).recover(3), OffsetSequence::new(7));
}

#[test]
fn a_query_stops_below_the_lowest_open_write() {
  let sequence = OffsetSequence::new(5);
  assert_eq!(sequence.visible(None), 5);
  assert_eq!(sequence.visible(Some(5)), 4);
  assert_eq!(sequence.visible(Some(1)), 0);
  assert_eq!(sequence.visible(Some(0)), 0);
  assert_eq!(sequence.visible(Some(6)), 5);
  assert_eq!(OffsetSequence::START.visible(None), 0);
}
