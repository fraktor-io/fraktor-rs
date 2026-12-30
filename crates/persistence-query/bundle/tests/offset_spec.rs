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

//! `OffsetSpec.scala:23-47`.

use fraktor_actor as _;
use fraktor_persistence_port::read_journal::ReadJournalOffset;
use fraktor_persistence_query::Offset;

fn time_based(uuid: &str) -> Offset {
  Offset::try_from(ReadJournalOffset::TimeBasedUuid(uuid.into())).expect("a time-based UUID")
}

/// What `java.util.UUID#timestamp` returns: the groups hold the low, the middle, and the version with the high bits.
fn timestamp(uuid: &str) -> u64 {
  let groups: Vec<&str> = uuid.split('-').collect();
  let digits = format!("{}{}{}", &groups[2][1..], groups[1], groups[0]);
  u64::from_str_radix(&digits, 16).expect("hexadecimal digits")
}

fn sorted<const N: usize>(mut offsets: [Offset; N]) -> [Offset; N] {
  offsets.sort_by(|a, b| a.partial_cmp(b).expect("offsets of one kind"));
  offsets
}

/// `OffsetSpec.scala:27-36`.
#[test]
fn time_based_uuid_offsets_are_ordered_correctly() {
  let uuids = [
    "49225740-2019-11ea-a752-ffae2393b6e4", // 2019-12-16T15:32:36.148Z
    "91be23d0-2019-11ea-a752-ffae2393b6e4", // 2019-12-16T15:34:37.965Z
    "91f95810-2019-11ea-a752-ffae2393b6e4", // 2019-12-16T15:34:38.353Z
  ];
  assert!(timestamp(uuids[0]) < timestamp(uuids[1]));
  assert!(timestamp(uuids[1]) < timestamp(uuids[2]));
  let [first, second, third] = uuids.map(time_based);
  let expected = [first.clone(), second.clone(), third.clone()];
  assert_eq!(sorted([second.clone(), first.clone(), third.clone()]), expected);
  assert_eq!(sorted([third, second, first]), expected);
}

/// `OffsetSpec.scala:41-44`. The original shuffles at random, and this runs every order of the three.
#[test]
fn sequence_offsets_are_ordered_correctly() {
  for order in [[1, 2, 3], [1, 3, 2], [2, 1, 3], [2, 3, 1], [3, 1, 2], [3, 2, 1]] {
    assert_eq!(sorted(order.map(Offset::Sequence)), [1, 2, 3].map(Offset::Sequence), "{order:?}");
  }
}
