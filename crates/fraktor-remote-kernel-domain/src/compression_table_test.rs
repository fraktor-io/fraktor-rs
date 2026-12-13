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

use super::{CompressionIndex, CountMinBucket, InboundTableVersions, TableSlot, TableVersion};

fn version(value: u8) -> TableVersion {
  TableVersion::new(value).expect("cyclic version")
}

#[test]
fn versions_wrap_after_127() {
  assert_eq!(version(127).next(), TableVersion::FIRST);
  assert_eq!(version(5).next(), version(6));
  for byte in 0..=u8::MAX {
    let expected = (byte <= 127).then_some(byte);
    assert_eq!(TableVersion::new(byte).map(TableVersion::value), expected);
    assert_eq!(TableVersion::from_wire(byte).map(TableVersion::value), expected);
  }
}

#[test]
fn promotion_keeps_three_old_tables() {
  let mut tables = InboundTableVersions::new();
  for _ in 0..126 {
    let next = tables.next_version();
    tables = tables.start_advertisement().expect("idle").confirm(next);
  }
  assert_eq!(tables.active(), version(126));
  assert_eq!(tables.old_versions(), [version(125), version(124), version(123)]);
  assert_eq!(tables.select(version(124)), Some(TableSlot::Old(1)));
  let tables = tables.start_advertisement().expect("idle").confirm(version(127));
  let tables = tables.start_advertisement().expect("idle").confirm(version(0));
  assert_eq!((tables.active(), tables.next_version()), (version(0), version(1)));
  assert_eq!(tables.select(version(127)), Some(TableSlot::Old(0)));
  assert_eq!(tables.select(version(124)), None);
}

#[test]
fn early_frames_promote_and_resends_give_up() {
  let advertising = InboundTableVersions::new().start_advertisement().expect("idle");
  assert_eq!(advertising.start_advertisement(), None);
  assert_eq!(advertising.confirm(version(2)), advertising);
  let (promoted, slot) = advertising.resolve(version(1));
  assert_eq!((promoted.active(), promoted.is_advertising(), slot), (version(1), false, Some(TableSlot::Active)));
  let mut retried = advertising;
  for resends in 1..=3 {
    retried = retried.on_resend_tick();
    assert_eq!((retried.resends(), retried.is_advertising()), (resends, true));
  }
  assert_eq!(retried.on_resend_tick().active(), version(1));
}

#[test]
fn indices_and_buckets_stay_in_range() {
  assert_eq!(CompressionIndex::lookup(1, 2), Some(1));
  assert_eq!(CompressionIndex::lookup(2, 2), None);
  assert!(CompressionIndex::is_gapless(&[0, 1, 2]));
  assert!(!CompressionIndex::is_gapless(&[0, 2]));
  assert!(!CompressionIndex::is_gapless(&[1]));
  for row in 0..16 {
    assert!(CountMinBucket::index(i32::MAX, i32::MIN, row, 1024) < 1024);
  }
  assert_eq!(CountMinBucket::index(-1, 0, 0, 1024), 1023);
}
