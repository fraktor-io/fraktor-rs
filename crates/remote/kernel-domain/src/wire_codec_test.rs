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

use super::{CompressionTableVersion, SelectionPatternTag, SystemMessageTag, WireDuration, WireDurationUnit};

const INT64_MAX: u64 = i64::MAX as u64;

/// `WireFormats.proto:155-161`, with the length of `java.util.concurrent.TimeUnit` in nanoseconds.
const UNITS: [(WireDurationUnit, u64, u128); 7] = [
  (WireDurationUnit::Nanoseconds, 1, 1),
  (WireDurationUnit::Microseconds, 2, 1_000),
  (WireDurationUnit::Milliseconds, 3, 1_000_000),
  (WireDurationUnit::Seconds, 4, 1_000_000_000),
  (WireDurationUnit::Minutes, 5, 60_000_000_000),
  (WireDurationUnit::Hours, 6, 3_600_000_000_000),
  (WireDurationUnit::Days, 7, 86_400_000_000_000),
];

/// `SystemMessageFormats.proto:27-36`.
const SYSTEM_MESSAGES: [(SystemMessageTag, u64); 10] = [
  (SystemMessageTag::Create, 0),
  (SystemMessageTag::Recreate, 1),
  (SystemMessageTag::Suspend, 2),
  (SystemMessageTag::Resume, 3),
  (SystemMessageTag::Terminate, 4),
  (SystemMessageTag::Supervise, 5),
  (SystemMessageTag::Watch, 6),
  (SystemMessageTag::Unwatch, 7),
  (SystemMessageTag::Failed, 8),
  (SystemMessageTag::DeathWatchNotification, 9),
];

/// `ContainerFormats.proto:32-34`.
const PATTERNS: [(SelectionPatternTag, u64); 3] =
  [(SelectionPatternTag::Parent, 0), (SelectionPatternTag::ChildName, 1), (SelectionPatternTag::ChildPattern, 2)];

#[test]
fn units_have_the_numbers_and_lengths_of_the_wire() {
  for (unit, raw, nanos) in UNITS {
    assert_eq!(WireDurationUnit::from_wire(raw), Some(unit));
    assert_eq!(unit.to_wire(), raw);
    assert_eq!(unit.nanos(), nanos);
  }
  for raw in [0, 8, 1 << 32 | 1, u64::MAX] {
    assert_eq!(WireDurationUnit::from_wire(raw), None);
  }
}

#[test]
fn a_length_is_written_in_the_largest_exact_unit() {
  let cases = [
    (0, 0, WireDurationUnit::Days),
    (1, 1, WireDurationUnit::Nanoseconds),
    (999, 999, WireDurationUnit::Nanoseconds),
    (1_000, 1, WireDurationUnit::Microseconds),
    (1_500_000, 1_500, WireDurationUnit::Microseconds),
    (90_000_000_000, 90, WireDurationUnit::Seconds),
    (7_200_000_000_000, 2, WireDurationUnit::Hours),
    (172_800_000_000_000, 2, WireDurationUnit::Days),
    (u128::from(INT64_MAX), i64::MAX, WireDurationUnit::Nanoseconds),
  ];
  for (nanos, value, unit) in cases {
    let length = WireDuration::encode_nanos(nanos);
    assert_eq!(length, Some(WireDuration::new(value, unit)), "{nanos}");
    assert_eq!(length.and_then(WireDuration::decode_to_nanos).map(u128::from), Some(nanos));
  }
}

#[test]
fn the_number_of_units_is_bounded_when_a_length_is_written() {
  assert_eq!(WireDuration::encode_nanos(u128::from(INT64_MAX) + 1), None);
  assert_eq!(WireDuration::encode_nanos(u128::MAX), None);
  // More nanoseconds than an `int64` holds, but not more seconds: written, and refused by the reader.
  let written = WireDuration::encode_nanos(u128::from(INT64_MAX) * 1_000_000_000);
  assert_eq!(written, Some(WireDuration::new(i64::MAX, WireDurationUnit::Seconds)));
  assert_eq!(written.and_then(WireDuration::decode_to_nanos), None);
}

#[test]
fn a_length_that_no_finite_duration_holds_is_refused() {
  for (unit, _, nanos) in UNITS {
    let longest = i64::try_from(u128::from(INT64_MAX) / nanos).expect("at most i64::MAX units");
    let longest_nanos = u64::try_from(longest).expect("not negative") * u64::try_from(nanos).expect("fits u64");
    assert_eq!(WireDuration::new(0, unit).decode_to_nanos(), Some(0));
    assert_eq!(WireDuration::new(longest, unit).decode_to_nanos(), Some(longest_nanos));
    assert_eq!(WireDuration::new(-1, unit).decode_to_nanos(), None);
    assert_eq!(WireDuration::new(i64::MIN, unit).decode_to_nanos(), None);
    if let Some(longer) = longest.checked_add(1) {
      assert_eq!(WireDuration::new(longer, unit).decode_to_nanos(), None);
    }
  }
}

#[test]
fn a_length_keeps_its_value_and_its_unit() {
  let length = WireDuration::new(-3, WireDurationUnit::Hours);
  assert_eq!((length.value(), length.unit()), (-3, WireDurationUnit::Hours));
}

#[test]
fn every_table_version_survives_the_wire() {
  for value in i8::MIN..=i8::MAX {
    let version = CompressionTableVersion::new(value);
    assert_eq!(version.value(), value);
    assert_eq!(CompressionTableVersion::from_wire(version.to_wire()), Some(version));
  }
  // `DisabledVersion` is the `uint32` with the bits of the `int` -1, not a varint of 64 one bits.
  assert_eq!(CompressionTableVersion::new(-1).to_wire(), 0xFFFF_FFFF);
  assert_eq!(CompressionTableVersion::new(i8::MIN).to_wire(), 0xFFFF_FF80);
}

#[test]
fn a_table_version_outside_a_byte_is_refused() {
  for raw in [128, 255, 256, 0x7FFF_FFFF, 0x8000_0000, 0xFFFF_FF7F] {
    assert_eq!(CompressionTableVersion::from_wire(raw), None, "{raw:#x}");
  }
  // Only the low 32 bits are the `int`.
  assert_eq!(CompressionTableVersion::from_wire(u64::MAX), Some(CompressionTableVersion::new(-1)));
  assert_eq!(CompressionTableVersion::from_wire(1 << 32 | 5), Some(CompressionTableVersion::new(5)));
}

#[test]
fn system_messages_have_the_numbers_of_the_wire() {
  for (tag, raw) in SYSTEM_MESSAGES {
    assert_eq!(SystemMessageTag::from_wire(raw), Some(tag));
    assert_eq!(tag.to_wire(), raw);
  }
  for raw in [10, 1 << 32, u64::MAX] {
    assert_eq!(SystemMessageTag::from_wire(raw), None);
  }
}

#[test]
fn selection_patterns_have_the_numbers_of_the_wire() {
  for (tag, raw) in PATTERNS {
    assert_eq!(SelectionPatternTag::from_wire(raw), Some(tag));
    assert_eq!(tag.to_wire(), raw);
  }
  for raw in [3, 1 << 32, u64::MAX] {
    assert_eq!(SelectionPatternTag::from_wire(raw), None);
  }
}
