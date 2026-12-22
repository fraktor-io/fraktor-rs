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

//! Unit tests for [`ActorPathUid`](super::ActorPathUid).

use super::ActorPathUid;

#[test]
fn parses_valid_signed_32bit_uids() {
  assert_eq!(ActorPathUid::parse("0"), Some(ActorPathUid::UNDEFINED));
  assert_eq!(ActorPathUid::parse("+0"), Some(ActorPathUid::UNDEFINED));
  assert_eq!(ActorPathUid::parse("-0"), Some(ActorPathUid::UNDEFINED));
  assert_eq!(ActorPathUid::parse("1"), Some(ActorPathUid::new(1)));
  assert_eq!(ActorPathUid::parse("+1"), Some(ActorPathUid::new(1)));
  assert_eq!(ActorPathUid::parse("-42"), Some(ActorPathUid::new(-42)));
  assert_eq!(ActorPathUid::parse("007"), Some(ActorPathUid::new(7)));
  assert_eq!(ActorPathUid::parse("2147483647"), Some(ActorPathUid::new(i32::MAX)));
  assert_eq!(ActorPathUid::parse("-2147483648"), Some(ActorPathUid::new(i32::MIN)));
  assert_eq!(ActorPathUid::parse("\u{0661}"), Some(ActorPathUid::new(1)));
  assert_eq!(ActorPathUid::parse("-\u{FF14}\u{FF12}"), Some(ActorPathUid::new(-42)));
  assert_eq!(ActorPathUid::parse("+\u{0967}\u{0968}"), Some(ActorPathUid::new(12)));
  assert_eq!(ActorPathUid::parse("\u{0660}"), Some(ActorPathUid::UNDEFINED));
}

#[test]
fn rejects_non_numeric_and_out_of_range_uids() {
  for invalid in [
    "",
    "-",
    "+",
    "f",
    "x",
    "1a",
    "a1",
    " 1",
    "1 ",
    "2147483648",
    "-2147483649",
    "9999999999999999999999",
    "-9999999999999999999999",
    "\u{FF0D}1",
    "\u{FF0B}1",
    "\u{1D7CF}",
    "\u{00B2}",
    "\u{2160}",
  ] {
    assert_eq!(ActorPathUid::parse(invalid), None, "expected None for {invalid:?}");
  }
  assert_eq!(ActorPathUid::parse_bytes(&[0xE0, 0x99, 0xA1]), None);
}

#[test]
fn defined_predicate_distinguishes_zero_from_non_zero() {
  assert!(!ActorPathUid::UNDEFINED.is_defined());
  assert!(ActorPathUid::new(1).is_defined());
  assert!(ActorPathUid::new(-1).is_defined());
  assert!(ActorPathUid::new(i32::MIN).is_defined());
}
