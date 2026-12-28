// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `VersionSpec.scala`, and what `Version.scala` does beyond it.

use std::{
  cmp::Ordering::{self, *},
  hash::{BuildHasher, RandomState},
};

use fraktor_cluster_kernel_domain::app_version::{AppVersion, AppVersionError};

fn version(text: &str) -> AppVersion {
  AppVersion::parse(text).unwrap_or_else(|error| panic!("{text}: {error}"))
}

fn check(cases: &[(&str, Ordering, &str)]) {
  for (left, order, right) in cases {
    let (a, b) = (version(left), version(right));
    assert_eq!(a.compare(&b), *order, "{left} and {right}");
    assert_eq!(b.compare(&a), order.reverse(), "{right} and {left}");
    assert_eq!(a == b, *order == Equal, "{left} == {right}");
  }
}

fn refuse(error: AppVersionError, texts: &[&str]) {
  for text in texts {
    assert_eq!(AppVersion::parse(text).unwrap_err(), error, "{text}");
  }
}

/// Lines 23-30.
#[test]
fn compare_3_digit_version() {
  check(&[
    ("1.2.3", Equal, "1.2.3"),
    ("1.2.4", Greater, "1.2.3"),
    ("3.2.1", Greater, "1.2.3"),
    ("3.2.1", Less, "3.3.1"),
    ("3.2.0", Less, "3.2.1"),
  ]);
}

/// Lines 32-34.
#[test]
fn not_support_more_than_3_digits_version() {
  refuse(AppVersionError::UnsupportedParts, &["1.2.3.1"]);
}

/// Lines 36-43.
#[test]
fn compare_2_digit_version() {
  check(&[
    ("1.2", Equal, "1.2"),
    ("1.2", Equal, "1.2.0"),
    ("1.2", Less, "1.3"),
    ("1.2.1", Greater, "1.2"),
    ("2.4", Greater, "2.3"),
    ("3.2", Less, "3.2.7"),
  ]);
}

/// Lines 45-54.
#[test]
fn compare_single_digit_version() {
  check(&[
    ("1", Equal, "1"),
    ("1", Equal, "1.0"),
    ("1", Equal, "1.0.0"),
    ("1", Less, "2"),
    ("3", Greater, "2"),
    ("2b", Greater, "2a"),
    ("2020-09-07", Greater, "2020-08-30"),
  ]);
}

/// Lines 56-65.
#[test]
fn compare_extra() {
  check(&[
    ("1.2.3-M1", Equal, "1.2.3-M1"),
    ("1.2-M1", Equal, "1.2-M1"),
    ("1.2.0-M1", Equal, "1.2-M1"),
    ("1.2.3-M1", Less, "1.2.3-M2"),
    ("1.2-M1", Less, "1.2.0"),
    ("1.2.0-M1", Less, "1.2.0"),
  ]);
}

/// Lines 67-76.
#[test]
fn require_digits() {
  refuse(AppVersionError::InvalidNumber, &["1.x.3", "1.2x.3", "1.2.x", "1.2.3x", "x.3", "1.x", "1.2x"]);
}

/// Lines 78-93.
#[test]
fn compare_dynver_format() {
  check(&[
    ("1.0.10+3-1234abcd", Less, "1.0.11"),
    ("1.0.10+3-1234abcd", Less, "1.0.10+10-1234abcd"),
    ("1.2+3-1234abcd", Less, "1.2+10-1234abcd"),
    ("1.0.0+3-1234abcd+20140707-1030", Less, "1.0.0+3-1234abcd+20140707-1130"),
    ("0.0.0+3-2234abcd", Less, "0.0.0+4-1234abcd"),
    ("HEAD+20140707-1030", Less, "HEAD+20140707-1130"),
    ("1.0.10-3-1234abcd", Less, "1.0.10-10-1234abcd"),
    ("1.0.0-3-1234abcd+20140707-1030", Less, "1.0.0-3-1234abcd+20140707-1130"),
    ("1.0.10+3a-1234abcd", Less, "1.0.10+3b-1234abcd"),
  ]);
}

/// Lines 95-103.
#[test]
fn compare_extra_without_digits() {
  check(&[
    ("foo", Equal, "foo"),
    ("foo", Less, "1.2.3"),
    ("foo", Greater, "bar"),
    ("1-foo", Greater, "01-foo"),
    ("1-foo", Greater, "02-foo"),
  ]);
}

/// `Version.scala:130-136`: after two numbers the count of commits is the third number, not the fourth.
#[test]
fn a_count_of_commits_takes_the_next_number() {
  check(&[
    ("1.2+3-1234abcd", Greater, "1.2.1"),
    ("1.2+3-1234abcd", Less, "1.2.4"),
    ("1.2.0+3-1234abcd", Less, "1.2.1"),
  ]);
}

/// `Version.scala:108-148`: Scala's `split` drops empty parts at the end and no others.
#[test]
fn dots_at_the_end_do_not_count() {
  check(&[("1.2.", Equal, "1.2"), ("1.2.3..", Equal, "1.2.3"), ("foo.", Equal, "foo")]);
  refuse(AppVersionError::Empty, &[""]);
  refuse(AppVersionError::UnsupportedParts, &[".", "...", "1.2.3.4.5"]);
  refuse(AppVersionError::InvalidNumber, &[".1", "1..3"]);
}

/// `Version.scala:57-103`: what `String.toInt` accepts, and a count of commits that is no number.
#[test]
fn numbers_are_32_bit_integers() {
  check(&[
    ("2147483647.0", Greater, "2147483646.9"),
    ("+1.2", Equal, "1.2"),
    ("-1.2", Less, "0.0"),
    ("1.2-", Equal, "1.2"),
    ("1.2+99999999999-a", Less, "1.2"),
    ("1.2+99999999999-a", Less, "1.2+1-a"),
    ("99999999999", Less, "0"),
    ("\u{0661}.\u{FF12}", Equal, "1.2"),
    ("-2147483648.0", Equal, "-02147483648.0"),
    ("0000000000001.2", Equal, "1.2"),
    ("\u{0661}-foo", Less, "1.2"),
    ("1.2+\u{0663}-a", Equal, "1.2+3-a"),
  ]);
  refuse(AppVersionError::InvalidNumber, &["2147483648.0", "1.2147483648", "+.1", "1.-2", "\u{1D7CF}.2", "1. 2"]);
  refuse(AppVersionError::InvalidNumber, &["-2147483649.0", "+.0", "-.0", "--1.0", "1.+", "1.2.--3"]);
}

/// `Version.scala:163`: the difference wraps, so the order is not transitive with negative numbers.
#[test]
fn a_difference_of_numbers_wraps() {
  check(&[("-2.0", Less, "0.0"), ("0.0", Less, "2147483647.0"), ("2147483647.0", Less, "-2.0")]);
}

/// `String.compareTo` compares UTF-16 code units.
#[test]
fn texts_compare_by_utf_16_code_units() {
  check(&[("\u{10000}", Less, "\u{FFFD}"), ("ab", Less, "abc")]);
}

#[test]
fn equal_versions_have_one_hash_and_keep_their_texts() {
  let hasher = RandomState::new();
  let (short, long) = (version("1.2"), version("1.2.0"));
  assert_eq!(hasher.hash_one(&short), hasher.hash_one(&long));
  assert_eq!((short.to_string(), long.as_str()), ("1.2".to_owned(), "1.2.0"));
  assert_eq!(AppVersion::default(), version("0.0.0"));
  assert_eq!(AppVersion::default().as_str(), "0.0.0");
}
