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

use alloc::vec::Vec;

use super::{version_parts::VersionParts, AppVersionError};

const DOT: u16 = 0x2E;
const PLUS: u16 = 0x2B;
const MINUS: u16 = 0x2D;

/// The zero of each run of ten decimal digits (general category `Nd`) in the Basic Multilingual Plane. A version may
/// use all of them, because upstream reads its numbers with `Char.isDigit` and `String.toInt`.
const ZEROS: [u16; 37] = [
  0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66, 0x0DE6,
  0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
  0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

/// Reads a version (`Version.scala:105-152`).
pub(super) fn parse(text: &str) -> Result<VersionParts, AppVersionError> {
  let units: Vec<u16> = text.encode_utf16().collect();
  parse_units(&units)
}

/// Reads the UTF-16 code units of a version, which are the characters that upstream reads.
fn parse_units(text: &[u16]) -> Result<VersionParts, AppVersionError> {
  if text.is_empty() {
    return Err(AppVersionError::Empty);
  }
  // Empty parts at the end do not count, as in Scala's `split`.
  let (text, _) = text.split_at(length_without_last_dots(text));
  if text.is_empty() {
    return Err(AppVersionError::UnsupportedParts);
  }
  let Some((first, others)) = cut(text, index_of(text, DOT)) else {
    return Ok(parse_only(text));
  };
  let Some((second, last)) = cut(others, index_of(others, DOT)) else {
    return parse_two(first, others);
  };
  if index_of(last, DOT) < last.len() {
    return Err(AppVersionError::UnsupportedParts);
  }
  parse_three(first, second, last)
}

/// A text without a dot is a number or has no meaning beyond its characters (`Version.scala:111-129`).
fn parse_only(text: &[u16]) -> VersionParts {
  if starts_with_digit(text) {
    if let Ok(first) = parse_int(text) {
      return VersionParts { first, second: 0, third: 0, fourth: 0, rest: Vec::new() };
    }
  }
  VersionParts { first: 0, second: 0, third: 0, fourth: 0, rest: text.to_vec() }
}

/// For example `1.2` or `1.2+10-1234abcd` (`Version.scala:130-137`).
fn parse_two(first: &[u16], last: &[u16]) -> Result<VersionParts, AppVersionError> {
  match (parse_int(first), parse_last(last)) {
    | (Ok(first), Ok((second, third, rest))) => {
      Ok(VersionParts { first, second, third, fourth: 0, rest: rest.to_vec() })
    },
    | _ => Err(AppVersionError::InvalidNumber),
  }
}

/// For example `1.2.3` or `1.2.3+10-1234abcd` (`Version.scala:138-145`).
fn parse_three(first: &[u16], second: &[u16], last: &[u16]) -> Result<VersionParts, AppVersionError> {
  match (parse_int(first), parse_int(second), parse_last(last)) {
    | (Ok(first), Ok(second), Ok((third, fourth, rest))) => {
      Ok(VersionParts { first, second, third, fourth, rest: rest.to_vec() })
    },
    | _ => Err(AppVersionError::InvalidNumber),
  }
}

/// Reads the last part, for example `2`, `2-SNAPSHOT` or `2+10-1234abcd` (`Version.scala:57-103`).
fn parse_last(text: &[u16]) -> Result<(i32, i32, &[u16]), AppVersionError> {
  let (minus, plus) = (index_of(text, MINUS), index_of(text, PLUS));
  match cut(text, if minus < plus { minus } else { plus }) {
    | Some((number, rest)) => match parse_int(number) {
      | Ok(number) => {
        let (commits, rest) = parse_commits(rest);
        Ok((number, commits, rest))
      },
      | Err(error) => Err(error),
    },
    | None => match parse_int(text) {
      | Ok(number) => Ok((number, 0, &[])),
      | Err(error) => Err(error),
    },
  }
}

/// Reads the count of commits in the format of `sbt-dynver`, or zero without one (`Version.scala:75-92`).
fn parse_commits(text: &[u16]) -> (i32, &[u16]) {
  if starts_with_digit(text) {
    if let Some((commits, rest)) = cut(text, index_of(text, MINUS)) {
      if let Ok(commits) = parse_int(commits) {
        return (commits, rest);
      }
    }
  }
  (0, text)
}

/// Reads a 32-bit number with an optional sign.
fn parse_int(text: &[u16]) -> Result<i32, AppVersionError> {
  if text.is_empty() {
    return Err(AppVersionError::InvalidNumber);
  }
  if text[0] == MINUS {
    parse_digits(text.split_at(1).1, true)
  } else if text[0] == PLUS {
    parse_digits(text.split_at(1).1, false)
  } else {
    parse_digits(text, false)
  }
}

fn parse_digits(text: &[u16], negative: bool) -> Result<i32, AppVersionError> {
  if text.is_empty() {
    return Err(AppVersionError::InvalidNumber);
  }
  let limit = if negative { 2_147_483_648 } else { 2_147_483_647 };
  match parse_magnitude(text, limit) {
    | Ok(magnitude) => Ok(if negative { -magnitude } else { magnitude } as i32),
    | Err(error) => Err(error),
  }
}

/// Reads digits that make a number up to `limit`.
fn parse_magnitude(text: &[u16], limit: i64) -> Result<i64, AppVersionError> {
  let mut number = 0;
  let mut index = 0;
  while index < text.len() {
    let Some(digit) = decimal_digit(text[index]) else {
      return Err(AppVersionError::InvalidNumber);
    };
    number = number * 10 + digit as i64;
    if number > limit {
      return Err(AppVersionError::InvalidNumber);
    }
    index += 1;
  }
  Ok(number)
}

fn starts_with_digit(text: &[u16]) -> bool {
  !text.is_empty() && decimal_digit(text[0]).is_some()
}

fn decimal_digit(unit: u16) -> Option<u16> {
  let mut index = 0;
  while index < ZEROS.len() {
    let zero = ZEROS[index];
    if zero <= unit && unit - zero < 10 {
      return Some(unit - zero);
    }
    index += 1;
  }
  None
}

/// The place of the first `unit`, or the length of the text without one.
fn index_of(text: &[u16], unit: u16) -> usize {
  let mut index = 0;
  while index < text.len() {
    if text[index] == unit {
      return index;
    }
    index += 1;
  }
  index
}

/// What stands before and after the unit at `index`, or nothing when the text ends before it.
fn cut(text: &[u16], index: usize) -> Option<(&[u16], &[u16])> {
  if index < text.len() {
    let (before, others) = text.split_at(index);
    let (_, after) = others.split_at(1);
    Some((before, after))
  } else {
    None
  }
}

fn length_without_last_dots(text: &[u16]) -> usize {
  let mut length = text.len();
  while length > 0 {
    if text[length - 1] != DOT {
      return length;
    }
    length -= 1;
  }
  0
}
