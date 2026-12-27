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

use alloc::{string::String, vec::Vec};

use super::{version_parts::VersionParts, AppVersionError};

/// The zero of each run of ten decimal digits (general category `Nd`) in the Basic Multilingual Plane. A version may
/// use all of them, because upstream reads its numbers with `Char.isDigit` and `String.toInt`.
const ZEROS: [u32; 37] = [
  0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66, 0x0DE6,
  0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
  0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

/// Reads a version (`Version.scala:105-152`).
pub(super) fn parse(text: &str) -> Result<VersionParts, AppVersionError> {
  if text.is_empty() {
    return Err(AppVersionError::Empty);
  }
  // Empty parts at the end do not count, as in Scala's `split`.
  let text = text.trim_end_matches('.');
  let parts: Vec<&str> = text.split('.').collect();
  match parts[..] {
    | [""] => Err(AppVersionError::UnsupportedParts),
    | [only] => Ok(parse_only(only)),
    | [first, last] => {
      let (second, third, rest) = parse_last(last)?;
      Ok(VersionParts { first: parse_int(first)?, second, third, fourth: 0, rest: units(rest) })
    },
    | [first, second, last] => {
      let (third, fourth, rest) = parse_last(last)?;
      Ok(VersionParts { first: parse_int(first)?, second: parse_int(second)?, third, fourth, rest: units(rest) })
    },
    | _ => Err(AppVersionError::UnsupportedParts),
  }
}

/// A text without a dot is a number or has no meaning beyond its characters (`Version.scala:111-129`).
fn parse_only(text: &str) -> VersionParts {
  let number = if starts_with_digit(text) { parse_int(text).ok() } else { None };
  match number {
    | Some(first) => VersionParts { first, ..VersionParts::default() },
    | None => VersionParts { rest: units(text), ..VersionParts::default() },
  }
}

/// Reads the last part, for example `2`, `2-SNAPSHOT` or `2+10-1234abcd` (`Version.scala:57-103`).
fn parse_last(text: &str) -> Result<(i32, i32, &str), AppVersionError> {
  let Some((number, rest)) = text.split_once(['-', '+']) else {
    return Ok((parse_int(text)?, 0, ""));
  };
  let number = parse_int(number)?;
  let commits = if starts_with_digit(rest) { rest.split_once('-') } else { None };
  Ok(match commits.map(|(commits, rest)| (parse_int(commits), rest)) {
    | Some((Ok(commits), rest)) => (number, commits, rest),
    | _ => (number, 0, rest),
  })
}

/// Reads a 32-bit number with an optional sign.
fn parse_int(text: &str) -> Result<i32, AppVersionError> {
  let ascii: Option<String> = text
    .char_indices()
    .map(|(index, char)| match char {
      | '+' | '-' if index == 0 => Some(char),
      | _ => decimal_digit(char).and_then(|digit| char::from_digit(digit, 10)),
    })
    .collect();
  ascii.and_then(|number| number.parse().ok()).ok_or(AppVersionError::InvalidNumber)
}

fn starts_with_digit(text: &str) -> bool {
  text.chars().next().and_then(decimal_digit).is_some()
}

fn decimal_digit(char: char) -> Option<u32> {
  ZEROS.iter().map(|zero| u32::from(char).wrapping_sub(*zero)).find(|digit| *digit < 10)
}

fn units(text: &str) -> Vec<u16> {
  text.encode_utf16().collect()
}
