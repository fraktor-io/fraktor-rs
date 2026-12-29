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

//! What the spelling of a number in a configuration is read as.

#[cfg(test)]
#[path = "number_spelling_test.rs"]
mod tests;

/// How a configuration reads the characters of a number.
///
/// `Config` keeps a number as it was written (`getString` answers `1.50` for `1.50`), and compares what it reads
/// from it. Observed on the published `com.typesafe:config:1.4.9`: `.5`, `NaN` and `inf` are texts, while `-.5`,
/// `5.` and `007` are numbers.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum NumberSpelling {
  /// An integer. It is a text all the same when it does not fit in 64 bits.
  Integer,
  /// A number with a fraction or an exponent, which is read as a double.
  Decimal,
  /// A text, since no number starts like this.
  Text,
}

impl NumberSpelling {
  /// Tells how `spelling` is read, from its first character and from whether a `.`, an `e` or an `E` is in it.
  #[must_use]
  pub const fn scan(spelling: &[u8]) -> Self {
    if spelling.is_empty() || !Self::starts_number(spelling[0]) {
      return Self::Text;
    }
    let mut index = 0;
    while index < spelling.len() {
      if Self::marks_decimal(spelling[index]) {
        return Self::Decimal;
      }
      index += 1;
    }
    Self::Integer
  }

  const fn starts_number(byte: u8) -> bool {
    byte == b'-' || (byte >= b'0' && byte <= b'9')
  }

  const fn marks_decimal(byte: u8) -> bool {
    byte == b'.' || byte == b'e' || byte == b'E'
  }
}
