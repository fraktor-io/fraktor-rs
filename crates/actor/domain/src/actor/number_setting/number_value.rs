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

//! The value of a number in a configuration.

#[cfg(test)]
#[path = "number_value_test.rs"]
mod tests;

/// What a configuration reads a number as.
///
/// Two numbers of a `Config` are the same when both are the same 64-bit integer, or when neither is one and both
/// are the same double. Observed on the published `com.typesafe:config:1.4.9`, whose `Config.equals` decides
/// `Deploy.equals` (`Deployer.scala:146-156`).
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug))]
pub enum NumberValue {
  /// A number that is written as an integer.
  Integer(i64),
  /// A number that is written with a fraction or an exponent, as the bits of its double.
  Double(u64),
}

impl NumberValue {
  /// The bit of the sign, which is also the first magnitude that no double has.
  const SIGN: u64 = 1 << 63;
  /// The lowest bit of the exponent. The bits below it are the fraction.
  const EXPONENT: u64 = 1 << 52;
  /// The exponent of `1.0`.
  const ONE: u64 = 1023;
  /// The exponent of `2^52`, from which on every double is an integer.
  const NO_FRACTION: u64 = Self::ONE + 52;
  /// The exponent of `2^63`, which no integer of 64 bits has.
  const TOO_LARGE: u64 = Self::ONE + 63;
  /// The magnitude of an infinite double. Every larger one stands for no number.
  const INFINITE: u64 = 2047 << 52;

  /// Whether both are the same number. The bits of a double that is no number are the same as nothing.
  #[must_use]
  pub const fn is_same(self, other: Self) -> bool {
    match (self.whole(), other.whole()) {
      | (Some(left), Some(right)) => left == right,
      | (None, None) => match (self, other) {
        | (Self::Double(left), Self::Double(right)) => left == right && left % Self::SIGN <= Self::INFINITE,
        | _ => false,
      },
      | _ => false,
    }
  }

  /// The integer that this number is, if it is one of 64 bits. A double of `2^63` counts as the largest one,
  /// since that integer has no other double.
  const fn whole(self) -> Option<i64> {
    match self {
      | Self::Integer(number) => Some(number),
      | Self::Double(bits) => {
        let (negative, magnitude) = (bits >= Self::SIGN, bits % Self::SIGN);
        match Self::whole_magnitude(magnitude) {
          | Some(whole) if whole < Self::SIGN => Some(if negative { -(whole as i64) } else { whole as i64 }),
          | Some(_) => Some(if negative { i64::MIN } else { i64::MAX }),
          | None => None,
        }
      },
    }
  }

  /// The integer from zero to `2^63` that the double with these bits is.
  const fn whole_magnitude(magnitude: u64) -> Option<u64> {
    let (exponent, fraction) = (magnitude / Self::EXPONENT, magnitude % Self::EXPONENT);
    let significand = Self::EXPONENT + fraction;
    if magnitude == 0 {
      Some(0)
    } else if exponent < Self::ONE {
      None
    } else if exponent < Self::NO_FRACTION {
      let one = 1 << (Self::NO_FRACTION - exponent);
      if significand % one == 0 {
        Some(significand / one)
      } else {
        None
      }
    } else if exponent < Self::TOO_LARGE {
      Some(significand << (exponent - Self::NO_FRACTION))
    } else if exponent == Self::TOO_LARGE && fraction == 0 {
      Some(Self::SIGN)
    } else {
      None
    }
  }
}
