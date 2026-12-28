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

/// Numeric values that may acknowledge a Classic actor-ref Sink.
#[derive(Clone, Copy, Debug)]
pub enum NumericAck {
  /// Signed Scala integral values and UTF-16 code units.
  Integer(i64),
  /// Raw IEEE binary32 encoding.
  Float(u32),
  /// Raw IEEE binary64 encoding.
  Double(u64),
}

fn round_units(magnitude: u64, unit: u64) -> u64 {
  let q = magnitude / unit;
  let r = magnitude % unit;
  let upper_distance = unit - r;
  if r > upper_distance || (r == upper_distance && q % 2 == 1) {
    q + 1
  } else {
    q
  }
}

fn integer_bits(integer: i64, fraction: u32, exp_width: u32, bias: u64) -> u64 {
  if integer == 0 {
    return 0;
  }
  let sign = u64::from(integer < 0) << (fraction + exp_width);
  let unsigned = integer as u64;
  let magnitude = if integer < 0 { 0u64.wrapping_sub(unsigned) } else { unsigned };
  let exponent = 63 - magnitude.leading_zeros();
  let significand = if exponent <= fraction {
    magnitude << (fraction - exponent)
  } else {
    round_units(magnitude, 1u64 << (exponent - fraction))
  };
  let exponent = u64::from(exponent) + bias + (significand >> (fraction + 1));
  sign | (exponent << fraction) | (significand & ((1u64 << fraction) - 1))
}

fn widen(bits: u32) -> u64 {
  let sign = u64::from(bits >> 31) << 63;
  let exp = (bits >> 23) & 0xff;
  let frac = u64::from(bits & 0x7f_ffff);
  if exp == 0xff {
    return sign | 0x7ff0_0000_0000_0000 | (frac << 29);
  }
  if exp != 0 {
    return sign | ((u64::from(exp) + 896) << 52) | (frac << 29);
  }
  if frac == 0 {
    return sign;
  }
  let top = 63 - frac.leading_zeros();
  sign | ((874 + u64::from(top)) << 52) | ((frac << (52 - top)) & 0x000f_ffff_ffff_ffff)
}

fn equal_bits(left: u64, right: u64, sign_mask: u64, infinity: u64) -> bool {
  let left_magnitude = left & (sign_mask - 1);
  let right_magnitude = right & (sign_mask - 1);
  left_magnitude <= infinity
    && right_magnitude <= infinity
    && (left == right || (left_magnitude == 0 && right_magnitude == 0))
}

impl NumericAck {
  /// Tests equality in the wider Scala numeric type.
  #[must_use]
  pub fn matches(self, other: Self) -> bool {
    match (self, other) {
      | (Self::Integer(a), Self::Integer(b)) => a == b,
      | (Self::Float(a), Self::Float(b)) => equal_bits(u64::from(a), u64::from(b), 1 << 31, 0x7f80_0000),
      | (Self::Double(a), Self::Double(b)) => equal_bits(a, b, 1 << 63, 0x7ff0_0000_0000_0000),
      | (Self::Float(a), Self::Integer(b)) | (Self::Integer(b), Self::Float(a)) => {
        equal_bits(u64::from(a), integer_bits(b, 23, 8, 127), 1 << 31, 0x7f80_0000)
      },
      | (Self::Double(a), Self::Integer(b)) | (Self::Integer(b), Self::Double(a)) => {
        equal_bits(a, integer_bits(b, 52, 11, 1023), 1 << 63, 0x7ff0_0000_0000_0000)
      },
      | (Self::Double(a), Self::Float(b)) | (Self::Float(b), Self::Double(a)) => {
        equal_bits(a, widen(b), 1 << 63, 0x7ff0_0000_0000_0000)
      },
    }
  }
}
