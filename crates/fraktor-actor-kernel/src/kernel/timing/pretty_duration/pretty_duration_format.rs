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

//! The `%g` formatting of Java's `Formatter`, rebuilt from core pieces.
//!
//! Java's `%g` rounds the *shortest* decimal digits of the value (the
//! digits `Double.toString` produces) with HALF_UP. Rounding the exact
//! binary value instead gives different results, for example 1.0005 with
//! precision 4 becomes `1.001` in Java and `1.000` from the exact value.
//! The steps here are: take the shortest digits from core's `{:e}`, round
//! them HALF_UP to the precision, choose the decimal or exponential form
//! from the exponent *after* rounding, and write the exponent in Java's
//! form (`e+04`, signed, at least two digits).

use alloc::{format, string::String, vec::Vec};

/// Formats a non-negative finite `value` like Java's `%.<precision>g`.
use alloc::vec;
pub(crate) fn format_g(value: f64, precision: usize) -> String {
  if value == 0.0 {
    let digits = vec![b'0'; precision];
    return render(&digits, 0, precision);
  }

  // The shortest digits and the exponent of the first digit. `{:e}` writes
  // values like `1.0005e3` or `9e0`; durations formatted here are at least
  // 1 in their chosen unit, but the code below keeps negative exponents
  // working as well.
  let scientific = format!("{value:e}");
  let (mantissa, exponent_text) = scientific.split_once('e').unwrap_or((scientific.as_str(), "0"));
  let exponent = decimal_exponent(exponent_text);
  let digits: Vec<u8> = mantissa.bytes().filter(|byte| *byte != b'.').collect();
  let (digits, exponent) = round_digits(digits, exponent, precision);

  render(&digits, exponent, precision)
}

/// Rounds the shortest decimal `digits` to `precision` digits HALF_UP,
/// carrying into `exponent` when the rounding overflows the leading digit.
fn round_digits(mut digits: Vec<u8>, mut exponent: i32, precision: usize) -> (Vec<u8>, i32) {
  if digits.len() <= precision {
    digits.resize(precision, b'0');
    return (digits, exponent);
  }
  let dropped = digits[precision];
  digits.truncate(precision);
  // HALF_UP on the shortest digits: a dropped part starting at 5 or more
  // rounds up, whatever follows it.
  if dropped >= b'5' {
    round_up(&mut digits, &mut exponent, precision);
  }
  (digits, exponent)
}

/// Adds one to `precision` digits in place, carrying leftward; an overflow
/// inserts a leading `1` and advances `exponent`.
fn round_up(digits: &mut Vec<u8>, exponent: &mut i32, precision: usize) {
  let mut index = precision;
  loop {
    if index == 0 {
      digits.insert(0, b'1');
      digits.truncate(precision);
      *exponent += 1;
      return;
    }
    index -= 1;
    if digits[index] == b'9' {
      digits[index] = b'0';
    } else {
      digits[index] += 1;
      return;
    }
  }
}

/// Renders exactly `precision` significant `digits`, whose first digit has
/// decimal exponent `exponent`, in Java's `%g` form.
fn render(digits: &[u8], exponent: i32, precision: usize) -> String {
  let digits_text_string: String = digits.iter().copied().map(char::from).collect();
  let digits_text = digits_text_string.as_str();
  if exponent < -4 || exponent >= precision as i32 {
    return render_exponential(digits_text, exponent, precision);
  }
  render_fixed(digits_text, exponent, precision)
}

/// Renders `precision` significant digits in Java's exponential form: one
/// digit, then the rest after a point (unless the precision is 1), then `e`,
/// a sign, and at least two exponent digits.
fn render_exponential(digits_text: &str, exponent: i32, precision: usize) -> String {
  let mut out = String::new();
  out.push(digits_text.as_bytes()[0] as char);
  if precision > 1 {
    out.push('.');
    out.push_str(&digits_text[1..]);
  }
  out.push('e');
  out.push(if exponent < 0 { '-' } else { '+' });
  let magnitude = exponent.unsigned_abs();
  if magnitude < 10 {
    out.push('0');
  }
  out.push_str(&format!("{magnitude}"));
  out
}

/// Renders exactly `precision` significant digits in fixed decimal form.
fn render_fixed(digits_text: &str, exponent: i32, precision: usize) -> String {
  let point = exponent + 1;
  if point <= 0 {
    return render_leading_fraction(digits_text, -point);
  }
  if point as usize >= precision {
    return render_padded_integer(digits_text, point as usize - precision);
  }
  let point = point as usize;
  let mut out = String::from(&digits_text[..point]);
  out.push('.');
  out.push_str(&digits_text[point..]);
  out
}

/// Renders a value below 1 with `leading_zeros` zeros after the decimal point.
fn render_leading_fraction(digits_text: &str, leading_zeros: i32) -> String {
  let mut out = String::from("0.");
  for _ in 0..leading_zeros {
    out.push('0');
  }
  out.push_str(digits_text);
  out
}

/// Renders an integer by appending `trailing_zeros` zeros.
fn render_padded_integer(digits_text: &str, trailing_zeros: usize) -> String {
  let mut out = String::from(digits_text);
  for _ in 0..trailing_zeros {
    out.push('0');
  }
  out
}

/// The value of an exponent that `{:e}` writes: an optional `-`, then
/// decimal digits.
fn decimal_exponent(text: &str) -> i32 {
  let (sign, digits) = match text.strip_prefix('-') {
    | Some(digits) => (-1, digits),
    | None => (1, text),
  };
  sign * digits.bytes().fold(0_i32, |value, digit| value * 10 + i32::from(digit.wrapping_sub(b'0')))
}
