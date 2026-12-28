// SPDX-License-Identifier: Apache-2.0

//! Arbitrary-precision exact decimal integer preserving digits outside `i64` range.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  hash::{Hash, Hasher},
};

use fraktor_config_kernel_domain::literal::NumberShape;

const DECIMAL_LIMB_BASE: u64 = 1_000_000_000;

/// Exact decimal integer (`-?[0-9]+`).
///
/// Two integers are equal when their values are, whatever text they were read from.
#[derive(Debug, Clone)]
pub struct BigInt {
  digits: String,
  /// The text that was read, when it is not `digits`.
  spelling: Option<Box<str>>,
}

impl BigInt {
  /// Parses an integer literal. Its digits have no leading zeros, and `-0` has the digits `0`.
  pub fn parse(input: &str) -> Option<Self> {
    match NumberShape::scan(input.as_bytes()) {
      | NumberShape::Integer(n) if n == input.len() => {
        let (sign, digits) = input.strip_prefix('-').map_or(("", input), |digits| ("-", digits));
        let digits = match digits.trim_start_matches('0') {
          | "" => "0".to_string(),
          | significant => [sign, significant].concat(),
        };
        let spelling = (digits != input).then(|| Box::from(input));
        Some(Self { digits, spelling })
      },
      | _ => None,
    }
  }

  /// Returns the canonical decimal digit representation of this integer.
  pub fn as_str(&self) -> &str {
    &self.digits
  }

  /// Returns the integer as it was written, such as `007`.
  pub fn source_text(&self) -> &str {
    self.spelling.as_deref().unwrap_or(&self.digits)
  }

  /// Returns `true` when this exact integer equals the finite IEEE 754 value `raw`.
  pub(crate) fn eq_f64(&self, raw: f64) -> bool {
    if !raw.is_finite() {
      return false;
    }
    if raw == 0.0 {
      return self.digits == "0";
    }
    let bits = raw.to_bits();
    let raw_neg = (bits >> 63) != 0;
    let (self_neg, self_mag) = self.digits.strip_prefix('-').map_or((false, self.digits.as_str()), |rest| (true, rest));
    if raw_neg != self_neg {
      return false;
    }
    let biased_exp = ((bits >> 52) & 0x7ff) as i32;
    if biased_exp == 0 {
      return false;
    }
    let exp = biased_exp - 1023;
    if exp < 0 {
      return false;
    }
    let sig = (1u64 << 52) | (bits & ((1u64 << 52) - 1));
    if exp < 52 {
      let shift = (52 - exp) as u32;
      if (sig & ((1u64 << shift) - 1)) != 0 {
        return false;
      }
      return self_mag == (sig >> shift).to_string();
    }
    if self_mag.len() > 309 {
      return false;
    }
    let shift = (exp - 52) as u32;
    self_mag == format_shifted_u64_decimal(sig, shift)
  }
}

impl PartialEq for BigInt {
  fn eq(&self, other: &Self) -> bool {
    self.digits == other.digits
  }
}

impl Eq for BigInt {}

impl Hash for BigInt {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.digits.hash(state);
  }
}

impl Display for BigInt {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.digits)
  }
}

fn format_shifted_u64_decimal(sig: u64, shift: u32) -> String {
  let mut limbs = Vec::new();
  let mut rem = sig;
  while rem > 0 {
    limbs.push((rem % DECIMAL_LIMB_BASE) as u32);
    rem /= DECIMAL_LIMB_BASE;
  }
  let mut left = shift;
  while left > 0 {
    let step = left.min(29);
    let mut carry = 0u64;
    for limb in &mut limbs {
      let wide = (u64::from(*limb) << step) + carry;
      *limb = (wide % DECIMAL_LIMB_BASE) as u32;
      carry = wide / DECIMAL_LIMB_BASE;
    }
    while carry > 0 {
      limbs.push((carry % DECIMAL_LIMB_BASE) as u32);
      carry /= DECIMAL_LIMB_BASE;
    }
    left -= step;
  }
  let mut out = String::new();
  if let Some((&msd, rest)) = limbs.split_last() {
    out.push_str(&msd.to_string());
    for &limb in rest.iter().rev() {
      out.push_str(&format!("{limb:09}"));
    }
  }
  out
}
