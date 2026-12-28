// SPDX-License-Identifier: Apache-2.0

//! Exact duration and memory-size parsing and conversion over [`ConfigValue`].

use alloc::string::ToString;
use core::time::Duration;

use fraktor_config_kernel_domain::{
  literal::NumberShape,
  text::CharClass,
  units::{DecimalQuantity, DurationUnit, MemorySize, MemoryUnit, UnitError},
};

use crate::{config_error::ConfigError, value::ConfigValue};

const EXP_LIMIT: i128 = 1i128 << 65;

pub(crate) fn to_duration(path: &str, value: &ConfigValue) -> Result<Duration, ConfigError> {
  let nanos = to_duration_u128(path, value)?;
  u64::try_from(nanos / 1_000_000_000)
    .map(|s| Duration::new(s, (nanos % 1_000_000_000) as u32))
    .map_err(|_| bad_val(path, "duration exceeds core::time::Duration range"))
}

pub(crate) fn to_duration_in(path: &str, value: &ConfigValue, target: DurationUnit) -> Result<u64, ConfigError> {
  u64::try_from(to_duration_u128(path, value)? / target.nanos_per_unit())
    .map_err(|_| bad_val(path, "duration exceeds u64 range"))
}

pub(crate) fn to_duration_nanos(path: &str, value: &ConfigValue) -> Result<i128, ConfigError> {
  let (neg, mag) = parse_and_scale(
    path,
    value,
    "duration",
    DurationUnit::Milliseconds,
    DurationUnit::parse,
    DurationUnit::nanos_per_unit,
    None,
  )?;
  if !neg {
    return i128::try_from(mag).map_err(|_| bad_val(path, "duration exceeds i128 nanosecond range"));
  }
  if mag == (i128::MAX as u128) + 1 {
    Ok(i128::MIN)
  } else {
    i128::try_from(mag).map(|v| -v).map_err(|_| bad_val(path, "duration exceeds i128 nanosecond range"))
  }
}

pub(crate) fn to_memory_size(path: &str, value: &ConfigValue) -> Result<MemorySize, ConfigError> {
  let base = MemoryUnit::new(true, 0).map_err(|e| unit_err(path, e))?;
  let (_, bytes) = parse_and_scale(
    path,
    value,
    "memory size",
    base,
    MemoryUnit::parse,
    MemoryUnit::bytes_per_unit,
    Some("negative memory size is not allowed"),
  )?;
  Ok(MemorySize::from_bytes(bytes))
}

pub(crate) fn to_bytes(path: &str, value: &ConfigValue) -> Result<u64, ConfigError> {
  to_memory_size(path, value)?.to_bytes_u64().map_err(|e| unit_err(path, e))
}

fn to_duration_u128(path: &str, value: &ConfigValue) -> Result<u128, ConfigError> {
  let (_, nanos) = parse_and_scale(
    path,
    value,
    "duration",
    DurationUnit::Milliseconds,
    DurationUnit::parse,
    DurationUnit::nanos_per_unit,
    Some("negative duration is not allowed"),
  )?;
  Ok(nanos)
}

fn parse_and_scale<U>(
  path: &str,
  value: &ConfigValue,
  expected: &'static str,
  default_unit: U,
  parse_unit: fn(&[u8]) -> Result<U, UnitError>,
  unit_multiplier: fn(U) -> u128,
  negative_reason: Option<&'static str>,
) -> Result<(bool, u128), ConfigError> {
  let ws = |c: char| matches!(CharClass::classify(c as u32), CharClass::Whitespace | CharClass::Newline);
  match value {
    | ConfigValue::Int(n, _) => {
      let qty = DecimalQuantity::new(*n < 0, n.unsigned_abs() as u128, 0);
      if qty.is_negative() {
        if let Some(reason) = negative_reason {
          return Err(bad_val(path, reason));
        }
      }
      let mag = qty.to_scaled_u128(unit_multiplier(default_unit)).map_err(|e| unit_err(path, e))?;
      Ok((qty.is_negative(), mag))
    },
    | ConfigValue::BigInt(n, _) => scale_decimal_text(path, n.as_str(), unit_multiplier(default_unit), negative_reason),
    | ConfigValue::Double(d, _) => {
      scale_decimal_text(path, &d.get().to_string(), unit_multiplier(default_unit), negative_reason)
    },
    | ConfigValue::String(s, _) => {
      let trimmed = s.trim_matches(ws);
      let mut split = trimmed.len();
      for (idx, ch) in trimmed.char_indices().rev() {
        if ch.is_ascii_alphabetic() || (!ch.is_ascii() && !ws(ch)) {
          split = idx;
        } else {
          break;
        }
      }
      let num_text = trimmed[..split].trim_end_matches(ws);
      validate_decimal_text(path, num_text)?;
      let unit = parse_unit(&trimmed.as_bytes()[split..]).map_err(|e| unit_err(path, e))?;
      scale_decimal_text(path, num_text, unit_multiplier(unit), negative_reason)
    },
    | other => Err(ConfigError::WrongType { path: path.to_string(), expected, actual: other.type_name() }),
  }
}

fn validate_decimal_text(path: &str, text: &str) -> Result<(), ConfigError> {
  match NumberShape::scan(text.as_bytes()) {
    | NumberShape::Integer(n) | NumberShape::Decimal(n) if n == text.len() => Ok(()),
    | _ => Err(bad_val(path, "invalid number in unit value")),
  }
}

fn scale_decimal_text(
  path: &str,
  text: &str,
  multiplier: u128,
  negative_reason: Option<&'static str>,
) -> Result<(bool, u128), ConfigError> {
  validate_decimal_text(path, text)?;
  let (neg, unsigned) = text.strip_prefix('-').map_or((false, text), |r| (true, r));
  let (m_str, exp) = unsigned.find(['e', 'E']).map_or((unsigned, 0i128), |i| {
    let (eneg, digs) = match unsigned.as_bytes().get(i + 1) {
      | Some(b'-') => (true, &unsigned.as_bytes()[i + 2..]),
      | Some(b'+') => (false, &unsigned.as_bytes()[i + 2..]),
      | _ => (false, &unsigned.as_bytes()[i + 1..]),
    };
    let acc = digs.iter().fold(0i128, |a, &b| a.saturating_mul(10).saturating_add(i128::from(b - b'0')).min(EXP_LIMIT));
    (&unsigned[..i], if eneg { -acc } else { acc })
  });
  let (int_s, frac_s) = m_str.split_once('.').unwrap_or((m_str, ""));
  let int_bytes = int_s.as_bytes();
  let frac_bytes = frac_s.as_bytes();
  let total_len = int_bytes.len() + frac_bytes.len();
  let digit_at = |idx: usize| -> u8 {
    if idx < int_bytes.len() {
      int_bytes[idx] - b'0'
    } else {
      frac_bytes[idx - int_bytes.len()] - b'0'
    }
  };
  let Some(first_idx) = (0..total_len).find(|&idx| digit_at(idx) != 0) else {
    return Ok((false, 0));
  };
  if neg {
    if let Some(reason) = negative_reason {
      return Err(bad_val(path, reason));
    }
  }
  let last_idx = (first_idx..total_len).rev().find(|&idx| digit_at(idx) != 0).unwrap_or(first_idx);
  let sig_len = last_idx - first_idx + 1;
  let msd_exp = (int_bytes.len() as i128 - 1 - first_idx as i128) + exp;
  let lsd_exp = msd_exp - (sig_len as i128 - 1);

  if let Some(qty) = try_lossless_quantity(neg, digit_at, first_idx, last_idx, lsd_exp) {
    let mag = qty.to_scaled_u128(multiplier).map_err(|e| unit_err(path, e))?;
    return Ok((neg, mag));
  }

  let mag = scale_wide_decimal(digit_at, first_idx, last_idx, msd_exp, multiplier).map_err(|e| unit_err(path, e))?;
  Ok((neg, mag))
}

fn try_lossless_quantity(
  neg: bool,
  digit_at: impl Fn(usize) -> u8,
  first_idx: usize,
  last_idx: usize,
  lsd_exp: i128,
) -> Option<DecimalQuantity> {
  let mut mantissa = 0u128;
  for idx in first_idx..=last_idx {
    mantissa = mantissa.checked_mul(10)?.checked_add(u128::from(digit_at(idx)))?;
  }
  if lsd_exp >= 0 {
    if lsd_exp >= 39 {
      return None;
    }
    for _ in 0..lsd_exp {
      mantissa = mantissa.checked_mul(10)?;
    }
    return Some(DecimalQuantity::new(neg, mantissa, 0));
  }
  let scale = u8::try_from(lsd_exp.unsigned_abs()).ok()?;
  Some(DecimalQuantity::new(neg, mantissa, scale))
}

fn scale_wide_decimal(
  digit_at: impl Fn(usize) -> u8,
  first_idx: usize,
  last_idx: usize,
  msd_exp: i128,
  multiplier: u128,
) -> Result<u128, UnitError> {
  if multiplier == 0 || msd_exp <= -40 {
    return Ok(0);
  }
  if msd_exp >= 39 {
    return Err(UnitError::Overflow);
  }
  let sig_len = last_idx - first_idx + 1;
  let (int_part, frac_start, leading_frac_zeros) = if msd_exp >= 0 {
    let int_digits = (msd_exp + 1) as usize;
    let int_taken = int_digits.min(sig_len);
    let int_part = accumulate_integer_part(&digit_at, first_idx, int_taken, int_digits - int_taken)?;
    (int_part, first_idx + int_taken, 0usize)
  } else {
    (0u128, first_idx, (-1 - msd_exp) as usize)
  };
  let carry = scale_fraction_part(&digit_at, frac_start, last_idx, leading_frac_zeros, multiplier);
  int_part.checked_mul(multiplier).and_then(|v| v.checked_add(carry)).ok_or(UnitError::Overflow)
}

fn accumulate_integer_part(
  digit_at: &impl Fn(usize) -> u8,
  first_idx: usize,
  int_taken: usize,
  trailing_zeros: usize,
) -> Result<u128, UnitError> {
  let mut int_part = 0u128;
  for idx in first_idx..(first_idx + int_taken) {
    int_part =
      int_part.checked_mul(10).and_then(|v| v.checked_add(u128::from(digit_at(idx)))).ok_or(UnitError::Overflow)?;
  }
  for _ in 0..trailing_zeros {
    int_part = int_part.checked_mul(10).ok_or(UnitError::Overflow)?;
  }
  Ok(int_part)
}

fn scale_fraction_part(
  digit_at: &impl Fn(usize) -> u8,
  frac_start: usize,
  last_idx: usize,
  leading_frac_zeros: usize,
  multiplier: u128,
) -> u128 {
  if frac_start > last_idx {
    return 0;
  }
  let q_m = multiplier / 10;
  let r_m = multiplier % 10;
  let mut carry = 0u128;
  for idx in (frac_start..=last_idx).rev() {
    let d = u128::from(digit_at(idx));
    carry = (carry / 10) + d * q_m + ((carry % 10) + d * r_m) / 10;
  }
  for _ in 0..leading_frac_zeros {
    carry /= 10;
    if carry == 0 {
      break;
    }
  }
  carry
}

fn unit_err(path: &str, err: UnitError) -> ConfigError {
  bad_val(
    path,
    match err {
      | UnitError::UnknownUnit => "unknown unit",
      | UnitError::InvalidNumber => "invalid number in unit value",
      | UnitError::NegativeValue => "negative duration is not allowed",
      | UnitError::Overflow => "unit value exceeds target integer range",
    },
  )
}

fn bad_val(path: &str, reason: &str) -> ConfigError {
  ConfigError::BadValue { path: path.to_string(), reason: reason.to_string() }
}
