// SPDX-License-Identifier: Apache-2.0

//! Exact duration and memory-size parsing and conversion over [`ConfigValue`].

use alloc::string::ToString;
use core::time::Duration;

use fraktor_config_domain::{
  literal::NumberShape,
  text::CharClass,
  units::{DecimalQuantity, DurationUnit, MemorySize, MemoryUnit, UnitError},
};

use crate::{config_error::ConfigError, value::ConfigValue};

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
  let (qty, unit) = parse_unit_parts(path, value, "duration", DurationUnit::Milliseconds, DurationUnit::parse)?;
  let mag = qty.to_scaled_u128(unit.nanos_per_unit()).map_err(|e| unit_err(path, e))?;
  if !qty.is_negative() {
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
  let (qty, unit) = parse_unit_parts(path, value, "memory size", base, MemoryUnit::parse)?;
  if qty.is_negative() {
    return Err(bad_val(path, "negative memory size is not allowed"));
  }
  Ok(MemorySize::from_bytes(qty.to_scaled_u128(unit.bytes_per_unit()).map_err(|e| unit_err(path, e))?))
}

pub(crate) fn to_bytes(path: &str, value: &ConfigValue) -> Result<u64, ConfigError> {
  to_memory_size(path, value)?.to_bytes_u64().map_err(|e| unit_err(path, e))
}

fn to_duration_u128(path: &str, value: &ConfigValue) -> Result<u128, ConfigError> {
  let (qty, unit) = parse_unit_parts(path, value, "duration", DurationUnit::Milliseconds, DurationUnit::parse)?;
  qty.to_unsigned_duration_nanos(unit).map_err(|e| unit_err(path, e))
}

fn parse_unit_parts<U>(
  path: &str,
  value: &ConfigValue,
  expected: &'static str,
  default_unit: U,
  parse_unit: fn(&[u8]) -> Result<U, UnitError>,
) -> Result<(DecimalQuantity, U), ConfigError> {
  let ws = |c: char| matches!(CharClass::classify(c as u32), CharClass::Whitespace | CharClass::Newline);
  match value {
    | ConfigValue::Int(n, _) => Ok((DecimalQuantity::new(*n < 0, n.unsigned_abs() as u128, 0), default_unit)),
    | ConfigValue::Double(d, _) => Ok((parse_decimal(path, &d.get().to_string())?, default_unit)),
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
      let qty = parse_decimal(path, trimmed[..split].trim_end_matches(ws))?;
      Ok((qty, parse_unit(&trimmed.as_bytes()[split..]).map_err(|e| unit_err(path, e))?))
    },
    | other => Err(ConfigError::WrongType { path: path.to_string(), expected, actual: other.type_name() }),
  }
}

fn parse_decimal(path: &str, text: &str) -> Result<DecimalQuantity, ConfigError> {
  match NumberShape::scan(text.as_bytes()) {
    | NumberShape::Integer(n) | NumberShape::Decimal(n) if n == text.len() => {},
    | _ => return Err(bad_val(path, "invalid number in unit value")),
  }
  let (neg, unsigned) = text.strip_prefix('-').map_or((false, text), |r| (true, r));
  let (m_str, exp) = unsigned.find(['e', 'E']).map_or((unsigned, 0i64), |i| {
    let (eneg, digs) = match unsigned.as_bytes().get(i + 1) {
      | Some(b'-') => (true, &unsigned.as_bytes()[i + 2..]),
      | Some(b'+') => (false, &unsigned.as_bytes()[i + 2..]),
      | _ => (false, &unsigned.as_bytes()[i + 1..]),
    };
    let acc = digs.iter().fold(0i64, |a, &b| a.saturating_mul(10).saturating_add(i64::from(b - b'0')).min(1_000_000));
    (&unsigned[..i], if eneg { -acc } else { acc })
  });
  let (int_s, frac_s) = m_str.split_once('.').unwrap_or((m_str, ""));
  let mut m = int_s
    .bytes()
    .try_fold(0u128, |a, b| a.checked_mul(10)?.checked_add(u128::from(b - b'0')))
    .ok_or_else(|| bad_val(path, "value out of range"))?;
  let mut frac_kept = 0i64;
  for b in frac_s.trim_end_matches('0').bytes() {
    let Some(next) = m.checked_mul(10).and_then(|v| v.checked_add(u128::from(b - b'0'))) else { break };
    m = next;
    frac_kept += 1;
  }
  if m == 0 {
    return Ok(DecimalQuantity::new(false, 0, 0));
  }
  let scale = frac_kept.saturating_sub(exp);
  if scale < 0 {
    m = (0..scale.unsigned_abs())
      .try_fold(m, |a, _| a.checked_mul(10))
      .ok_or_else(|| bad_val(path, "value out of range"))?;
    return Ok(DecimalQuantity::new(neg, m, 0));
  }
  Ok(DecimalQuantity::new(neg, m, u8::try_from(scale).unwrap_or(u8::MAX)))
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
