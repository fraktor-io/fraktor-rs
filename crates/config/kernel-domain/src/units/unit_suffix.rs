// SPDX-License-Identifier: Apache-2.0

//! Case-sensitive HOCON unit suffix classification and lookup decisions.

use crate::units::{DurationUnit, MemoryUnit, UnitError};

/// Unit suffix classifier and lookup table for duration and memory-size spellings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnitSuffix;

impl UnitSuffix {
  /// Returns `true` when `bytes` contains at least one ASCII uppercase letter (`A..=Z`).
  pub(crate) fn has_ascii_uppercase(bytes: &[u8]) -> bool {
    let mut i: usize = 0;
    while i < bytes.len() {
      let b = bytes[i];
      #[expect(
        clippy::manual_range_contains,
        reason = "Aeneas extracts direct byte comparisons without RangeInclusive"
      )]
      if b >= b'A' && b <= b'Z' {
        return true;
      }
      i += 1;
    }
    false
  }

  /// Maps a duration spelling code and uppercase flag to a [`DurationUnit`].
  pub(crate) const fn lookup_duration(has_upper: bool, code: u8) -> Result<DurationUnit, UnitError> {
    if has_upper {
      return Err(UnitError::UnknownUnit);
    }
    match code {
      | 0 | 3 => Ok(DurationUnit::Milliseconds),
      | 1 => Ok(DurationUnit::Nanoseconds),
      | 2 => Ok(DurationUnit::Microseconds),
      | 4 => Ok(DurationUnit::Seconds),
      | 5 => Ok(DurationUnit::Minutes),
      | 6 => Ok(DurationUnit::Hours),
      | 7 => Ok(DurationUnit::Days),
      | _ => Err(UnitError::UnknownUnit),
    }
  }

  /// Maps a memory-size `(binary, exponent)` classification to a [`MemoryUnit`].
  pub(crate) const fn lookup_memory(binary: bool, exponent: u8) -> Result<MemoryUnit, UnitError> {
    MemoryUnit::new(binary, exponent)
  }

  /// Classifies a raw duration suffix byte slice into its documented spelling code.
  pub(crate) fn classify_duration_spelling(unit: &[u8]) -> u8 {
    match unit {
      | b"" => 0,
      | b"ns" | b"nano" | b"nanos" | b"nanosecond" | b"nanoseconds" => 1,
      | b"us" | b"micro" | b"micros" | b"microsecond" | b"microseconds" => 2,
      | b"ms" | b"milli" | b"millis" | b"millisecond" | b"milliseconds" => 3,
      | b"s" | b"second" | b"seconds" => 4,
      | b"m" | b"minute" | b"minutes" => 5,
      | b"h" | b"hour" | b"hours" => 6,
      | b"d" | b"day" | b"days" => 7,
      | _ => 255,
    }
  }

  /// Classifies a raw memory-size suffix byte slice into `(binary, exponent)` (`exponent = 255` if unknown).
  pub(crate) fn classify_memory_spelling(unit: &[u8]) -> (bool, u8) {
    match unit {
      | b"" | b"B" | b"b" | b"byte" | b"bytes" => (true, 0),
      | b"kB" | b"kilobyte" | b"kilobytes" => (false, 1),
      | b"MB" | b"megabyte" | b"megabytes" => (false, 2),
      | b"GB" | b"gigabyte" | b"gigabytes" => (false, 3),
      | b"TB" | b"terabyte" | b"terabytes" => (false, 4),
      | b"PB" | b"petabyte" | b"petabytes" => (false, 5),
      | b"EB" | b"exabyte" | b"exabytes" => (false, 6),
      | b"ZB" | b"zettabyte" | b"zettabytes" => (false, 7),
      | b"YB" | b"yottabyte" | b"yottabytes" => (false, 8),
      | b"K" | b"k" | b"Ki" | b"KiB" | b"kibibyte" | b"kibibytes" => (true, 1),
      | b"M" | b"m" | b"Mi" | b"MiB" | b"mebibyte" | b"mebibytes" => (true, 2),
      | b"G" | b"g" | b"Gi" | b"GiB" | b"gibibyte" | b"gibibytes" => (true, 3),
      | b"T" | b"t" | b"Ti" | b"TiB" | b"tebibyte" | b"tebibytes" => (true, 4),
      | b"P" | b"p" | b"Pi" | b"PiB" | b"pebibyte" | b"pebibytes" => (true, 5),
      | b"E" | b"e" | b"Ei" | b"EiB" | b"exbibyte" | b"exbibytes" => (true, 6),
      | b"Z" | b"z" | b"Zi" | b"ZiB" | b"zebibyte" | b"zebibytes" => (true, 7),
      | b"Y" | b"y" | b"Yi" | b"YiB" | b"yobibyte" | b"yobibytes" => (true, 8),
      | _ => (false, 255),
    }
  }
}
