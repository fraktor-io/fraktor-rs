// SPDX-License-Identifier: Apache-2.0
//! Pure `// spec-version: <major>.<minor>.<patch>` parsing and the versioned gate of
//! `xtask qnt-spec-lint`, with its `docs/verification/spec-version-legacy.lock` ratchet (#3000).

mod cursor;
pub use cursor::Cursor;
mod legacy_move;
pub use legacy_move::LegacyMove;
mod legacy_row_verdict;
pub use legacy_row_verdict::LegacyRowVerdict;
mod parse_error;
pub use parse_error::ParseError;
mod semver;
pub use semver::SpecVersion;
mod version_class;
pub use version_class::VersionClass;
mod version_gate;
pub use version_gate::VersionGate;
mod version_header;
pub use version_header::VersionHeader;

const DOT: u8 = b'.';
const ZERO: u8 = b'0';
const NINE: u8 = b'9';

/// Appends one decimal digit to a component. `None` is a component without a digit yet, and
/// `Some(0)` is the complete numeral `0`, after which SemVer admits no digit.
pub fn push_digit(component: Option<u32>, digit: u32) -> Result<u32, ParseError> {
  match component {
    | None => Ok(digit),
    | Some(0) => Err(ParseError::LeadingZero),
    | Some(value) => {
      if value > (u32::MAX - digit) / 10 {
        Err(ParseError::Overflow)
      } else {
        Ok(value * 10 + digit)
      }
    },
  }
}

fn digit_step(at: Cursor, digit: u32) -> Result<Cursor, ParseError> {
  match at {
    | Cursor::Major(component) => match push_digit(component, digit) {
      | Ok(value) => Ok(Cursor::Major(Some(value))),
      | Err(error) => Err(error),
    },
    | Cursor::Minor(major, component) => match push_digit(component, digit) {
      | Ok(value) => Ok(Cursor::Minor(major, Some(value))),
      | Err(error) => Err(error),
    },
    | Cursor::Patch(major, minor, component) => match push_digit(component, digit) {
      | Ok(value) => Ok(Cursor::Patch(major, minor, Some(value))),
      | Err(error) => Err(error),
    },
  }
}

fn dot_step(at: Cursor) -> Result<Cursor, ParseError> {
  match at {
    | Cursor::Major(Some(major)) => Ok(Cursor::Minor(major, None)),
    | Cursor::Minor(major, Some(minor)) => Ok(Cursor::Patch(major, minor, None)),
    | Cursor::Patch(_, _, Some(_)) => Err(ParseError::ExtraComponent),
    | Cursor::Major(None) | Cursor::Minor(_, None) | Cursor::Patch(_, _, None) => Err(ParseError::EmptyComponent),
  }
}

/// Reads one byte of a version.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn step(at: Cursor, byte: u8) -> Result<Cursor, ParseError> {
  if byte == DOT {
    dot_step(at)
  } else if byte >= ZERO && byte <= NINE {
    digit_step(at, (byte - ZERO) as u32)
  } else {
    Err(ParseError::UnexpectedByte)
  }
}

/// The version that ends at this position.
pub fn finish(at: Cursor) -> Result<SpecVersion, ParseError> {
  match at {
    | Cursor::Patch(major, minor, Some(patch)) => Ok(SpecVersion { major, minor, patch }),
    | Cursor::Major(Some(_)) | Cursor::Minor(_, Some(_)) => Err(ParseError::MissingComponent),
    | Cursor::Major(None) | Cursor::Minor(_, None) | Cursor::Patch(_, _, None) => Err(ParseError::EmptyComponent),
  }
}

/// Reads `<major>.<minor>.<patch>`: three decimal numerals without leading zeros, each a `u32`,
/// and nothing else. A pre-release or build suffix is no version of a spec.
pub fn parse_version(text: &[u8]) -> Result<SpecVersion, ParseError> {
  let mut at = Cursor::Major(None);
  let mut i = 0;
  while i < text.len() {
    match step(at, text[i]) {
      | Ok(next) => at = next,
      | Err(error) => return Err(error),
    }
    i += 1;
  }
  finish(at)
}

/// The rules that a header with this version asks for.
pub fn classify_version(header: VersionHeader) -> VersionClass {
  match header {
    | VersionHeader::Omitted => VersionClass::Legacy,
    | VersionHeader::Duplicate => VersionClass::Duplicate,
    | VersionHeader::Malformed => VersionClass::Malformed,
    | VersionHeader::Declared(found) => match (found.major, found.minor) {
      | (0, 1) => VersionClass::Legacy,
      | (0, 2) => VersionClass::Strict,
      | _ => VersionClass::Unsupported,
    },
  }
}

/// Whether a spec with this header passes, given whether the legacy ratchet lists it.
pub fn judge_version(header: VersionHeader, listed: bool) -> VersionGate {
  match (classify_version(header), listed) {
    | (VersionClass::Strict, false) => VersionGate::Strict,
    | (VersionClass::Strict, true) => VersionGate::StaleRow,
    | (VersionClass::Legacy, true) => VersionGate::Legacy,
    | (VersionClass::Legacy, false) => VersionGate::UnlistedLegacy,
    | (VersionClass::Unsupported, _) => VersionGate::Unsupported,
    | (VersionClass::Malformed, _) => VersionGate::Malformed,
    | (VersionClass::Duplicate, _) => VersionGate::Duplicate,
  }
}

/// Whether one row of the legacy ratchet may stand. Once the base has the ratchet, a row that it does
/// not have stands only for a spec that moved without a change, in the place of its old row.
pub fn judge_legacy_row(
  on_disk: bool,
  base_has_lock: bool,
  in_base_lock: bool,
  moved: Option<LegacyMove>,
) -> LegacyRowVerdict {
  if !on_disk {
    LegacyRowVerdict::Missing
  } else if !base_has_lock || in_base_lock {
    LegacyRowVerdict::Kept
  } else {
    match moved {
      | None => LegacyRowVerdict::Added,
      | Some(moved) => {
        if moved.listed_in_base && moved.is_gone && moved.is_unchanged && moved.is_only_claim {
          LegacyRowVerdict::Moved
        } else {
          LegacyRowVerdict::ImpureMove
        }
      },
    }
  }
}

#[cfg(test)]
#[path = "version_test.rs"]
mod tests;
