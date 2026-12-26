// SPDX-License-Identifier: Apache-2.0
use super::{
  classify_version, finish, judge_legacy_row, judge_version, parse_version, push_digit, step, Cursor, LegacyMove, LegacyRowVerdict,
  ParseError, SpecVersion, VersionClass, VersionGate, VersionHeader,
};

fn version(major: u32, minor: u32, patch: u32) -> SpecVersion {
  SpecVersion { major, minor, patch }
}

#[test]
fn a_version_is_three_numerals() {
  for (text, expected) in [
    ("0.0.0", version(0, 0, 0)),
    ("0.2.0", version(0, 2, 0)),
    ("10.200.3000", version(10, 200, 3000)),
    ("4294967295.4294967295.4294967295", version(u32::MAX, u32::MAX, u32::MAX)),
  ] {
    assert_eq!(parse_version(text.as_bytes()), Ok(expected), "{text}");
  }
}

#[test]
fn every_other_text_says_why_it_is_none() {
  for (text, expected) in [
    ("", ParseError::EmptyComponent),
    (".2.0", ParseError::EmptyComponent),
    ("0..0", ParseError::EmptyComponent),
    ("0.", ParseError::EmptyComponent),
    ("0.2.", ParseError::EmptyComponent),
    ("0.2..", ParseError::EmptyComponent),
    ("0", ParseError::MissingComponent),
    ("0.2", ParseError::MissingComponent),
    ("0.2.0.0", ParseError::ExtraComponent),
    ("0.2.0.", ParseError::ExtraComponent),
    ("00.2.0", ParseError::LeadingZero),
    ("0.02.0", ParseError::LeadingZero),
    ("0.2.01", ParseError::LeadingZero),
    ("4294967296.0.0", ParseError::Overflow),
    ("0.4294967296.0", ParseError::Overflow),
    ("0.2.99999999999", ParseError::Overflow),
    ("0.2.0-rc1", ParseError::UnexpectedByte),
    ("0.2.0+build", ParseError::UnexpectedByte),
    ("v0.2.0", ParseError::UnexpectedByte),
    ("0.2.x", ParseError::UnexpectedByte),
    (" 0.2.0", ParseError::UnexpectedByte),
    ("0.2.0\n", ParseError::UnexpectedByte),
    ("０.2.0", ParseError::UnexpectedByte),
  ] {
    assert_eq!(parse_version(text.as_bytes()), Err(expected), "{text:?}");
  }
}

/// The parser against `str::parse` on every text of up to six bytes over the bytes that matter.
#[test]
fn the_parser_agrees_with_the_standard_library() {
  fn reference(text: &str) -> Option<SpecVersion> {
    let number = |part: &str| {
      let is_plain = part.bytes().all(|byte| byte.is_ascii_digit()) && (part == "0" || !part.starts_with('0'));
      if is_plain {
        part.parse::<u32>().ok()
      } else {
        None
      }
    };
    let mut parts = text.split('.');
    let found = version(number(parts.next()?)?, number(parts.next()?)?, number(parts.next()?)?);
    if parts.next().is_none() {
      Some(found)
    } else {
      None
    }
  }
  let alphabet = b"0129./";
  let mut buffer = [0; 6];
  let mut accepted = 0;
  for length in 0..=buffer.len() {
    for code in 0..alphabet.len().pow(length as u32) {
      let mut rest = code;
      for byte in &mut buffer[..length] {
        *byte = alphabet[rest % alphabet.len()];
        rest /= alphabet.len();
      }
      let text = core::str::from_utf8(&buffer[..length]).unwrap();
      let parsed = parse_version(text.as_bytes()).ok();
      assert_eq!(parsed, reference(text), "{text}");
      accepted += usize::from(parsed.is_some());
    }
  }
  assert!(accepted > 64, "{accepted}");
}

#[test]
fn a_digit_is_pushed_up_to_the_last_u32() {
  assert_eq!(push_digit(None, 0), Ok(0));
  assert_eq!(push_digit(None, 9), Ok(9));
  assert_eq!(push_digit(Some(0), 0), Err(ParseError::LeadingZero));
  assert_eq!(push_digit(Some(429_496_729), 5), Ok(u32::MAX));
  assert_eq!(push_digit(Some(429_496_729), 6), Err(ParseError::Overflow));
  assert_eq!(push_digit(Some(429_496_730), 0), Err(ParseError::Overflow));
}

#[test]
fn a_step_reads_one_byte_at_every_position() {
  let positions = [Cursor::Major(Some(1)), Cursor::Minor(1, Some(1)), Cursor::Patch(1, 1, Some(1))];
  let after_digit = [Cursor::Major(Some(12)), Cursor::Minor(1, Some(12)), Cursor::Patch(1, 1, Some(12))];
  let after_dot = [Ok(Cursor::Minor(1, None)), Ok(Cursor::Patch(1, 1, None)), Err(ParseError::ExtraComponent)];
  let end = [Err(ParseError::MissingComponent), Err(ParseError::MissingComponent), Ok(version(1, 1, 1))];
  for index in 0..3 {
    assert_eq!(step(positions[index], b'2'), Ok(after_digit[index]));
    assert_eq!(step(positions[index], b'.'), after_dot[index]);
    assert_eq!(step(positions[index], b'/'), Err(ParseError::UnexpectedByte));
    assert_eq!(step(positions[index], b':'), Err(ParseError::UnexpectedByte));
    assert_eq!(finish(positions[index]), end[index]);
  }
  for empty in [Cursor::Major(None), Cursor::Minor(1, None), Cursor::Patch(1, 1, None)] {
    assert_eq!(step(empty, b'.'), Err(ParseError::EmptyComponent));
    assert_eq!(finish(empty), Err(ParseError::EmptyComponent));
  }
}

#[test]
fn only_two_lines_of_versions_have_rules() {
  for major in [0, 1, 2, u32::MAX] {
    for minor in [0, 1, 2, 3, u32::MAX] {
      for patch in [0, 1, u32::MAX] {
        let expected = match (major, minor) {
          | (0, 1) => VersionClass::Legacy,
          | (0, 2) => VersionClass::Strict,
          | _ => VersionClass::Unsupported,
        };
        assert_eq!(classify_version(VersionHeader::Declared(version(major, minor, patch))), expected);
      }
    }
  }
  assert_eq!(classify_version(VersionHeader::Omitted), VersionClass::Legacy);
  assert_eq!(classify_version(VersionHeader::Malformed), VersionClass::Malformed);
  assert_eq!(classify_version(VersionHeader::Duplicate), VersionClass::Duplicate);
}

#[test]
fn a_row_excuses_a_legacy_version_only() {
  for (header, without, with) in [
    (VersionHeader::Declared(version(0, 2, 7)), VersionGate::Strict, VersionGate::StaleRow),
    (VersionHeader::Declared(version(0, 1, 7)), VersionGate::UnlistedLegacy, VersionGate::Legacy),
    (VersionHeader::Omitted, VersionGate::UnlistedLegacy, VersionGate::Legacy),
    (VersionHeader::Declared(version(0, 0, 1)), VersionGate::Unsupported, VersionGate::Unsupported),
    (VersionHeader::Declared(version(0, 3, 0)), VersionGate::Unsupported, VersionGate::Unsupported),
    (VersionHeader::Declared(version(1, 2, 0)), VersionGate::Unsupported, VersionGate::Unsupported),
    (VersionHeader::Malformed, VersionGate::Malformed, VersionGate::Malformed),
    (VersionHeader::Duplicate, VersionGate::Duplicate, VersionGate::Duplicate),
  ] {
    assert_eq!(judge_version(header, false), without, "{header:?}");
    assert_eq!(judge_version(header, true), with, "{header:?}");
  }
}

#[test]
fn no_row_is_new_once_the_base_has_the_ratchet() {
  for base_has_lock in [false, true] {
    for in_base_lock in [false, true] {
      assert_eq!(judge_legacy_row(false, base_has_lock, in_base_lock, None), LegacyRowVerdict::Missing);
    }
  }
  assert_eq!(judge_legacy_row(true, false, false, None), LegacyRowVerdict::Kept);
  assert_eq!(judge_legacy_row(true, false, true, None), LegacyRowVerdict::Kept);
  assert_eq!(judge_legacy_row(true, true, true, None), LegacyRowVerdict::Kept);
  assert_eq!(judge_legacy_row(true, true, false, None), LegacyRowVerdict::Added);
}

#[test]
fn a_row_moves_only_with_an_unchanged_spec() {
  for bits in 0..16 {
    let moved = LegacyMove {
      listed_in_base: bits & 1 != 0,
      is_gone:        bits & 2 != 0,
      is_unchanged:   bits & 4 != 0,
      is_only_claim:  bits & 8 != 0,
    };
    let expected = if bits == 15 { LegacyRowVerdict::Moved } else { LegacyRowVerdict::ImpureMove };
    assert_eq!(judge_legacy_row(true, true, false, Some(moved)), expected, "{moved:?}");
    assert_eq!(judge_legacy_row(true, true, true, Some(moved)), LegacyRowVerdict::Kept, "{moved:?}");
    assert_eq!(judge_legacy_row(true, false, false, Some(moved)), LegacyRowVerdict::Kept, "{moved:?}");
    assert_eq!(judge_legacy_row(false, true, false, Some(moved)), LegacyRowVerdict::Missing, "{moved:?}");
  }
}
