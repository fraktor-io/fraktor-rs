// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "actor_path_uid_generator_test.rs"]
mod tests;

use super::ActorPathUidInput;
use crate::rng::SplitMix64;

/// All 37 Unicode BMP `Nd` decimal-digit zero code points from the catalogued
/// `ActorPathUid` specification.
const BMP_DIGIT_ZEROS: [u32; 37] = [
  0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66, 0x0DE6,
  0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
  0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

/// Magnitude anchors just inside, on, and just outside `i32::MIN..=i32::MAX`
/// and around `0` (`UNDEFINED`).
const BOUNDARY_VALUES: [i64; 17] = [
  i32::MIN as i64 - 10,
  i32::MIN as i64 - 2,
  i32::MIN as i64 - 1,
  i32::MIN as i64,
  i32::MIN as i64 + 1,
  i32::MIN as i64 + 2,
  -10,
  -2,
  -1,
  0,
  1,
  2,
  10,
  i32::MAX as i64 - 2,
  i32::MAX as i64 - 1,
  i32::MAX as i64,
  i32::MAX as i64 + 1,
];

/// Deterministic parse-boundary generator for `ActorPathUid`.
///
/// Draws values just inside, on, and just outside every catalogued bound:
/// signed 32-bit limits (`-2147483648..=2147483647`), reserved zero (`0`, `+0`, `-0`),
/// optional ASCII sign, all 37 Unicode BMP `Nd` digit ranges, supplementary-plane
/// digits, and UTF-8 byte-encoding edge cases.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ActorPathUidGenerator;

impl ActorPathUidGenerator {
  /// Returns a fixed deterministic corpus covering every catalogued boundary.
  #[must_use]
  pub fn boundary_corpus() -> Vec<ActorPathUidInput> {
    let mut items = Vec::new();
    push_sign_and_range_corpus(&mut items);
    push_bmp_block_boundary_corpus(&mut items);
    push_utf8_raw_boundary_corpus(&mut items);
    items
  }

  /// Generates one boundary-biased `ActorPathUidInput` from `rng`.
  #[must_use]
  pub fn generate(rng: &mut SplitMix64) -> ActorPathUidInput {
    match rng.next_usize(10) {
      | 0 | 1 => draw_magnitude_boundary(rng),
      | 2 | 3 => draw_bmp_script_boundary(rng),
      | 4 => draw_ascii_char_boundary(rng),
      | 5 => draw_utf8_byte_boundary(rng),
      | 6 => draw_sign_and_padding_boundary(rng),
      | 7 => draw_random_valid_uid(rng),
      | 8 => draw_mixed_script_overflow_or_valid(rng),
      | _ => draw_raw_bytes(rng),
    }
  }

  /// Generates a batch of `count` boundary-biased inputs.
  #[must_use]
  pub fn generate_batch(rng: &mut SplitMix64, count: usize) -> Vec<ActorPathUidInput> {
    (0..count).map(|_| Self::generate(rng)).collect()
  }
}

fn push_sign_and_range_corpus(items: &mut Vec<ActorPathUidInput>) {
  let literals: [&[u8]; 28] = [
    b"",
    b"+",
    b"-",
    b"++1",
    b"--1",
    b"+-1",
    b"-+1",
    b"1+",
    b"1-",
    b"0",
    b"+0",
    b"-0",
    b"00",
    b"+000",
    b"-000",
    b"1",
    b"+1",
    b"-1",
    b"2147483646",
    b"2147483647",
    b"+2147483647",
    b"2147483648",
    b"+2147483648",
    b"-2147483647",
    b"-2147483648",
    b"-2147483649",
    b"0000000000002147483647",
    b"-0000000000002147483648",
  ];
  for lit in literals {
    items.push(ActorPathUidInput::from_bytes(lit.to_vec()));
  }
  for adjacent in *b"*,./: \t\n\0aA" {
    items.push(ActorPathUidInput::from_bytes(vec![adjacent]));
    items.push(ActorPathUidInput::from_bytes(vec![adjacent, b'1']));
    items.push(ActorPathUidInput::from_bytes(vec![b'1', adjacent]));
  }
}

fn push_bmp_block_boundary_corpus(items: &mut Vec<ActorPathUidInput>) {
  for &base in &BMP_DIGIT_ZEROS {
    for cp in [base - 1, base, base + 1, base + 8, base + 9, base + 10] {
      if let Some(ch) = char::from_u32(cp) {
        items.push(ActorPathUidInput::from_text(ch.to_string()));
      }
    }
  }
  for extra in [
    "\u{FF0B}1",
    "\u{FF0D}1",
    "\u{2212}1",
    "\u{1D7CE}",
    "\u{1D7CF}",
    "\u{104A0}",
    "\u{1FBF0}",
    &encode_digits_in_script(2_147_483_647, false, 0xFF10),
    &encode_digits_in_script(2_147_483_648, false, 0xFF10),
    &encode_digits_in_script(2_147_483_648, true, 0x0660),
    &encode_digits_in_script(2_147_483_649, true, 0x0660),
  ] {
    items.push(ActorPathUidInput::from_text(extra));
  }
}

fn push_utf8_raw_boundary_corpus(items: &mut Vec<ActorPathUidInput>) {
  let raw_cases: [&[u8]; 16] = [
    &[0x80],
    &[0xC0, 0xB0],
    &[0xC1, 0xB0],
    &[0xC2, 0x7F],
    &[0xC2, 0x80],
    &[0xD9],
    &[0xD9, 0x7F],
    &[0xD9, 0xA0],
    &[0xD9, 0xC0],
    &[0xE0, 0x80, 0xB0],
    &[0xE0, 0x9F, 0xBF],
    &[0xE0, 0xA0, 0x80],
    &[0xEF, 0xBC],
    &[0xEF, 0xBC, 0x90],
    &[0xF0, 0x9D, 0x9F, 0x8E],
    &[b'4', b'2', 0xFF],
  ];
  for raw in raw_cases {
    items.push(ActorPathUidInput::from_bytes(raw.to_vec()));
  }
}

fn encode_digits_in_script(magnitude: u64, negative: bool, zero_cp: u32) -> String {
  let mut out = String::new();
  if negative {
    out.push('-');
  }
  for byte in magnitude.to_string().bytes() {
    let digit = u32::from(byte - b'0');
    let ch = char::from_u32(zero_cp + digit).expect("valid BMP Nd digit");
    out.push(ch);
  }
  out
}

fn draw_magnitude_boundary(rng: &mut SplitMix64) -> ActorPathUidInput {
  let base = *rng.choose(&BOUNDARY_VALUES).expect("non-empty boundary values");
  let delta = rng.next_range_i64(-3, 3);
  let value = base.saturating_add(delta);
  let mut text = String::new();
  let magnitude = value.unsigned_abs();
  if value < 0 {
    text.push('-');
  } else if rng.chance_percent(30) {
    text.push('+');
  }
  if rng.chance_percent(25) {
    let zeros = rng.next_usize(4) + 1;
    for _ in 0..zeros {
      text.push('0');
    }
  }
  text.push_str(&magnitude.to_string());
  ActorPathUidInput::from_text(text)
}

fn draw_bmp_script_boundary(rng: &mut SplitMix64) -> ActorPathUidInput {
  let zero_cp = *rng.choose(&BMP_DIGIT_ZEROS).expect("non-empty BMP zeros");
  let offsets = [-1_i32, 0, 1, 8, 9, 10];
  let len = rng.next_usize(4) + 1;
  let mut out = String::new();
  if rng.chance_percent(35) {
    out.push(if rng.next_bool() { '-' } else { '+' });
  }
  for _ in 0..len {
    let offset = *rng.choose(&offsets).expect("non-empty offsets");
    let cp = zero_cp.wrapping_add_signed(offset);
    if let Some(ch) = char::from_u32(cp) {
      out.push(ch);
    }
  }
  ActorPathUidInput::from_text(out)
}

fn draw_ascii_char_boundary(rng: &mut SplitMix64) -> ActorPathUidInput {
  let palette: [u8; 16] =
    [b'+', b'-', b'*', b',', b'.', b'/', b'0', b'1', b'8', b'9', b':', b' ', b'\t', b'a', b'_', 0];
  let len = rng.next_usize(6);
  let bytes: Vec<u8> = (0..len).map(|_| *rng.choose(&palette).expect("non-empty palette")).collect();
  ActorPathUidInput::from_bytes(bytes)
}

fn draw_utf8_byte_boundary(rng: &mut SplitMix64) -> ActorPathUidInput {
  let leads: [u8; 10] = [0x7F, 0x80, 0xBF, 0xC0, 0xC1, 0xC2, 0xD9, 0xDF, 0xE0, 0xEF];
  let conts: [u8; 8] = [0x7F, 0x80, 0x9F, 0xA0, 0xA9, 0xB0, 0xBF, 0xC0];
  let mut bytes = Vec::with_capacity(6);
  if rng.chance_percent(25) {
    bytes.push(if rng.next_bool() { b'-' } else { b'+' });
  }
  let lead = *rng.choose(&leads).expect("non-empty leads");
  bytes.push(lead);
  let extra = rng.next_usize(4);
  for _ in 0..extra {
    bytes.push(*rng.choose(&conts).expect("non-empty conts"));
  }
  ActorPathUidInput::from_bytes(bytes)
}

fn draw_sign_and_padding_boundary(rng: &mut SplitMix64) -> ActorPathUidInput {
  let prefixes = ["", "+", "-", "++", "--", "+-", "-+", " ", "\u{FF0B}", "\u{FF0D}", "0000000000"];
  let cores = ["", "0", "1", "2147483647", "2147483648", "2147483649", "9999999999"];
  let suffixes = ["", " ", "+", "-", "0", "\n", "a"];
  let mut out = String::new();
  out.push_str(rng.choose(&prefixes).expect("non-empty prefixes"));
  out.push_str(rng.choose(&cores).expect("non-empty cores"));
  out.push_str(rng.choose(&suffixes).expect("non-empty suffixes"));
  ActorPathUidInput::from_text(out)
}

fn draw_random_valid_uid(rng: &mut SplitMix64) -> ActorPathUidInput {
  let value = rng.next_range_i64(i64::from(i32::MIN), i64::from(i32::MAX));
  let zero_cp = *rng.choose(&BMP_DIGIT_ZEROS).expect("non-empty BMP zeros");
  let mut text = encode_digits_in_script(value.unsigned_abs(), value < 0, zero_cp);
  if value >= 0 && rng.chance_percent(25) {
    text.insert(0, '+');
  }
  ActorPathUidInput::from_text(text)
}

fn draw_mixed_script_overflow_or_valid(rng: &mut SplitMix64) -> ActorPathUidInput {
  let value = *rng.choose(&BOUNDARY_VALUES).expect("non-empty boundary values");
  let mut out = String::new();
  if value < 0 {
    out.push('-');
  } else if rng.chance_percent(30) {
    out.push('+');
  }
  for byte in value.unsigned_abs().to_string().bytes() {
    let digit = u32::from(byte - b'0');
    let zero_cp = *rng.choose(&BMP_DIGIT_ZEROS).expect("non-empty BMP zeros");
    out.push(char::from_u32(zero_cp + digit).expect("valid BMP digit"));
  }
  ActorPathUidInput::from_text(out)
}

fn draw_raw_bytes(rng: &mut SplitMix64) -> ActorPathUidInput {
  let len = rng.next_usize(12);
  ActorPathUidInput::from_bytes(rng.next_bytes(len))
}
