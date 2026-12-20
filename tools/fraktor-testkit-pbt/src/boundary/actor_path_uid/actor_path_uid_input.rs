// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "actor_path_uid_input_test.rs"]
mod tests;

use core::str;

use crate::{corpus::SequenceCodec, shrink::Shrinkable};

/// Raw byte input fed across the `ActorPathUid::parse_bytes` / `parse` boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorPathUidInput {
  bytes: Vec<u8>,
}

impl ActorPathUidInput {
  /// Wraps raw `bytes` as an `ActorPathUid` parse-boundary input.
  #[must_use]
  pub const fn from_bytes(bytes: Vec<u8>) -> Self {
    Self { bytes }
  }

  /// Wraps UTF-8 `text` as an `ActorPathUid` parse-boundary input.
  #[must_use]
  pub fn from_text(text: impl Into<String>) -> Self {
    Self { bytes: text.into().into_bytes() }
  }

  /// Returns the raw byte slice.
  #[must_use]
  pub fn as_bytes(&self) -> &[u8] {
    &self.bytes
  }

  /// Returns the input as `&str` when its bytes are valid UTF-8.
  #[must_use]
  pub fn as_str(&self) -> Option<&str> {
    str::from_utf8(&self.bytes).ok()
  }

  /// Consumes this wrapper and returns the inner byte vector.
  #[must_use]
  pub fn into_bytes(self) -> Vec<u8> {
    self.bytes
  }
}

fn is_strictly_smaller(candidate: &[u8], current: &[u8]) -> bool {
  (candidate.len(), candidate) < (current.len(), current)
}

fn push_unique_smaller(out: &mut Vec<ActorPathUidInput>, current: &[u8], candidate: Vec<u8>) {
  if !is_strictly_smaller(&candidate, current) {
    return;
  }
  let wrapped = ActorPathUidInput::from_bytes(candidate);
  if !out.contains(&wrapped) {
    out.push(wrapped);
  }
}

fn push_bmp_to_ascii_shrinks(out: &mut Vec<ActorPathUidInput>, current: &[u8]) {
  let Ok(text) = str::from_utf8(current) else {
    return;
  };
  let mut ascii_all = String::with_capacity(text.len());
  let mut changed_any = false;
  for (byte_offset, ch) in text.char_indices() {
    if let Some(digit) = bmp_digit_value(ch as u32) {
      let ascii_ch = (b'0' + digit) as char;
      ascii_all.push(ascii_ch);
      if !ch.is_ascii() {
        changed_any = true;
        let mut single = Vec::with_capacity(current.len());
        single.extend_from_slice(&current[..byte_offset]);
        single.push(b'0' + digit);
        single.extend_from_slice(&current[byte_offset + ch.len_utf8()..]);
        push_unique_smaller(out, current, single);
      }
    } else {
      ascii_all.push(ch);
    }
  }
  if changed_any {
    push_unique_smaller(out, current, ascii_all.into_bytes());
  }
}

fn push_numeric_shrinks(out: &mut Vec<ActorPathUidInput>, current: &[u8]) {
  let Ok(text) = str::from_utf8(current) else {
    return;
  };
  let (sign, digits) = if let Some(rest) = text.strip_prefix('-') {
    (Some('-'), rest)
  } else if let Some(rest) = text.strip_prefix('+') {
    (Some('+'), rest)
  } else {
    (None, text)
  };
  if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
    return;
  }
  if sign == Some('+') {
    push_unique_smaller(out, current, digits.as_bytes().to_vec());
  }
  let trimmed = digits.trim_start_matches('0');
  let canonical_digits = if trimmed.is_empty() { "0" } else { trimmed };
  if canonical_digits.len() < digits.len() {
    let mut reduced = Vec::with_capacity(canonical_digits.len() + 1);
    if let Some(ch) = sign {
      reduced.push(ch as u8);
    }
    reduced.extend_from_slice(canonical_digits.as_bytes());
    push_unique_smaller(out, current, reduced);
  }
  if let Ok(value) = text.parse::<i128>() {
    for simpler in [0_i128, value / 2, value - value.signum()] {
      push_unique_smaller(out, current, simpler.to_string().into_bytes());
    }
  }
}

fn push_byte_deletion_shrinks(out: &mut Vec<ActorPathUidInput>, current: &[u8]) {
  push_unique_smaller(out, current, Vec::new());
  if current.len() > 1 {
    let mid = current.len() / 2;
    push_unique_smaller(out, current, current[..mid].to_vec());
    push_unique_smaller(out, current, current[mid..].to_vec());
  }
  for skip in 0..current.len() {
    let mut shortened = Vec::with_capacity(current.len() - 1);
    shortened.extend_from_slice(&current[..skip]);
    shortened.extend_from_slice(&current[skip + 1..]);
    push_unique_smaller(out, current, shortened);
  }
}

fn push_byte_value_shrinks(out: &mut Vec<ActorPathUidInput>, current: &[u8]) {
  for (index, &byte) in current.iter().enumerate() {
    let simpler = match byte {
      | b'1'..=b'9' => Some(byte - 1),
      | b'-' => Some(b'+'),
      | b if b > b'0' => Some(b'0'),
      | _ => None,
    };
    if let Some(replacement) = simpler {
      let mut modified = current.to_vec();
      modified[index] = replacement;
      push_unique_smaller(out, current, modified);
    }
  }
}

fn bmp_digit_value(code_point: u32) -> Option<u8> {
  const ZEROS: [u32; 37] = [
    0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66, 0x0DE6,
    0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
    0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
  ];
  ZEROS.iter().find_map(|&base| (base..=base + 9).contains(&code_point).then(|| (code_point - base) as u8))
}

impl Shrinkable for ActorPathUidInput {
  fn shrink_candidates(&self) -> Vec<Self> {
    if self.bytes.is_empty() {
      return Vec::new();
    }
    let mut out = Vec::new();
    push_bmp_to_ascii_shrinks(&mut out, &self.bytes);
    push_numeric_shrinks(&mut out, &self.bytes);
    push_byte_deletion_shrinks(&mut out, &self.bytes);
    push_byte_value_shrinks(&mut out, &self.bytes);
    out
  }
}

impl SequenceCodec for ActorPathUidInput {
  fn encode_line(&self) -> String {
    self.bytes.encode_line()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    Vec::<u8>::decode_line(line).map(Self::from_bytes)
  }
}
