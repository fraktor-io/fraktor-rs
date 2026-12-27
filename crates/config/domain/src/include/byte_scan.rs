// SPDX-License-Identifier: Apache-2.0

//! Searches in the bytes `start..end` of a text. Every caller keeps `start <= end <= input.len()`.

pub(super) struct ByteScan;

impl ByteScan {
  /// Index of the first `byte`, or `end`.
  pub(super) fn find(input: &[u8], start: usize, end: usize, byte: u8) -> usize {
    let mut idx = start;
    while idx < end {
      if input[idx] == byte {
        break;
      }
      idx += 1;
    }
    idx
  }

  /// Whether no byte is a control byte or a backslash.
  pub(super) fn is_plain(input: &[u8], start: usize, end: usize) -> bool {
    let mut idx = start;
    while idx < end {
      let byte = input[idx];
      if byte < b' ' || byte == 0x7f || byte == b'\\' {
        break;
      }
      idx += 1;
    }
    idx == end
  }

  /// Index of the first byte above the space, or `end`.
  pub(super) fn trim_start(input: &[u8], start: usize, end: usize) -> usize {
    let mut idx = start;
    while idx < end {
      if input[idx] > b' ' {
        break;
      }
      idx += 1;
    }
    idx
  }

  /// Index after the last byte above the space, or `start`.
  pub(super) fn trim_end(input: &[u8], start: usize, end: usize) -> usize {
    let mut idx = end;
    while idx > start {
      if input[idx - 1] > b' ' {
        break;
      }
      idx -= 1;
    }
    idx
  }

  /// The byte, or its lowercase form if it is an uppercase ASCII letter.
  #[expect(
    clippy::manual_is_ascii_check,
    reason = "Aeneas extracts plain byte range checks without core::num::u8::is_ascii_uppercase"
  )]
  pub(super) fn to_lower(byte: u8) -> u8 {
    if matches!(byte, b'A'..=b'Z') {
      byte + 32
    } else {
      byte
    }
  }

  /// Whether the bytes are the lowercase `word` in any case.
  pub(super) fn is_word(input: &[u8], start: usize, end: usize, word: &[u8]) -> bool {
    if end - start != word.len() {
      return false;
    }
    let mut offset = 0;
    while offset < word.len() {
      if Self::to_lower(input[start + offset]) != word[offset] {
        break;
      }
      offset += 1;
    }
    offset == word.len()
  }
}
