// SPDX-License-Identifier: Apache-2.0
#![no_std]

/// The ending that a Rust type name must not have.
const SUFFIX: [u8; 9] = *b"Exception";

/// Outcome of the naming rule for one type name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// The name does not end in `Exception`.
  Accepted,
  /// The name must become its first `stem_len` bytes followed by `Error`.
  Rename { stem_len: usize },
}

/// Judge one type name, given as the bytes of its unraw identifier. The comparison is case-sensitive.
pub fn judge(name: &[u8]) -> Verdict {
  if name.len() < SUFFIX.len() {
    return Verdict::Accepted;
  }
  let stem_len = name.len() - SUFFIX.len();
  let mut i = 0;
  let mut matches = true;
  while i < SUFFIX.len() {
    if name[stem_len + i] != SUFFIX[i] {
      matches = false;
    }
    i += 1;
  }
  if matches { Verdict::Rename { stem_len } } else { Verdict::Accepted }
}
