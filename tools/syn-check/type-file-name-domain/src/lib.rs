// SPDX-License-Identifier: Apache-2.0
#![no_std]

/// Compare the entire leaf with the normalized filename, including its extension.
pub fn wrong_name(leaf: &[u8], full: &[u8]) -> bool {
  if leaf.len() == full.len() {
    let mut i = 0;
    let mut mismatch = false;
    while i < leaf.len() {
      if leaf[i] != full[i] {
        mismatch = true;
      }
      i += 1;
    }
    mismatch
  } else {
    true
  }
}
