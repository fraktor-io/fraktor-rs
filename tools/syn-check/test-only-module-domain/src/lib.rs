// SPDX-License-Identifier: Apache-2.0
#![no_std]

/// Whether a file is built only with tests, given whether each declaration
/// that loads it is under `cfg(test)`. A file nothing declares is not.
pub fn test_only(gated: &[bool]) -> bool {
  let declared = gated.len();
  if declared == 0 {
    false
  } else {
    let mut i = 0;
    let mut all = true;
    while i < gated.len() {
      if !gated[i] {
        all = false;
      }
      i += 1;
    }
    all
  }
}
