// SPDX-License-Identifier: Apache-2.0
#![no_std]

/// Whether a `mod foo;` item reads its file relative to the directory of the
/// file it is in, as rustc does (`rustc_expand::module`). A `#[path]` always
/// does. Without one, only a file loaded by its name (`foo.rs`, declared as
/// `mod foo;` by its parent) reads from the directory named after it; a crate
/// root, a `mod.rs` and a file loaded by `#[path]` read from their own.
pub fn reads_own_dir(loaded_by_name: bool, has_path: bool) -> bool {
  has_path || !loaded_by_name
}

/// Whether a file is built only with tests, given whether each `mod` item
/// that loads it is under `cfg(test)`, directly or through its own file. A
/// crate root is built whatever declares it, and a file nothing declares is
/// not built through a `mod` item, so neither is.
pub fn test_only(crate_root: bool, gated: &[bool]) -> bool {
  let declared = gated.len();
  if crate_root || declared == 0 {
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
