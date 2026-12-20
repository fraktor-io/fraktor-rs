// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Which files of a cargo build output `xtask wasm deps` lists for the `-L dependency=` flags of
//! the #751 registration replay, which of their directories it prints, and whether the listing
//! passes (#1718).

extern crate alloc;

use alloc::vec::Vec;

/// `b` appears in `a` from byte `offset` on: `a[offset + j] == b[j]` for every `j`. The caller
/// keeps `offset + b.len() <= a.len()`.
fn same_at(a: &[u8], offset: usize, b: &[u8]) -> bool {
  let mut j = 0;
  while j < b.len() {
    if a[offset + j] != b[j] {
      return false;
    }
    j += 1;
  }
  true
}

/// `a` and `b` hold the same bytes.
pub fn same(a: &[u8], b: &[u8]) -> bool {
  a.len() == b.len() && same_at(a, 0, b)
}

/// `name` ends with `.rlib`, the library `rustc` links. An `.rmeta` holds only metadata, and a
/// name such as `libx.rlib.d` only contains `.rlib`.
pub fn rlib(name: &[u8]) -> bool {
  name.len() >= 5 && same_at(name, name.len() - 5, b".rlib")
}

/// `path` has `/<target>/` as a component, so cargo built the file for the target. Host rlibs of
/// build scripts and proc macros sit outside `<target-dir>/<target>/`, and a component that only
/// starts with the target, such as `/<target>-extra/`, is another directory.
pub fn for_target(path: &[u8], target: &[u8]) -> bool {
  if path.len() < 2 || path.len() - 2 < target.len() {
    return false;
  }
  let last = path.len() - 2 - target.len();
  let mut start = 0;
  while start <= last {
    if path[start] == b'/' && same_at(path, start + 1, target) && path[start + 1 + target.len()] == b'/' {
      return true;
    }
    start += 1;
  }
  false
}

/// The directory of a file is listed only for an rlib that cargo built for the target, named on a
/// `compiler-artifact` line.
pub fn listed(compiler_artifact: bool, path: &[u8], target: &[u8]) -> bool {
  compiler_artifact && rlib(path) && for_target(path, target)
}

/// The directory at `i` is the first of its bytes among `dirs`, so the listing prints it. Every
/// later directory with the same bytes is a duplicate and is left out.
pub fn first(dirs: &[Vec<u8>], i: usize) -> bool {
  let mut j = 0;
  while j < i {
    if same(&dirs[j], &dirs[i]) {
      return false;
    }
    j += 1;
  }
  true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
  /// At least one directory is listed.
  Listed,
  /// The build output names no rlib for the target, so the replay has nothing to link.
  NoRlib,
}

/// The listing passes only when it names at least one directory.
pub fn outcome(any_listed: bool) -> Outcome {
  if any_listed {
    Outcome::Listed
  } else {
    Outcome::NoRlib
  }
}
