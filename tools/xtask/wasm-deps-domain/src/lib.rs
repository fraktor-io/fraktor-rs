// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Which files of a cargo build output `xtask wasm deps` lists for the `-L dependency=` flags of
//! the #751 registration replay (#1718).

/// Facts about one file that a line of `cargo build --message-format=json` names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct File {
  /// The line's `reason` is `compiler-artifact`: cargo built the file, rather than reporting a
  /// build script run or the end of the build.
  pub compiler_artifact: bool,
  /// The file name ends in `.rlib`, the library `rustc` links. An `.rmeta` holds only metadata.
  pub rlib:              bool,
  /// The path has `/<target>/` as a component, so cargo built the file for the target. Host
  /// rlibs of build scripts and proc macros sit outside `<target-dir>/<target>/`.
  pub for_target:        bool,
}

/// The directory of a file is listed only for an rlib that cargo built for the target.
pub fn listed(file: File) -> bool {
  file.compiler_artifact && file.rlib && file.for_target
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
