// SPDX-License-Identifier: Apache-2.0

//! The answer of [`crate::include::IncludePathPolicy`].

/// Whether a path may be the target of `include file()`, and why not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathVerdict {
  /// The path may be read.
  Accepted,
  /// The path is empty or holds a NUL byte, so it names no file on any platform.
  Invalid,
  /// The path starts at the root of a file system or at a Windows drive.
  Absolute,
  /// A `..` of the path climbs above the base root.
  AboveRoot,
}
