// SPDX-License-Identifier: Apache-2.0

//! A directory of its own for the files of one run.

use std::{
  env, fs,
  io::{self, ErrorKind},
  mem,
  path::{Path, PathBuf},
  process,
};

/// A new directory below the temporary directory of the platform.
///
/// It is removed with its files when the value is dropped, so an early return or a panic leaves nothing
/// behind. [`Self::close`] does the same and reports a failure.
pub struct TempDir {
  /// Empty once the directory has been closed.
  path: PathBuf,
}

impl TempDir {
  /// Creates a directory whose name starts with `prefix`.
  ///
  /// An existing file, directory, or link is never reused: the next free name is taken instead.
  ///
  /// # Errors
  ///
  /// Returns the [`io::Error`] of a directory that cannot be created.
  pub fn new(prefix: &str) -> io::Result<Self> {
    let parent = env::temp_dir();
    for number in 0..=u32::MAX {
      let path = parent.join(format!("{prefix}-{}-{number}", process::id()));
      match fs::create_dir(&path) {
        | Ok(()) => return Ok(Self { path }),
        | Err(error) if error.kind() == ErrorKind::AlreadyExists => {},
        | Err(error) => return Err(error),
      }
    }
    Err(ErrorKind::AlreadyExists.into())
  }

  /// Returns the path of the directory.
  #[must_use]
  pub fn path(&self) -> &Path {
    &self.path
  }

  /// Removes the directory with its files.
  ///
  /// # Errors
  ///
  /// Returns the [`io::Error`] of a directory that cannot be removed.
  pub fn close(mut self) -> io::Result<()> {
    fs::remove_dir_all(mem::take(&mut self.path))
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    if !self.path.as_os_str().is_empty() {
      // A drop cannot report a failure.
      drop(fs::remove_dir_all(&self.path));
    }
  }
}
