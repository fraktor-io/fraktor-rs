// SPDX-License-Identifier: Apache-2.0

//! Configuration keys of `CONFIG_FORCE_` variables (`README.md` "Optional system or env variable
//! overrides").

use super::MangleError;

/// Turns the name of a `CONFIG_FORCE_` variable into the configuration key that it overrides.
///
/// The prefix is removed. In the rest, a run of one underscore becomes `.`, a run of two becomes
/// `-`, and a run of three becomes `_`. Every other byte is kept, so UTF-8 text stays UTF-8 text.
/// The key is not checked here: `CONFIG_FORCE_` gives the empty key, which the path parser rejects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForceKeyMangling;

impl ForceKeyMangling {
  const PREFIX: [u8; 13] = *b"CONFIG_FORCE_";

  /// Writes the key of `name` to the start of `key` and returns its length, or returns `None` when
  /// `name` does not start with `CONFIG_FORCE_`.
  ///
  /// A `key` buffer as long as `name` is always long enough.
  ///
  /// # Errors
  ///
  /// [`MangleError::BufferTooSmall`] when `key` is shorter than `name` without its prefix, and
  /// otherwise [`MangleError::LongUnderscoreRun`] when four or more underscores follow each other
  /// after the prefix. The content of `key` is then unspecified.
  pub fn mangle(name: &[u8], key: &mut [u8]) -> Result<Option<usize>, MangleError> {
    if !Self::starts_with(name, &Self::PREFIX) {
      return Ok(None);
    }
    let mut read = Self::PREFIX.len();
    if key.len() < name.len() - read {
      return Err(MangleError::BufferTooSmall);
    }
    let mut written = 0;
    let mut valid = true;
    while valid && read < name.len() {
      let run = Self::underscores_at(name, read);
      if run > 3 {
        valid = false;
      } else {
        key[written] = Self::key_byte(run, name[read]);
        written += 1;
        read += if run == 0 { 1 } else { run };
      }
    }
    if valid {
      Ok(Some(written))
    } else {
      Err(MangleError::LongUnderscoreRun)
    }
  }

  fn starts_with(name: &[u8], prefix: &[u8]) -> bool {
    if name.len() < prefix.len() {
      return false;
    }
    let mut idx = 0;
    while idx < prefix.len() {
      if name[idx] != prefix[idx] {
        break;
      }
      idx += 1;
    }
    idx == prefix.len()
  }

  /// The number of underscores that follow each other from `start`, where 4 stands for 4 or more.
  fn underscores_at(name: &[u8], start: usize) -> usize {
    let mut run = 0;
    while run < 4 && run < name.len() - start {
      if name[start + run] != b'_' {
        break;
      }
      run += 1;
    }
    run
  }

  /// The key byte of a run of `run` underscores, or `byte` itself when the run is empty.
  fn key_byte(run: usize, byte: u8) -> u8 {
    match run {
      | 0 => byte,
      | 1 => b'.',
      | 2 => b'-',
      | _ => b'_',
    }
  }
}
