// SPDX-License-Identifier: Apache-2.0
//! File facts shared by inventories and script comparisons.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileMode {
  Regular,
  Executable,
  Symlink,
  Gitlink,
}

impl FileMode {
  #[must_use]
  pub fn is_regular(self) -> bool {
    matches!(self, Self::Regular | Self::Executable)
  }
}

fn python_suffix(dot: u8, p: u8, y: u8) -> bool {
  dot == b'.' && matches!(p, b'p' | b'P') && matches!(y, b'y' | b'Y')
}

#[must_use]
pub fn has_python_extension(path: &[u8]) -> bool {
  path.last_chunk::<3>().is_some_and(|&[dot, p, y]| python_suffix(dot, p, y))
}
