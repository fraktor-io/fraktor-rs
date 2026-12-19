// SPDX-License-Identifier: Apache-2.0
//! Every directory listing and existence check of `spec-kind`. A missing path is absent; a path
//! the command cannot stat or list, a broken symlink, or one that is neither a file nor a
//! directory is an error, so that no input is taken as absent because it could not be read.

use std::{
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
};

/// What a path is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Entry {
  Missing,
  File,
  Directory,
}

/// What `path` is, following symlinks; an error when it cannot be told.
pub fn entry(path: &Path) -> Result<Entry, String> {
  match fs::symlink_metadata(path) {
    | Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Entry::Missing),
    | Err(err) => return Err(format!("{}: {err}", path.display())),
    | Ok(_) => {},
  }
  let metadata = fs::metadata(path).map_err(|err| format!("{}: {err}", path.display()))?;
  if metadata.is_dir() {
    Ok(Entry::Directory)
  } else if metadata.is_file() {
    Ok(Entry::File)
  } else {
    Err(format!("{}: neither a file nor a directory", path.display()))
  }
}

/// Whether `path` is a file.
pub fn is_file(path: &Path) -> Result<bool, String> {
  Ok(entry(path)? == Entry::File)
}

/// The paths in `directory`, sorted; none when it is missing, an error when it is not a directory
/// or cannot be listed.
pub fn listing(directory: &Path) -> Result<Vec<PathBuf>, String> {
  match entry(directory)? {
    | Entry::Missing => Ok(vec![]),
    | Entry::File => Err(format!("{}: not a directory", directory.display())),
    | Entry::Directory => {
      let mut found = fs::read_dir(directory)
        .and_then(|entries| entries.map(|entry| entry.map(|entry| entry.path())).collect::<Result<Vec<_>, _>>())
        .map_err(|err| format!("{}: {err}", directory.display()))?;
      found.sort();
      Ok(found)
    },
  }
}
