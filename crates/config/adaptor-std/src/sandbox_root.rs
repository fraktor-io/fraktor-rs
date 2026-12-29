// SPDX-License-Identifier: Apache-2.0

//! The directory that included documents have to lie in.

use std::{
  fs,
  io::{Error, ErrorKind},
  path::{Component, Path, PathBuf},
};

use fraktor_config_port::{ConfigSource, IncludeError, SourceSyntax};

/// A directory, and whether documents outside of it can be read as well.
#[derive(Debug, Clone)]
pub(crate) struct SandboxRoot {
  /// The canonical path.
  directory: PathBuf,
  outside_allowed: bool,
}

impl SandboxRoot {
  pub(crate) fn new(directory: &Path) -> Result<Self, IncludeError> {
    let unusable = |reason: String| IncludeError::new(format!("the root '{}' {reason}", directory.display()));
    let canonical = directory.canonicalize().map_err(|error| unusable(format!("cannot be reached: {error}")))?;
    if canonical.is_dir() {
      Ok(Self { directory: canonical, outside_allowed: false })
    } else {
      Err(unusable("is not a directory".to_owned()))
    }
  }

  pub(crate) fn allow_outside(self) -> Self {
    Self { outside_allowed: true, ..self }
  }

  /// Reads the document at `path`, which starts at this directory unless it is absolute. `None` when there is none.
  pub(crate) fn read(&self, path: &str, syntax: SourceSyntax) -> Result<Option<ConfigSource>, IncludeError> {
    let file = self.directory.join(path);
    let canonical = match file.canonicalize() {
      | Ok(canonical) => canonical,
      | Err(error) if is_absence(&error) => return Ok(None),
      | Err(error) => return Err(unreadable(&error)),
    };
    if !self.outside_allowed && !canonical.starts_with(&self.directory) {
      return Err(IncludeError::new("the document lies outside of the root directory"));
    }
    let name = self.name_of(&file, path)?;
    // Not the path of the statement: a link in it could lead elsewhere by now.
    let text = fs::read_to_string(&canonical).map_err(|error| unreadable(&error))?;
    Ok(Some(ConfigSource::new(name, syntax, text)))
  }

  /// The name of the document: its real directory below the root, and its file name as `path` has it.
  ///
  /// So `sub/../a.conf` is `a.conf`, and an include cycle is seen as one. A link to a document keeps its own name,
  /// because the document includes from the directory of the link. Outside of the root the path is the name.
  fn name_of(&self, file: &Path, path: &str) -> Result<String, IncludeError> {
    let (Some(directory), Some(file_name)) = (file.parent(), file.file_name()) else {
      return Ok(path.to_owned());
    };
    let directory = directory.canonicalize().map_err(|error| unreadable(&error))?;
    let name =
      directory.strip_prefix(&self.directory).map_or_else(|_| PathBuf::from(path), |below| below.join(file_name));
    slash_separated(&name).ok_or_else(|| IncludeError::new("the path of the document is not valid Unicode"))
  }
}

fn unreadable(error: &Error) -> IncludeError {
  IncludeError::new(error.to_string())
}

/// Whether `error` tells that a path leads to nothing.
fn is_absence(error: &Error) -> bool {
  matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

/// The text of `path` with `/` between its parts on every platform, or `None` when a part is no Unicode text.
fn slash_separated(path: &Path) -> Option<String> {
  let mut text = String::new();
  for part in path.components().filter(|part| *part != Component::CurDir) {
    if !text.is_empty() && !text.ends_with('/') {
      text.push('/');
    }
    text.push_str(if part == Component::RootDir { "/" } else { part.as_os_str().to_str()? });
  }
  Some(text)
}
