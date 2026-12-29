// SPDX-License-Identifier: Apache-2.0

//! Included documents from the file system.

use std::path::Path;

use fraktor_config_port::{IncludeError, IncludeOutcome, IncludeRequest, IncludeResolver, SourceSyntax};

use crate::sandbox_root::SandboxRoot;

/// Reads included documents from files below a root directory.
///
/// A document that lies outside the root once every symbolic link is followed is refused. The JVM library `config`
/// v1.4.9 has no such limit, and [`allow_outside_root`](Self::allow_outside_root) removes it.
///
/// A target that ends in `.conf` or `.json` is one file. Every other target is a basename that stands for the `.json`
/// file and then the `.conf` file with this name, as far as they exist.
///
/// The limit does not hold against someone who can change the directories while a document is being read.
#[derive(Debug, Clone)]
pub struct FsIncludeResolver {
  root: SandboxRoot,
}

impl FsIncludeResolver {
  /// Creates a resolver for the documents below the directory `root`.
  ///
  /// The place of the directory is looked up once, so a later change of the working directory does not move it.
  ///
  /// # Errors
  ///
  /// Returns an [`IncludeError`] when `root` is no directory that can be reached.
  pub fn new(root: impl AsRef<Path>) -> Result<Self, IncludeError> {
    Ok(Self { root: SandboxRoot::new(root.as_ref())? })
  }

  /// Also reads documents that lie outside the root.
  ///
  /// The path policy of the kernel judges the text of a path before a resolver is asked. It has an opt-in of its own,
  /// which absolute paths and paths that climb above the root need as well.
  #[must_use]
  pub fn allow_outside_root(self) -> Self {
    Self { root: self.root.allow_outside() }
  }
}

impl IncludeResolver for FsIncludeResolver {
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError> {
    let mut sources = Vec::new();
    let target = request.target();
    match request.formats() {
      | (syntax, None) => sources.extend(self.root.read(target, syntax)?),
      | (first, Some(second)) => {
        for syntax in [first, second] {
          let extension = match syntax {
            | SourceSyntax::Json => ".json",
            | SourceSyntax::Conf => ".conf",
          };
          sources.extend(self.root.read(&[target, extension].concat(), syntax)?);
        }
      },
    }
    Ok(if sources.is_empty() { IncludeOutcome::Missing } else { IncludeOutcome::Found(sources) })
  }
}
