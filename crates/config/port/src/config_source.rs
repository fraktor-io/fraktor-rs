// SPDX-License-Identifier: Apache-2.0

//! The text of a configuration document and where it comes from.

use alloc::string::String;

use crate::SourceSyntax;

/// A configuration document that has been read but not parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSource {
  origin: String,
  syntax: SourceSyntax,
  text: String,
}

impl ConfigSource {
  /// Creates a source with the name `origin`.
  ///
  /// The name is what error messages show, and two sources with the same name are the same document when an include
  /// cycle is looked for. For a file it is the path below the base root with `/` between the directories: a name in
  /// quotes that this document includes is looked for in the directory of that path.
  pub fn new(origin: impl Into<String>, syntax: SourceSyntax, text: impl Into<String>) -> Self {
    Self { origin: origin.into(), syntax, text: text.into() }
  }

  /// Returns the name of the document.
  pub fn origin(&self) -> &str {
    &self.origin
  }

  /// Returns the format of the text.
  pub fn syntax(&self) -> SourceSyntax {
    self.syntax
  }

  /// Returns the text of the document.
  pub fn text(&self) -> &str {
    &self.text
  }
}
