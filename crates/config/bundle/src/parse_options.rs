// SPDX-License-Identifier: Apache-2.0

//! How a configuration file is parsed.

use fraktor_config_kernel::include::IncludeOptions;
use fraktor_config_port::SourceSyntax;

/// How [`ConfigFactory`](crate::ConfigFactory) parses a file (HOCON analogue: `ConfigParseOptions`).
#[derive(Debug, Clone, Copy)]
pub struct ParseOptions {
  pub(crate) syntax: Option<SourceSyntax>,
  pub(crate) allow_missing: bool,
  pub(crate) include: IncludeOptions,
}

impl ParseOptions {
  /// Creates options that take the syntax from the name of the file and an empty configuration for a missing file.
  pub fn new() -> Self {
    Self { syntax: None, allow_missing: true, include: IncludeOptions::new() }
  }

  /// Parses the file with this syntax, whatever its name says. A basename stands for the file of this syntax alone.
  #[must_use]
  pub fn syntax(self, syntax: SourceSyntax) -> Self {
    Self { syntax: Some(syntax), ..self }
  }

  /// Sets whether a missing file is an empty configuration. This does not change the files that it includes.
  #[must_use]
  pub fn allow_missing(self, allow_missing: bool) -> Self {
    Self { allow_missing, ..self }
  }

  /// Sets the limits for included files. The path policy also decides about a link that leads out of the directory of
  /// the file.
  #[must_use]
  pub fn include_options(self, include: IncludeOptions) -> Self {
    Self { include, ..self }
  }
}

impl Default for ParseOptions {
  fn default() -> Self {
    Self::new()
  }
}
