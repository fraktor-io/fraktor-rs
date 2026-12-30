// SPDX-License-Identifier: Apache-2.0

//! Which files a configuration factory reads and how it parses them.

use crate::include::IncludeFormat;

/// The files and parsers selected by a name and an optional syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileSelection {
  /// Read the name as given with this parser.
  Exact(IncludeFormat),
  /// Append the extension of this format and read just that file.
  Append(IncludeFormat),
  /// Read both extensions in merge order, with HOCON taking precedence.
  JsonThenConf,
}

impl FileSelection {
  /// Selects a parser for an exact file, defaulting to HOCON unless the name ends in `.json`.
  ///
  /// With `any_syntax`, a name without a recognized suffix is a basename. An explicit syntax
  /// restricts it to that extension (config v1.4.9 `PublicApiTest.canLimitLoadToJson`).
  #[must_use]
  pub fn decide(target: &[u8], any_syntax: bool, syntax: Option<IncludeFormat>) -> Self {
    match (IncludeFormat::probes(target), any_syntax, syntax) {
      | ((_, Some(_)), true, Some(format)) => Self::Append(format),
      | ((_, Some(_)), true, None) => Self::JsonThenConf,
      | (_, _, Some(format)) => Self::Exact(format),
      | ((format, None), _, None) => Self::Exact(format),
      | ((_, Some(_)), false, None) => Self::Exact(IncludeFormat::Conf),
    }
  }
}
