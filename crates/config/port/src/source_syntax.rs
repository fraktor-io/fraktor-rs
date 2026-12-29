// SPDX-License-Identifier: Apache-2.0

//! The formats of configuration documents.

/// The format of a [`ConfigSource`](crate::ConfigSource).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceSyntax {
  /// HOCON, as in a `.conf` file.
  Conf,
  /// JSON, as in a `.json` file. Nothing that HOCON adds to it is allowed.
  Json,
}
