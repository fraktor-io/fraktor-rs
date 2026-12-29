// SPDX-License-Identifier: Apache-2.0

//! The formats of configuration documents.

/// The format of a [`ConfigSource`](crate::ConfigSource).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceSyntax {
  /// HOCON, as in a `.conf` file.
  Conf,
  /// JSON, as in a `.json` file, with the rules that `ConfigSyntax.JSON` of `com.typesafe:config:1.4.9` has at run
  /// time.
  ///
  /// Comments, unquoted text, substitutions, `include` statements, `=`, missing or extra commas, and a key that comes
  /// twice are errors. It is no strict RFC 8259 parser, though. As the published 1.4.9 jar does, it accepts:
  ///
  /// - text in triple quotes, as a key and as a value (`"""a"""`);
  /// - numbers with leading zeros or without digits on one side of the dot (`007`, `-01`, `1.`, `-.5`), but not `.5`
  ///   or `+1`;
  /// - every whitespace of HOCON between tokens, such as U+00A0, U+2003, and the byte order mark.
  Json,
}
