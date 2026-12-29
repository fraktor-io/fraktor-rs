// SPDX-License-Identifier: Apache-2.0

//! Error model for configuration parsing, path validation, and typed value queries.

use alloc::{string::String, vec::Vec};
use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

use crate::value::Origin;

/// Failure produced while parsing a document, validating a path, querying, or resolving a
/// configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
  /// HOCON analogue: `ConfigException.Missing`.
  Missing {
    /// The path of the setting.
    path: String,
  },
  /// HOCON analogue: `ConfigException.Null`.
  Null {
    /// The path of the setting.
    path: String,
  },
  /// HOCON analogue: `ConfigException.WrongType`.
  WrongType {
    /// The path of the setting.
    path: String,
    /// The type the caller asked for.
    expected: &'static str,
    /// The type of the value found.
    actual: &'static str,
  },
  /// HOCON analogue: `ConfigException.BadValue`.
  BadValue {
    /// The path of the setting.
    path: String,
    /// Why the input was rejected.
    reason: String,
  },
  /// HOCON analogue: `ConfigException.BadPath`.
  BadPath {
    /// The text that is not a valid path.
    text: String,
    /// Why the input was rejected.
    reason: String,
  },
  /// HOCON analogue: `ConfigException.Parse`.
  Parse {
    /// Where in the source the failure occurred.
    origin: Origin,
    /// Why the input was rejected.
    reason: String,
  },
  /// HOCON analogue: `ConfigException.UnresolvedSubstitution`.
  UnresolvedSubstitution {
    /// Where in the source the substitution stands.
    origin: Origin,
    /// The path the substitution refers to, with `[]` after it when it asks for an environment list.
    path: String,
  },
  /// HOCON analogue: `ConfigException.UnresolvedSubstitution` caused by a substitution cycle.
  Cycle {
    /// The paths of the cycle, in the order they were followed.
    chain: Vec<String>,
  },
  /// HOCON analogue: `ConfigException.NotResolved`.
  NotResolved {
    /// The path of the setting.
    path: String,
  },
  /// Substitution resolution exceeded its configured byte, step, or depth budget.
  ExpansionExceeded {
    /// The budget that was exceeded.
    limit: u64,
  },
  /// The environment could not be read.
  Env {
    /// Why the read failed.
    reason: String,
  },
}

impl Display for ConfigError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::Missing { path } => write!(f, "no configuration setting found for key '{path}'"),
      | Self::Null { path } => write!(f, "configuration key '{path}' is null"),
      | Self::WrongType { path, expected, actual } => {
        write!(f, "configuration key '{path}' has type {actual} rather than {expected}")
      },
      | Self::BadValue { path, reason } => write!(f, "invalid value at '{path}': {reason}"),
      | Self::BadPath { text, reason } => write!(f, "invalid path '{text}': {reason}"),
      | Self::Parse { origin, reason } => write!(f, "{origin}: {reason}"),
      | Self::UnresolvedSubstitution { origin, path } => {
        write!(f, "{origin}: could not resolve substitution to a value: ${{{path}}}")
      },
      | Self::Cycle { chain } => write!(f, "substitution cycle detected: {}", chain.join(" -> ")),
      | Self::NotResolved { path } => {
        write!(f, "configuration key '{path}' has not been resolved; call Config::resolve first")
      },
      | Self::ExpansionExceeded { limit } => {
        write!(f, "substitution expansion exceeded configured limit ({limit})")
      },
      | Self::Env { reason } => f.write_str(reason),
    }
  }
}

impl Error for ConfigError {}
