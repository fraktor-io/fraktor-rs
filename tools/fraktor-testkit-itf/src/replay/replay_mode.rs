// SPDX-License-Identifier: Apache-2.0

use std::{
  env::{self, VarError},
  result,
};

use anyhow::{bail, Result};

#[cfg(test)]
#[path = "replay_mode_test.rs"]
mod tests;

/// Execution mode for dual-mode MBT replay harnesses (`FRAKTOR_MBT_MODE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayMode {
  /// Verify dual SHA-256 hashes and replay cached ITF JSON traces directly in Rust (zero `quint` spawn).
  Cache,
  /// Run live `quint-connect` exploration via the `quint` CLI.
  Live,
}

impl ReplayMode {
  /// Environment variable selecting the MBT replay execution mode.
  pub const ENV_VAR: &'static str = "FRAKTOR_MBT_MODE";

  /// Parses an explicit mode value (`"cache"` or `"live"`, case-insensitive).
  ///
  /// # Errors
  ///
  /// Returns an error if `raw` is not `"cache"` or `"live"`.
  pub fn parse(raw: &str) -> Result<Self> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("cache") {
      Ok(Self::Cache)
    } else if trimmed.eq_ignore_ascii_case("live") {
      Ok(Self::Live)
    } else {
      bail!("invalid `{}` value `{raw}` (expected `cache` or `live`)", Self::ENV_VAR)
    }
  }

  /// Resolves the mode from `FRAKTOR_MBT_MODE`, defaulting to [`ReplayMode::Live`] when unset or empty.
  ///
  /// # Errors
  ///
  /// Returns an error if `FRAKTOR_MBT_MODE` is non-UTF-8 or set to a non-empty unrecognized value.
  pub fn from_env() -> Result<Self> {
    Self::from_env_result(env::var(Self::ENV_VAR))
  }

  fn from_env_result(value: result::Result<String, VarError>) -> Result<Self> {
    match value {
      | Ok(raw) if !raw.trim().is_empty() => Self::parse(&raw),
      | Ok(_) | Err(VarError::NotPresent) => Ok(Self::Live),
      | Err(VarError::NotUnicode(raw)) => {
        bail!("invalid non-UTF-8 `{}` value `{raw:?}` (expected `cache` or `live`)", Self::ENV_VAR)
      },
    }
  }
}
