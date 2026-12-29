// SPDX-License-Identifier: Apache-2.0

//! Environment variables of the process.

use std::env;

use fraktor_config_port::{EnvError, EnvProvider};

/// Reads the environment variables of the process.
///
/// Every call reads the environment again.
#[derive(Debug, Clone, Copy, Default)]
pub struct StdEnvProvider;

impl EnvProvider for StdEnvProvider {
  /// `std::env::var_os` ignores case on Windows, so the names are compared here.
  fn get(&self, name: &str) -> Result<Option<String>, EnvError> {
    let variable = env::vars_os().find(|(known, _)| known == name);
    let value = variable.map(|(_, value)| value.into_string());
    value.transpose().map_err(|_| EnvError::NotUnicode { name: name.to_owned() })
  }

  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError> {
    let names = env::vars_os().map(|(name, _)| name);
    names
      .filter(|name| name.as_encoded_bytes().starts_with(prefix.as_bytes()))
      .map(|name| name.into_string().map_err(|name| EnvError::NotUnicode { name: name.to_string_lossy().into_owned() }))
      .collect()
  }
}
