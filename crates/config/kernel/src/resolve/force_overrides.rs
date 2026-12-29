// SPDX-License-Identifier: Apache-2.0

//! Overrides from `CONFIG_FORCE_` variables (`README.md` "Optional system or env variable overrides").

use alloc::{
  string::{String, ToString},
  vec,
};

use fraktor_config_domain::env::{ForceKeyMangling, MangleError};
use fraktor_config_port::EnvProvider;

use crate::{
  config_error::ConfigError,
  resolve::env_fallback::{object_of, read_variables},
  value::ConfigObject,
};

const PREFIX: &str = "CONFIG_FORCE_";

/// The object that all `CONFIG_FORCE_` variables of `env` form. Their values are strings and are never parsed.
pub(crate) fn force_overrides(env: &dyn EnvProvider) -> Result<ConfigObject, ConfigError> {
  Ok(object_of(&read_variables(env, PREFIX, forced_key)?, 0))
}

fn forced_key(name: &str) -> Result<Option<String>, ConfigError> {
  let mut key = vec![0; name.len()];
  let len = ForceKeyMangling::mangle(name.as_bytes(), &mut key).map_err(|error| {
    let reason = match error {
      | MangleError::BufferTooSmall => "environment variable name is too long",
      | MangleError::LongUnderscoreRun => "environment variable name has more than three underscores in a row",
    };
    ConfigError::BadPath { text: name.to_string(), reason: reason.to_string() }
  })?;
  Ok(len.map(|len| String::from_utf8_lossy(&key[..len]).into_owned()))
}
