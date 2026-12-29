// SPDX-License-Identifier: Apache-2.0

//! Values of environment variables for substitutions that the tree has no value for (`HOCON.md:893-915,1534-1567`).

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_config_domain::env::{EnvLookup, ListIndexProbe};
use fraktor_config_port::{EnvError, EnvProvider};

use crate::{
  config_error::ConfigError,
  value::{ConfigObject, ConfigPath, ConfigValue, Origin},
};

/// A variable that is set, and the path that its name stands for. The path comes first, so that it decides the order.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct EnvVariable {
  path: ConfigPath,
  name: String,
  value: String,
}

/// Reads the variables below `path` before trying the exact name.
pub(super) fn env_value(env: &dyn EnvProvider, path: &ConfigPath) -> Result<Option<ConfigValue>, ConfigError> {
  let name = path.segments().join(".");
  let below = read_variables(env, &format!("{name}."), |name| Ok(Some(name.to_string())))?;
  if !EnvLookup::use_object(below.len()) {
    return Ok(env.get(&name).map_err(env_error)?.map(|value| env_string(&name, value)));
  }
  Ok(Some(ConfigValue::Object(object_of(&below, path.len()))))
}

/// Charge the expansion budget before each probe, including the first missing index.
pub(super) fn env_list(
  env: &dyn EnvProvider,
  name: &str,
  mut count_lookup: impl FnMut() -> Result<(), ConfigError>,
) -> Result<Option<ConfigValue>, ConfigError> {
  let mut items = Vec::new();
  let mut probe = ListIndexProbe::new();
  while let Some(index) = probe.index() {
    count_lookup()?;
    let element = format!("{name}_{index}");
    let value = env.get(&element).map_err(env_error)?;
    probe.record(value.is_some());
    items.extend(value.map(|value| env_string(&element, value)));
  }
  Ok((probe.count() > 0).then(|| ConfigValue::List(items, Origin::from_env(format!("env variables {name}_*")))))
}

/// Reads the variables whose names start with `prefix`, sorted by the paths that `key_of` makes from their names.
///
/// `key_of` returns the keys of the path with a dot between them, or `None` for a variable that has no path.
pub(super) fn read_variables(
  env: &dyn EnvProvider,
  prefix: &str,
  key_of: impl Fn(&str) -> Result<Option<String>, ConfigError>,
) -> Result<Vec<EnvVariable>, ConfigError> {
  let mut variables = Vec::new();
  for name in env.names_with_prefix(prefix).map_err(env_error)? {
    if !name.starts_with(prefix) {
      continue;
    }
    if let (Some(key), Some(value)) = (key_of(&name)?, env.get(&name).map_err(env_error)?) {
      let path = ConfigPath::from_segments(key.split('.').map(String::from).collect())?;
      variables.push(EnvVariable { path, name, value });
    }
  }
  variables.sort();
  Ok(variables)
}

/// The object that `variables` form below the first `depth` keys, which all of their paths share.
///
/// Of a path and a longer one that starts with it, the longer one stays.
pub(super) fn object_of(variables: &[EnvVariable], depth: usize) -> ConfigObject {
  let mut entries = BTreeMap::new();
  for same_key in variables.chunk_by(|a, b| a.path.segments()[depth] == b.path.segments()[depth]) {
    let (ending, longer) = same_key.split_at(same_key.partition_point(|variable| variable.path.len() == depth + 1));
    let value = if EnvLookup::use_object(longer.len()) {
      ConfigValue::Object(object_of(longer, depth + 1))
    } else {
      let last = &ending[ending.len() - 1];
      env_string(&last.name, last.value.clone())
    };
    entries.insert(same_key[0].path.segments()[depth].clone(), value);
  }
  ConfigObject::new(entries, Origin::env_variables())
}

/// The value of a variable is always a string, which the getters convert.
fn env_string(name: &str, value: String) -> ConfigValue {
  ConfigValue::String(value, Origin::from_env(format!("env var {name}")))
}

fn env_error(error: EnvError) -> ConfigError {
  ConfigError::Env { reason: error.to_string() }
}
