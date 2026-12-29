// SPDX-License-Identifier: Apache-2.0

//! Configuration query surface over a parsed [`ConfigObject`] root.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  time::Duration,
};

use fraktor_config_domain::{
  literal::{BoolWord, NumberShape},
  merge::{MergeDecision, ValueKind},
  text::NestingBudget,
  units::{DurationUnit, MemorySize},
};
use fraktor_config_port::{ConfigSource, EnvProvider, IncludeResolver};

use crate::{
  config_error::ConfigError,
  include::{IncludeContext, IncludeOptions},
  parse::{parse_hocon_object, parse_source, IncludeHandling},
  render::{RenderOptions, Renderer},
  resolve::{force_overrides, resolver::resolve_object, ResolveOptions},
  unit_query::{to_bytes, to_duration, to_duration_in, to_duration_nanos, to_memory_size},
  value::{indexed_values, parse_lookup_segments, render_path_segments, ConfigObject, ConfigValue, Origin, Unresolved},
};

/// Parsed configuration tree exposing typed path-based reads (HOCON analogue: `Config`).
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
  root: ConfigObject,
}

impl Config {
  /// Creates an empty configuration.
  pub fn empty() -> Self {
    Self { root: ConfigObject::new(BTreeMap::new(), Origin::new("empty config", 0)) }
  }

  /// Wraps a [`ConfigObject`] as a `Config`.
  pub fn from_object(root: ConfigObject) -> Self {
    Self { root }
  }

  /// Parses a HOCON or JSON object document into a `Config` with line-bearing [`Origin`]s.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::Parse`] when `input` is malformed, has a root that is not an object, or
  /// exceeds the default budget, and [`ConfigError::WrongType`] when it joins values that do not
  /// concatenate.
  pub fn parse_str(input: &str) -> Result<Self, ConfigError> {
    Self::parse_str_with_budget(input, NestingBudget::new(128, 16 * 1024 * 1024, 1_000_000))
  }

  /// Parses a HOCON or JSON object document under an explicit [`NestingBudget`].
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::Parse`] when `input` is malformed, has a root that is not an object, or
  /// exceeds the budget, and [`ConfigError::WrongType`] when it joins values that do not concatenate.
  pub fn parse_str_with_budget(input: &str, budget: NestingBudget) -> Result<Self, ConfigError> {
    parse_hocon_object(input, &Origin::new("string", 1), budget, IncludeHandling::Refuse).map(Self::from_object)
  }

  /// Parses a HOCON or JSON object document that comes from `origin`, to whose lines its values belong.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::parse_str`] does.
  pub fn parse_str_with_origin(input: &str, origin: &Origin) -> Result<Self, ConfigError> {
    let budget = NestingBudget::new(128, 16 * 1024 * 1024, 1_000_000);
    parse_hocon_object(input, origin, budget, IncludeHandling::Refuse).map(Self::from_object)
  }

  /// Parses a HOCON or JSON object document that nobody vouches for, such as one from a peer.
  ///
  /// Every `include` statement stands for an empty object, a `required` one as well, and what it names is
  /// never opened. The other parsers fail on such a statement.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::Parse`] when `input` is malformed, which an `include` statement can be too, has a
  /// root that is not an object, or exceeds the default budget, and [`ConfigError::WrongType`] when it joins
  /// values that do not concatenate.
  pub fn parse_str_ignoring_includes(input: &str) -> Result<Self, ConfigError> {
    let budget = NestingBudget::new(128, 16 * 1024 * 1024, 1_000_000);
    parse_hocon_object(input, &Origin::new("string", 1), budget, IncludeHandling::Ignore).map(Self::from_object)
  }

  /// Parses `source` and puts what its `include` statements name in their place, read through `resolver` (HOCON
  /// analogue: `ConfigFactory.parseFile` with `ConfigParseOptions.setIncluder`).
  ///
  /// Fields after an `include` statement override the included ones, and those override the fields before it. A target
  /// that does not exist stands for an empty object unless the statement has `required()`.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::parse_str`] does for `source` and for every included document. Returns
  /// [`ConfigError::IncludeDenied`] when `options` do not allow the path of an include, [`ConfigError::IncludeCycle`]
  /// when a document includes itself, [`ConfigError::IncludeBudgetExceeded`] when a limit of `options` is exceeded,
  /// and [`ConfigError::Include`] when a required target does not exist, `resolver` cannot read a target, a statement
  /// has `url()`, `classpath()`, or the name of a URL, or a document included inside a list has a substitution.
  pub fn parse_source(
    source: &ConfigSource,
    resolver: &dyn IncludeResolver,
    options: IncludeOptions,
  ) -> Result<Self, ConfigError> {
    let mut includes = IncludeContext::new(source, resolver, options)?;
    parse_source(source, NestingBudget::new(128, 16 * 1024 * 1024, 1_000_000), &mut includes).map(Self::from_object)
  }

  /// Builds the overrides that the `CONFIG_FORCE_` variables of `env` ask for (HOCON analogue:
  /// `ConfigFactory.systemEnvironmentOverrides`).
  ///
  /// In the rest of the name, one underscore stands for `.`, two for `-`, and three for `_`. Every value is a string,
  /// which the getters convert. When one variable names a parent of another one, only the deeper one counts.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::BadPath`] when a name has more than three underscores in a row or is nested deeper than
  /// [`ConfigPath`](crate::value::ConfigPath) allows, and [`ConfigError::Env`] when `env` cannot be read.
  pub fn from_env_overrides(env: &dyn EnvProvider) -> Result<Self, ConfigError> {
    force_overrides(env).map(Self::from_object)
  }

  /// Returns a reference to the root [`ConfigObject`].
  pub fn root(&self) -> &ConfigObject {
    &self.root
  }

  /// Renders this configuration as text that parses back to an equal one, as [`ConfigValue::render`] does.
  pub fn render(&self, options: RenderOptions) -> String {
    Renderer::render_object(&self.root, options)
  }

  /// Returns `true` when this configuration contains no unresolved substitutions or merges.
  pub fn is_resolved(&self) -> bool {
    self.root.is_resolved()
  }

  /// Resolves all substitutions using default [`ResolveOptions`].
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::UnresolvedSubstitution`] when a required substitution has no value,
  /// [`ConfigError::Cycle`] when substitutions refer to each other, [`ConfigError::WrongType`] when
  /// values that cannot be joined are concatenated, and [`ConfigError::ExpansionExceeded`] when
  /// a default limit is exceeded.
  /// A key nested deeper than [`ConfigPath`](crate::value::ConfigPath) allows gives
  /// [`ConfigError::BadPath`].
  pub fn resolve(&self) -> Result<Self, ConfigError> {
    self.resolve_with(ResolveOptions::default())
  }

  /// Resolves all substitutions using the provided [`ResolveOptions`].
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::UnresolvedSubstitution`] when a required substitution has no value,
  /// [`ConfigError::Cycle`] when substitutions refer to each other, [`ConfigError::WrongType`] when
  /// values that cannot be joined are concatenated, and [`ConfigError::ExpansionExceeded`] when
  /// a limit of `options` is exceeded.
  /// A key nested deeper than [`ConfigPath`](crate::value::ConfigPath) allows gives
  /// [`ConfigError::BadPath`].
  pub fn resolve_with(&self, options: ResolveOptions) -> Result<Self, ConfigError> {
    resolve_object(&self.root, options, None).map(Self::from_object)
  }

  /// Resolves all substitutions as [`Self::resolve_with`] does, and reads the ones that this configuration has no value
  /// for from `env`, unless [`ResolveOptions::use_env_fallback`] is off.
  ///
  /// `${NAME}` reads the variable `NAME`, whose value is a string, or an object of the variables whose names start with
  /// `NAME.` when there are any. `${NAME[]}` reads a list from `NAME_0`, `NAME_1`, and so on, up to the first one that
  /// is not set. Every value in this configuration blocks the fallback, `null` as well.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::resolve_with`] does, and returns [`ConfigError::Env`] when `env` cannot be read.
  pub fn resolve_with_env(&self, options: ResolveOptions, env: &dyn EnvProvider) -> Result<Self, ConfigError> {
    resolve_object(&self.root, options, Some(env)).map(Self::from_object)
  }

  /// Merges this configuration with `fallback`, letting this configuration win on key conflicts.
  ///
  /// Nested objects merge key by key; lists and scalar values hide their fallbacks. Grouping of
  /// three or more `with_fallback` calls does not change the result.
  pub fn with_fallback(&self, fallback: &Self) -> Self {
    Self::from_object(self.root.with_fallback(&fallback.root))
  }

  /// Returns all leaf path-value pairs in deterministic key order, excluding `null` and object
  /// values.
  ///
  /// Nested objects (including empty objects) are traversed recursively rather than emitted as
  /// leaf entries, so each returned key is a rendered path expression (quoted where required) that
  /// resolves back via [`Self::get_value`] and [`Self::has_path`] at any tree depth.
  pub fn entries(&self) -> Vec<(String, &ConfigValue)> {
    let mut out = Vec::new();
    let mut prefix: Vec<String> = Vec::new();
    let mut stack = vec![self.root.entries().iter()];
    while let Some(iter) = stack.last_mut() {
      let Some((key, value)) = iter.next() else {
        stack.pop();
        prefix.pop();
        continue;
      };
      match value {
        | ConfigValue::Null(_) => {},
        | ConfigValue::Object(child) => {
          if !child.is_empty() {
            prefix.push(key.clone());
            stack.push(child.entries().iter());
          }
        },
        | _ => {
          prefix.push(key.clone());
          out.push((render_path_segments(&prefix), value));
          prefix.pop();
        },
      }
    }
    out
  }

  /// Returns `true` when `path` exists and its value is not `null`.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::BadPath`] when `path` is malformed, and [`ConfigError::NotResolved`] when a
  /// substitution on the way must be resolved first.
  pub fn has_path(&self, path: &str) -> Result<bool, ConfigError> {
    self.has_path_inner(path, false)
  }

  /// Returns `true` when `path` exists in the tree, even if its value is `null`.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::BadPath`] when `path` is malformed, and [`ConfigError::NotResolved`] when a
  /// substitution on the way must be resolved first.
  pub fn has_path_or_null(&self, path: &str) -> Result<bool, ConfigError> {
    self.has_path_inner(path, true)
  }

  /// Returns `true` when `path` exists and is `null`, or `Missing` when absent.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::BadPath`] when `path` is malformed, [`ConfigError::Missing`] when it has no
  /// value, [`ConfigError::WrongType`] when a parent is not an object, and
  /// [`ConfigError::NotResolved`] when a substitution must be resolved first.
  pub fn get_is_null(&self, path: &str) -> Result<bool, ConfigError> {
    Ok(matches!(self.lookup_value(path)?, ConfigValue::Null(_)))
  }

  /// Returns the [`ConfigValue`] at `path`, including `Null` when explicitly null.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::BadPath`] when `path` is malformed, [`ConfigError::Missing`] when it has no
  /// value, [`ConfigError::WrongType`] when a parent is not an object, and
  /// [`ConfigError::NotResolved`] when a substitution must be resolved first.
  pub fn get_value(&self, path: &str) -> Result<ConfigValue, ConfigError> {
    self.lookup_value(path).cloned()
  }

  /// Reads `path` as a string, converting numbers and booleans per `HOCON.md`.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`
  /// and [`ConfigError::WrongType`] when it is not a scalar.
  pub fn get_string(&self, path: &str) -> Result<String, ConfigError> {
    to_string(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as a boolean, accepting `true`/`yes`/`on` and `false`/`no`/`off` strings.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`
  /// and [`ConfigError::WrongType`] when it is not a boolean or a string that stands for one.
  pub fn get_bool(&self, path: &str) -> Result<bool, ConfigError> {
    to_bool(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as a signed 32-bit integer with range checking.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`,
  /// [`ConfigError::WrongType`] when it is not a number or a string that holds one, and
  /// [`ConfigError::BadValue`] when it is outside the 32-bit integer range.
  pub fn get_int(&self, path: &str) -> Result<i32, ConfigError> {
    to_int(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as a signed 64-bit integer with range checking.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`,
  /// [`ConfigError::WrongType`] when it is not a number or a string that holds one, and
  /// [`ConfigError::BadValue`] when it is outside the 64-bit integer range.
  pub fn get_long(&self, path: &str) -> Result<i64, ConfigError> {
    to_long(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as an IEEE 754 `f64`, which is infinite for a number beyond its range.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`
  /// and [`ConfigError::WrongType`] when it is not a number or a string that holds one.
  pub fn get_double(&self, path: &str) -> Result<f64, ConfigError> {
    to_double(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as a non-negative [`Duration`] with exact decimal arithmetic (OD-10, OD-11).
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`,
  /// [`ConfigError::WrongType`] when it is not a number or a string, and [`ConfigError::BadValue`] when
  /// it is no duration, is negative, or does not fit in [`Duration`].
  pub fn get_duration(&self, path: &str) -> Result<Duration, ConfigError> {
    to_duration(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as a non-negative count of `unit`, truncated toward zero.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`,
  /// [`ConfigError::WrongType`] when it is not a number or a string, and [`ConfigError::BadValue`] when
  /// it is no duration, is negative, or the count does not fit in `u64`.
  pub fn get_duration_in(&self, path: &str, unit: DurationUnit) -> Result<u64, ConfigError> {
    to_duration_in(path, self.lookup_non_null(path)?, unit)
  }

  /// Reads `path` as a signed nanosecond count (`i128`, OD-10).
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`,
  /// [`ConfigError::WrongType`] when it is not a number or a string, and [`ConfigError::BadValue`] when
  /// it is no duration or does not fit in `i128` nanoseconds.
  pub fn get_duration_nanos(&self, path: &str) -> Result<i128, ConfigError> {
    to_duration_nanos(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as an exact `u64` byte count, failing above `u64::MAX`.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`,
  /// [`ConfigError::WrongType`] when it is not a number or a string, and [`ConfigError::BadValue`] when
  /// it is no memory size, is negative, or does not fit in `u64`.
  pub fn get_bytes(&self, path: &str) -> Result<u64, ConfigError> {
    to_bytes(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as an exact `u128` [`MemorySize`] (HOCON analogue: `getMemorySize`).
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`,
  /// [`ConfigError::WrongType`] when it is not a number or a string, and [`ConfigError::BadValue`] when
  /// it is no memory size, is negative, or does not fit in `u128`.
  pub fn get_memory_size(&self, path: &str) -> Result<MemorySize, ConfigError> {
    to_memory_size(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as a nested sub-[`Config`].
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`
  /// and [`ConfigError::WrongType`] when it is not an object.
  pub fn get_config(&self, path: &str) -> Result<Self, ConfigError> {
    self.get_object(path).map(Self::from_object)
  }

  /// Reads `path` as a nested [`ConfigObject`].
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`
  /// and [`ConfigError::WrongType`] when it is not an object.
  pub fn get_object(&self, path: &str) -> Result<ConfigObject, ConfigError> {
    to_object(path, self.lookup_non_null(path)?)
  }

  /// Reads `path` as a list.
  ///
  /// An object with keys that are non-negative integers converts to the values of those keys in
  /// numeric order. Its other keys are ignored, and gaps between the numbers are closed.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_value`] does, and returns [`ConfigError::Null`] when the value is `null`,
  /// [`ConfigError::WrongType`] when it is neither a list nor an object that converts to one, and
  /// [`ConfigError::NotResolved`] when an element still holds a substitution.
  pub fn get_list(&self, path: &str) -> Result<Vec<ConfigValue>, ConfigError> {
    self.read_list(path, |_, value| Ok(value.clone()))
  }

  /// Reads `path` as a list of strings, converting each element as [`Self::get_string`] does.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns the error of [`Self::get_string`] for the first
  /// element that does not convert.
  pub fn get_string_list(&self, path: &str) -> Result<Vec<String>, ConfigError> {
    self.read_list(path, to_string)
  }

  /// Reads `path` as a list of booleans, converting each element as [`Self::get_bool`] does.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns the error of [`Self::get_bool`] for the first
  /// element that does not convert.
  pub fn get_bool_list(&self, path: &str) -> Result<Vec<bool>, ConfigError> {
    self.read_list(path, to_bool)
  }

  /// Reads `path` as a list of 32-bit integers, converting each element as [`Self::get_int`] does.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns the error of [`Self::get_int`] for the first
  /// element that does not convert.
  pub fn get_int_list(&self, path: &str) -> Result<Vec<i32>, ConfigError> {
    self.read_list(path, to_int)
  }

  /// Reads `path` as a list of 64-bit integers, converting each element as [`Self::get_long`] does.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns the error of [`Self::get_long`] for the first
  /// element that does not convert.
  pub fn get_long_list(&self, path: &str) -> Result<Vec<i64>, ConfigError> {
    self.read_list(path, to_long)
  }

  /// Reads `path` as a list of `f64`, converting each element as [`Self::get_double`] does.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns the error of [`Self::get_double`] for the first
  /// element that does not convert.
  pub fn get_double_list(&self, path: &str) -> Result<Vec<f64>, ConfigError> {
    self.read_list(path, to_double)
  }

  /// Reads `path` as a list of [`Duration`]s, converting each element as [`Self::get_duration`]
  /// does.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns the error of [`Self::get_duration`] for the first
  /// element that does not convert.
  pub fn get_duration_list(&self, path: &str) -> Result<Vec<Duration>, ConfigError> {
    self.read_list(path, to_duration)
  }

  /// Reads `path` as a list of `u64` byte counts, converting each element as [`Self::get_bytes`]
  /// does.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns the error of [`Self::get_bytes`] for the first
  /// element that does not convert.
  pub fn get_bytes_list(&self, path: &str) -> Result<Vec<u64>, ConfigError> {
    self.read_list(path, to_bytes)
  }

  /// Reads `path` as a list of [`MemorySize`]s, converting each element as
  /// [`Self::get_memory_size`] does.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns the error of [`Self::get_memory_size`] for the first
  /// element that does not convert.
  pub fn get_memory_size_list(&self, path: &str) -> Result<Vec<MemorySize>, ConfigError> {
    self.read_list(path, to_memory_size)
  }

  /// Reads `path` as a list of objects.
  ///
  /// # Errors
  ///
  /// Fails as [`Self::get_list`] does, and returns [`ConfigError::WrongType`] when an element is not an
  /// object.
  pub fn get_object_list(&self, path: &str) -> Result<Vec<ConfigObject>, ConfigError> {
    self.read_list(path, to_object)
  }

  fn read_list<T>(
    &self,
    path: &str,
    convert: impl Fn(&str, &ConfigValue) -> Result<T, ConfigError>,
  ) -> Result<Vec<T>, ConfigError> {
    let value = self.lookup_non_null(path)?;
    let items: Vec<&ConfigValue> = match value {
      | ConfigValue::List(items, _) => items.iter().collect(),
      | ConfigValue::Object(object) => indexed_values(object.entries()),
      | _ => Vec::new(),
    };
    if items.is_empty() && !matches!(value, ConfigValue::List(..)) {
      return Err(wrong_type(path, "list", value.type_name()));
    }
    if items.iter().any(|item| !item.is_resolved()) {
      return Err(ConfigError::NotResolved { path: path.to_string() });
    }
    items.into_iter().map(|item| convert(path, item)).collect()
  }

  fn has_path_inner(&self, path: &str, allow_null: bool) -> Result<bool, ConfigError> {
    match self.lookup_value(path) {
      | Ok(v) => Ok(allow_null || !matches!(v, ConfigValue::Null(_))),
      | Err(ConfigError::Missing { .. } | ConfigError::WrongType { .. }) => Ok(false),
      | Err(err) => Err(err),
    }
  }

  fn lookup_value(&self, path_str: &str) -> Result<&ConfigValue, ConfigError> {
    let segs = parse_lookup_segments(path_str)?;
    lookup_segments(&self.root, &segs, path_str)
  }

  fn lookup_non_null(&self, path_str: &str) -> Result<&ConfigValue, ConfigError> {
    match self.lookup_value(path_str)? {
      | ConfigValue::Null(_) => Err(ConfigError::Null { path: path_str.to_string() }),
      | val => Ok(val),
    }
  }
}

impl Display for Config {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    Display::fmt(&self.root, f)
  }
}

fn to_string(path: &str, value: &ConfigValue) -> Result<String, ConfigError> {
  let text = if matches!(value, ConfigValue::Null(_)) { None } else { value.scalar_text() };
  text.ok_or_else(|| wrong_type(path, "string", value.type_name()))
}

fn to_bool(path: &str, value: &ConfigValue) -> Result<bool, ConfigError> {
  match value {
    | ConfigValue::Bool(b, _) => Ok(*b),
    | ConfigValue::String(s, _) => {
      BoolWord::parse(s.as_bytes()).as_bool().ok_or_else(|| wrong_type(path, "boolean", "string"))
    },
    | other => Err(wrong_type(path, "boolean", other.type_name())),
  }
}

fn to_int(path: &str, value: &ConfigValue) -> Result<i32, ConfigError> {
  match value {
    | ConfigValue::Int(n, _) => i32::try_from(*n).map_err(|_| bad_value(path, "integer value out of 32-bit range")),
    | ConfigValue::BigInt(n, _) => {
      n.as_str().parse::<i32>().map_err(|_| bad_value(path, "integer value out of 32-bit range"))
    },
    | ConfigValue::Double(d, _) => f64_to_i32(path, d.get()),
    | ConfigValue::String(s, _) => {
      parse_str_int_in_range(path, s, i64::from(i32::MIN), i64::from(i32::MAX), "integer value out of 32-bit range")
        .map(|v| v as i32)
    },
    | other => Err(wrong_type(path, "number", other.type_name())),
  }
}

fn to_long(path: &str, value: &ConfigValue) -> Result<i64, ConfigError> {
  match value {
    | ConfigValue::Int(n, _) => Ok(*n),
    | ConfigValue::BigInt(n, _) => {
      n.as_str().parse::<i64>().map_err(|_| bad_value(path, "number out of 64-bit integer range"))
    },
    | ConfigValue::Double(d, _) => f64_to_i64(path, d.get()),
    | ConfigValue::String(s, _) => {
      parse_str_int_in_range(path, s, i64::MIN, i64::MAX, "number out of 64-bit integer range")
    },
    | other => Err(wrong_type(path, "number", other.type_name())),
  }
}

fn to_double(path: &str, value: &ConfigValue) -> Result<f64, ConfigError> {
  match value {
    | ConfigValue::Double(d, _) => Ok(d.get()),
    | ConfigValue::Int(n, _) => Ok(*n as f64),
    | ConfigValue::BigInt(n, _) => parse_str_f64(path, n.as_str()),
    | ConfigValue::String(s, _) => parse_str_f64(path, s),
    | other => Err(wrong_type(path, "number", other.type_name())),
  }
}

fn to_object(path: &str, value: &ConfigValue) -> Result<ConfigObject, ConfigError> {
  match value {
    | ConfigValue::Object(obj) => Ok(obj.clone()),
    | other => Err(wrong_type(path, "object", other.type_name())),
  }
}

fn wrong_type(path: &str, expected: &'static str, actual: &'static str) -> ConfigError {
  ConfigError::WrongType { path: path.to_string(), expected, actual }
}

/// Reads the value at `segs` the way it stands after resolution, without resolving anything.
///
/// Each step keeps the layers that still define the current prefix, winner first. Layers hidden by
/// `null`, a scalar, a list, or a closed object are dropped, so they reach neither the result nor
/// the error.
fn lookup_segments<'a>(
  root: &'a ConfigObject,
  segs: &[String],
  full_path: &str,
) -> Result<&'a ConfigValue, ConfigError> {
  let missing = || ConfigError::Missing { path: full_path.to_string() };
  let not_resolved = || ConfigError::NotResolved { path: full_path.to_string() };
  let (first, rest) = segs.split_first().ok_or_else(missing)?;
  let mut layers = visible_layers(root.get(first));
  for (depth, seg) in rest.iter().enumerate() {
    match layers.first() {
      | None | Some(ConfigValue::Null(_)) => return Err(missing()),
      | Some(ConfigValue::Unresolved(_)) => return Err(not_resolved()),
      | Some(ConfigValue::Object(_)) => {},
      | Some(other) => return Err(wrong_type(&render_path_segments(&segs[..=depth]), "object", other.type_name())),
    }
    layers = visible_layers(layers.iter().filter_map(|layer| match layer {
      | ConfigValue::Object(object) => object.get(seg),
      // The layer may still define the key, so it stays pending below it.
      | ConfigValue::Unresolved(_) => Some(*layer),
      | _ => None,
    }));
  }
  match layers.as_slice() {
    | [] => Err(missing()),
    // An object that merges with further layers has no complete value before resolution.
    | [ConfigValue::Unresolved(_), ..] | [ConfigValue::Object(_), _, ..] => Err(not_resolved()),
    | [found, ..] => Ok(found),
  }
}

/// Keeps the values that [`MergeDecision`] lets take part in the merge, winner first.
fn visible_layers<'a>(values: impl IntoIterator<Item = &'a ConfigValue>) -> Vec<&'a ConfigValue> {
  let mut layers = Vec::new();
  let mut merged = ValueKind::Absent;
  for value in values {
    merged = push_visible_layer(&mut layers, merged, value);
  }
  layers
}

fn push_visible_layer<'a>(layers: &mut Vec<&'a ConfigValue>, merged: ValueKind, value: &'a ConfigValue) -> ValueKind {
  if let ConfigValue::Unresolved(Unresolved::DelayedMerge(stack, _)) = value {
    return stack.iter().fold(merged, |merged, layer| push_visible_layer(layers, merged, layer));
  }
  if let ConfigValue::Unresolved(Unresolved::Copied { value, .. }) = value {
    return push_visible_layer(layers, merged, value);
  }
  let decision = MergeDecision::decide(merged, value.value_kind());
  if matches!(decision, MergeDecision::TakeFallback | MergeDecision::MergeObjects | MergeDecision::DelayMerge) {
    layers.push(value);
  }
  decision.result_kind(merged, value.value_kind())
}

fn bad_value(path: &str, reason: &str) -> ConfigError {
  ConfigError::BadValue { path: path.to_string(), reason: reason.to_string() }
}

const EXP_CLAMP: i128 = 100_000_000_000_000_000_000;

fn f64_to_i32(path: &str, value: f64) -> Result<i32, ConfigError> {
  if !value.is_finite() || !(f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&value) {
    return Err(bad_value(path, "integer value out of 32-bit range"));
  }
  Ok(value as i32)
}

fn f64_to_i64(path: &str, value: f64) -> Result<i64, ConfigError> {
  if !value.is_finite() || !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&value) {
    return Err(bad_value(path, "number out of 64-bit integer range"));
  }
  Ok(value as i64)
}

fn parse_str_int_in_range(path: &str, text: &str, min: i64, max: i64, reason: &str) -> Result<i64, ConfigError> {
  match NumberShape::scan(text.as_bytes()) {
    | NumberShape::Integer(n) | NumberShape::Decimal(n) if n == text.len() => {},
    | _ => return Err(wrong_type(path, "number", "string")),
  }
  parse_exact_decimal_in_range(text, min, max).ok_or_else(|| bad_value(path, reason))
}

fn parse_clamped_exp(exp_str: &str) -> i128 {
  let (neg, digits) = match exp_str.as_bytes().first() {
    | Some(b'-') => (true, &exp_str.as_bytes()[1..]),
    | Some(b'+') => (false, &exp_str.as_bytes()[1..]),
    | _ => (false, exp_str.as_bytes()),
  };
  let mut acc: i128 = 0;
  for &b in digits {
    acc = acc.saturating_mul(10).saturating_add(i128::from(b - b'0')).min(EXP_CLAMP);
  }
  if neg {
    -acc
  } else {
    acc
  }
}

fn split_significant_digits(mantissa: &str) -> Option<(i128, &[u8], &[u8])> {
  let (int_part, frac_part) = match mantissa.split_once('.') {
    | Some((i, f)) => (i.as_bytes(), f.as_bytes()),
    | None => (mantissa.as_bytes(), &[][..]),
  };
  if let Some(idx) = int_part.iter().position(|&b| b != b'0') {
    return Some(((int_part.len() - 1 - idx) as i128, &int_part[idx..], frac_part));
  }
  frac_part.iter().position(|&b| b != b'0').map(|idx| (-((idx + 1) as i128), &frac_part[idx..], &[][..]))
}

fn parse_exact_decimal_in_range(text: &str, min: i64, max: i64) -> Option<i64> {
  let (neg, unsigned) = text.strip_prefix('-').map_or((false, text), |rest| (true, rest));
  let (mantissa, exp) =
    unsigned.find(['e', 'E']).map_or((unsigned, 0), |idx| (&unsigned[..idx], parse_clamped_exp(&unsigned[idx + 1..])));
  let Some((first_pos, first_tail, second_tail)) = split_significant_digits(mantissa) else {
    return Some(0);
  };
  let int_digits = first_pos + exp + 1;
  if int_digits <= 0 {
    return Some(0);
  }
  if int_digits > 19 {
    return None;
  }
  let mut digits = first_tail.iter().chain(second_tail.iter()).copied();
  let mut int_mag: u128 = 0;
  for _ in 0..(int_digits as usize) {
    int_mag = int_mag * 10 + digits.next().map_or(0, |b| u128::from(b - b'0'));
  }
  let has_frac = digits.any(|b| b != b'0');
  let limit = u128::from(if neg { min.unsigned_abs() } else { max.unsigned_abs() });
  if int_mag > limit || (int_mag == limit && has_frac) {
    return None;
  }
  let signed = if neg { -(int_mag as i128) } else { int_mag as i128 };
  Some(signed as i64)
}

fn parse_str_f64(path: &str, text: &str) -> Result<f64, ConfigError> {
  match NumberShape::scan(text.as_bytes()) {
    | NumberShape::Integer(n) | NumberShape::Decimal(n) if n == text.len() => {
      text.parse().map_err(|_| wrong_type(path, "number", "string"))
    },
    | _ => Err(wrong_type(path, "number", "string")),
  }
}
