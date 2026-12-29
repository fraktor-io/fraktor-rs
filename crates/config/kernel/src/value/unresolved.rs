// SPDX-License-Identifier: Apache-2.0

//! Unresolved HOCON value nodes awaiting substitution resolution.

use alloc::{boxed::Box, string::String, vec::Vec};

use fraktor_config_domain::resolve::cycle::CopiedReading;

use crate::value::{ConcatPart, ConfigPath, ConfigValue, Origin};

/// Unresolved expression node preserved in a [`ConfigValue`] tree until [`crate::Config::resolve`]
/// evaluates it.
#[derive(Debug, Clone)]
pub enum Unresolved {
  /// `${path}` or `${?path}` substitution reference, or one with the suffix `[]`.
  Substitution {
    /// Path to look up from the configuration root. In a document that is included, it begins with the path of the
    /// object that has the `include` statement.
    path: ConfigPath,
    /// Number of keys at the start of `path` that name the object with the `include` statement. When nothing is found
    /// at `path`, the rest of it is looked up from the configuration root (`HOCON.md:1008-1049`). It is 0 outside of
    /// included documents.
    include_keys: usize,
    /// Whether the substitution is optional (`${?path}`).
    optional: bool,
    /// Whether the environment fallback reads a list (`${path[]}`).
    list_suffix: bool,
    /// Source origin where the substitution appeared.
    origin: Origin,
  },
  /// Value concatenation containing at least one unresolved part.
  Concatenation(Vec<ConcatPart>, Origin),
  /// Merge stack awaiting resolution before merging; the first element wins.
  DelayedMerge(Vec<ConfigValue>, Origin),
  /// Copy of a value that is written in another field and still evaluated there.
  Copied {
    /// The field that the value is written in.
    field: ConfigPath,
    /// The value, or the whole merge stack of the field.
    value: Box<ConfigValue>,
    /// The reference that has read the field. The copy answers in its place.
    reading: CopiedReading,
  },
}

impl Unresolved {
  /// Returns the source [`Origin`] attached to this unresolved node.
  pub fn origin(&self) -> &Origin {
    match self {
      | Self::Substitution { origin, .. } | Self::Concatenation(_, origin) | Self::DelayedMerge(_, origin) => origin,
      | Self::Copied { value, .. } => value.origin(),
    }
  }

  pub(crate) fn write_concise(&self, out: &mut String) {
    match self {
      | Self::Substitution { path, optional, list_suffix, .. } => {
        out.push_str(if *optional { "${?" } else { "${" });
        out.push_str(&path.render());
        out.push_str(if *list_suffix { "[]}" } else { "}" });
      },
      | Self::Concatenation(parts, _) => ConcatPart::write_concise(parts, out),
      | Self::DelayedMerge(layers, _) => {
        for (idx, layer) in layers.iter().rev().enumerate() {
          if idx > 0 {
            out.push(',');
          }
          layer.write_json(out);
        }
      },
      | Self::Copied { value, .. } => value.write_json(out),
    }
  }
}

impl PartialEq for Unresolved {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (
        Self::Substitution { path: a_path, include_keys: a_keys, optional: a_opt, list_suffix: a_list, .. },
        Self::Substitution { path: b_path, include_keys: b_keys, optional: b_opt, list_suffix: b_list, .. },
      ) => a_path == b_path && a_keys == b_keys && a_opt == b_opt && a_list == b_list,
      | (Self::Concatenation(a, _), Self::Concatenation(b, _)) => a == b,
      | (Self::DelayedMerge(a, _), Self::DelayedMerge(b, _)) => a == b,
      | (
        Self::Copied { field: a_field, value: a, reading: a_reading },
        Self::Copied { field: b_field, value: b, reading: b_reading },
      ) => a_field == b_field && a == b && a_reading == b_reading,
      | _ => false,
    }
  }
}
