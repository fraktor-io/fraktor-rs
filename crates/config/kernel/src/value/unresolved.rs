// SPDX-License-Identifier: Apache-2.0

//! Unresolved HOCON value nodes awaiting substitution resolution.

use alloc::{string::String, vec::Vec};

use crate::value::{ConcatPart, ConfigPath, ConfigValue, Origin};

/// Unresolved expression node preserved in a [`ConfigValue`] tree until [`crate::Config::resolve`]
/// evaluates it.
#[derive(Debug, Clone)]
pub enum Unresolved {
  /// `${path}` or `${?path}` substitution reference.
  Substitution {
    /// Target path expression to look up from the configuration root.
    path: ConfigPath,
    /// Whether the substitution is optional (`${?path}`).
    optional: bool,
    /// Source origin where the substitution appeared.
    origin: Origin,
  },
  /// Value concatenation containing at least one unresolved part.
  Concatenation(Vec<ConcatPart>, Origin),
  /// Merge stack awaiting resolution before merging; the first element wins.
  DelayedMerge(Vec<ConfigValue>, Origin),
}

impl Unresolved {
  /// Returns the source [`Origin`] attached to this unresolved node.
  pub fn origin(&self) -> &Origin {
    match self {
      | Self::Substitution { origin, .. } | Self::Concatenation(_, origin) | Self::DelayedMerge(_, origin) => origin,
    }
  }

  pub(crate) fn write_concise(&self, out: &mut String) {
    match self {
      | Self::Substitution { path, optional, .. } => {
        out.push_str(if *optional { "${?" } else { "${" });
        out.push_str(&path.render());
        out.push('}');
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
    }
  }
}

impl PartialEq for Unresolved {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (
        Self::Substitution { path: a_path, optional: a_opt, .. },
        Self::Substitution { path: b_path, optional: b_opt, .. },
      ) => a_path == b_path && a_opt == b_opt,
      | (Self::Concatenation(a, _), Self::Concatenation(b, _)) => a == b,
      | (Self::DelayedMerge(a, _), Self::DelayedMerge(b, _)) => a == b,
      | _ => false,
    }
  }
}
