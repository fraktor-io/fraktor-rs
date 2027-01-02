// SPDX-License-Identifier: Apache-2.0

use serde::{Deserialize, Serialize};

/// One literal replacement in a `.qnt` file that makes the mutant of a
/// [`ManifestEntry`](super::ManifestEntry). `xtask itf-cache` applies it to a temporary copy of the
/// spec; a replay only reads it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutantEdit {
  /// Text that occurs exactly once in the edited file.
  pub find: String,
  /// Text that takes its place.
  pub replace: String,
  /// Repository-relative path of a `.qnt` file that the spec imports, or `None` for the spec itself.
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub file: Option<String>,
}
