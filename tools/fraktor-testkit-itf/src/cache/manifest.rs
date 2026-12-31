// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, fs, path::Path};

use serde::{Deserialize, Serialize};

use super::{qnt_closure::is_safe_rel_path, CacheError, ManifestEntry};

/// Manifest file of one spec stem, binding `.qnt` transitive closures to cached ITF JSON trace
/// files.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
  /// Manifest schema version (must equal [`Self::SCHEMA_VERSION`]).
  pub schema_version: u32,
  /// Sorted map from entry identifier to its hash-verified specification and trace metadata.
  pub entries: BTreeMap<String, ManifestEntry>,
}

impl Manifest {
  /// Currently supported manifest schema version.
  pub const SCHEMA_VERSION: u32 = 1;

  /// Repository-relative directory of the manifest files, one `<spec_stem>.json` for each spec
  /// stem.
  pub const DIR_REL_PATH: &'static str = "itf-cache/manifests";

  /// Repository-relative path of the manifest file that owns `entry_id`, or `None` when the ID does
  /// not have the form `<spec_stem>/<name>`.
  #[must_use]
  pub fn owning_rel_path(entry_id: &str) -> Option<String> {
    let (stem, name) = entry_id.split_once('/')?;
    (is_safe_rel_path(stem) && !name.is_empty()).then(|| format!("{}/{stem}.json", Self::DIR_REL_PATH))
  }

  /// Loads and validates the top-level schema version of a manifest JSON file.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError::ManifestIo`] if reading fails or [`CacheError::InvalidManifest`] if
  /// parsing fails or `schema_version` is unsupported.
  pub fn load(path: &Path) -> Result<Self, CacheError> {
    let raw = fs::read_to_string(path)
      .map_err(|err| CacheError::ManifestIo { path: path.display().to_string(), detail: err.to_string() })?;
    Self::from_json_str(&raw)
  }

  /// Parses and validates the schema version of a manifest JSON string.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError::InvalidManifest`] if JSON decoding fails or `schema_version` is
  /// unsupported.
  pub fn from_json_str(raw: &str) -> Result<Self, CacheError> {
    let manifest: Self =
      serde_json::from_str(raw).map_err(|err| CacheError::InvalidManifest { detail: err.to_string() })?;
    if manifest.schema_version != Self::SCHEMA_VERSION {
      return Err(CacheError::InvalidManifest {
        detail: format!(
          "unsupported schema_version `{}` (expected `{}`)",
          manifest.schema_version,
          Self::SCHEMA_VERSION
        ),
      });
    }
    Ok(manifest)
  }
}
