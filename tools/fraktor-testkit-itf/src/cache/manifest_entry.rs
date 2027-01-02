// SPDX-License-Identifier: Apache-2.0

use serde::{Deserialize, Serialize};

use super::{MutantEdit, TraceKind};

/// One hash-verified cached ITF trace entry in `itf-cache/manifests/<spec_stem>.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestEntry {
  /// Canonical repository-relative path to the root `.qnt` specification.
  pub spec: String,
  /// Canonical repository-relative path to the cached `.itf.json` file.
  pub trace: String,
  /// Whether traces come from `quint run` or `quint test`.
  pub kind: TraceKind,
  /// Optional Quint main module name.
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub main: Option<String>,
  /// Optional Quint init action name (`kind == Run`).
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub init: Option<String>,
  /// Optional Quint step action name (`kind == Run`).
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub step: Option<String>,
  /// Optional Quint test name (`kind == Test`).
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub test: Option<String>,
  /// Optional RNG seed passed to Quint.
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub seed: Option<String>,
  /// Optional trace sample count passed to Quint.
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub max_samples: Option<usize>,
  /// Optional step limit per trace (`kind == Run`).
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub max_steps: Option<usize>,
  /// Whether `--mbt` metadata variables are enabled during `quint run`.
  #[serde(default, skip_serializing_if = "is_false")]
  pub mbt: bool,
  /// Edits that make the mutant from the `.qnt` files that `qnt_closure_hash` covers.
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub mutant_edits: Vec<MutantEdit>,
  /// Lowercase hex SHA-256 over the root `.qnt` file and all transitively imported `.qnt` files.
  pub qnt_closure_hash: String,
  /// Lowercase hex SHA-256 over the raw cached ITF JSON file bytes.
  pub itf_json_hash: String,
}

#[expect(clippy::trivially_copy_pass_by_ref, reason = "serde skip_serializing_if requires a shared reference")]
const fn is_false(value: &bool) -> bool {
  !*value
}
