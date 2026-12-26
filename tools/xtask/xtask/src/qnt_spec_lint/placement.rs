// SPDX-License-Identifier: Apache-2.0
//! Where a `0.2.x` spec lies. No lockfile excuses one.

use std::{
  collections::{BTreeMap, BTreeSet},
  path::Path,
};

use serde_json::Value;
use spec_kind_domain::{
  layout::{subdir_matches, suffix_matches},
  Declared, Kind,
};

use super::diagnostic::Findings;
use crate::{
  spec_kind::{
    files,
    layout::{check_spec_layout, classify_subdir, classify_suffix, expected_subdir, expected_suffix},
    layout_io::bundle_impl_stems,
  },
  workspace_crates::{load_product_crates, WorkspaceCrate},
};

/// The crates of the workspace and the crates that the positive replays of each spec target.
pub(super) struct Owners {
  crates:  Vec<WorkspaceCrate>,
  targets: BTreeMap<String, BTreeSet<String>>,
}

impl Owners {
  pub(super) fn read(root: &Path) -> Result<Self, String> {
    let mut targets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (file, text) in files(root, "mbt-replays", "json")? {
      let entry: Value = serde_json::from_str(&text).map_err(|err| format!("{file}: {err}"))?;
      if let (Some("positive"), Some(spec), Some(target)) =
        (entry["role"].as_str(), entry["spec"].as_str(), entry["target_crate"].as_str())
      {
        targets.entry(spec.to_owned()).or_default().insert(target.to_owned());
      }
    }
    Ok(Self { crates: load_product_crates(root)?, targets })
  }

  /// Whether the crate of the spec owns what the spec states.
  pub(super) fn check(&self, root: &Path, path: &str, kind: Kind, found: &mut Findings<'_>) {
    let stems = path.split_once("/specs/").map(|(dir, _)| bundle_impl_stems(root, dir)).unwrap_or_default();
    let targets = self.targets.get(path).cloned().unwrap_or_default();
    let findings = check_spec_layout(path, Declared::Kind(kind), &targets, &self.crates, &stems);
    for finding in findings.into_iter().filter(|finding| finding.code == "SPEC_OWNING_CRATE") {
      found.add(1, "owning-crate", finding.detail, finding.fix);
    }
  }
}

/// The directory below `specs/` and the end of the file name, for crates and tools alike.
pub(super) fn check(path: &str, kind: Kind, found: &mut Findings<'_>) {
  let (directory, suffix) = (expected_subdir(kind), expected_suffix(kind));
  let (owner, below) = path.rsplit_once("/specs/").unwrap_or(("", path));
  let (observed, file) = match below.rsplit_once('/') {
    | Some((observed, file)) => (Some(observed), file),
    | None => (None, below),
  };
  if owner.is_empty() || !subdir_matches(kind, classify_subdir(observed)) {
    let help = format!("move it to the `specs/{directory}/` of its owner");
    found.add(1, "placement", format!("an `{directory}` spec does not lie in `specs/{directory}/`"), help);
  }
  if !suffix_matches(kind, classify_suffix(file)) {
    let also = if kind == Kind::Boundary { ", or `_rules.qnt` for rules alone" } else { "" };
    let help = format!("end the file name with `{suffix}`{also}");
    found.add(1, "file-name", format!("`{file}` does not end as an `{directory}` spec"), help);
  }
}
