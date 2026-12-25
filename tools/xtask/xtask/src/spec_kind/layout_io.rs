// SPDX-License-Identifier: Apache-2.0
//! Filesystem and lockfile text parsing helpers for `xtask spec-kind` layout checks (#2782, #2846).

use std::{collections::BTreeSet, fs, path::Path};

use spec_kind_domain::layout::{judge_lock_row_order, LockRowOrder};

use super::layout::LOCK_PATH;

pub(super) const LOCK_EPOCH_PREFIX: &str = "# spec-layout-epoch:";

pub(super) fn add_group_bundle_stem(crate_dir: &str, stems: &mut BTreeSet<String>) {
  if let Some(group) = crate_dir.strip_prefix("crates/").and_then(|rest| rest.strip_suffix("/bundle")) {
    let group_bundle = format!("{group}_bundle");
    let suffix = format!("_{group_bundle}");
    if stems.iter().any(|stem| stem == &group_bundle || stem.ends_with(&suffix)) {
      stems.insert(group_bundle);
    }
  }
}

pub(super) fn bundle_impl_stems(root: &Path, crate_dir: &str) -> BTreeSet<String> {
  let src_dir = root.join(crate_dir).join("src");
  let mut stems = BTreeSet::new();
  collect_leaf_rs_stems(&src_dir, &mut stems);
  add_group_bundle_stem(crate_dir, &mut stems);
  stems
}

fn collect_leaf_rs_stems(dir: &Path, out: &mut BTreeSet<String>) {
  let Ok(entries) = fs::read_dir(dir) else { return };
  let mut subdirs = BTreeSet::new();
  let mut rs_files = Vec::new();
  for entry in entries.flatten() {
    let path = entry.path();
    let name = entry.file_name().to_string_lossy().into_owned();
    if path.is_dir() {
      subdirs.insert(name);
      collect_leaf_rs_stems(&path, out);
    } else if let Some(stem) = name.strip_suffix(".rs") {
      rs_files.push(stem.to_owned());
    }
  }
  for stem in rs_files {
    if matches!(stem.as_str(), "lib" | "mod" | "tests") || stem.ends_with("_test") || subdirs.contains(&stem) {
      continue;
    }
    out.insert(stem);
  }
}

fn spec_stem(file_name: &str) -> &str {
  for suffix in ["_contract.qnt", "_boundary.qnt", "_impl.qnt", ".qnt"] {
    if let Some(stem) = file_name.strip_suffix(suffix) {
      return stem;
    }
  }
  file_name
}

pub(super) fn spec_matches_bundle_src(file_name: &str, bundle_stems: &BTreeSet<String>) -> bool {
  let stem = spec_stem(file_name);
  bundle_stems
    .iter()
    .any(|module| stem == module.as_str() || stem.strip_prefix(module.as_str()).is_some_and(|r| r.starts_with('_')))
}

pub(super) fn parse_lock(text: &str, label: &str) -> (BTreeSet<String>, Vec<String>) {
  let mut rows = BTreeSet::new();
  let mut errors = Vec::new();
  let mut previous: Option<&str> = None;

  for (idx, raw_line) in text.lines().enumerate() {
    let line_no = idx + 1;
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    match judge_lock_row_order(rows.contains(line), previous.is_some_and(|prev| line < prev)) {
      | LockRowOrder::Duplicate => {
        errors.push(format!(
          "[LAYOUT_LOCK_INVALID] {label}:{line_no}: duplicate row `{line}`\n  fix: remove duplicate rows and keep \
           {LOCK_PATH} sorted"
        ));
      },
      | LockRowOrder::Unsorted => {
        if let Some(prev) = previous {
          errors.push(format!(
            "[LAYOUT_LOCK_INVALID] {label}:{line_no}: unsorted row `{line}` appears after `{prev}`\n  fix: sort rows \
             lexicographically in {LOCK_PATH}"
          ));
        }
        previous = Some(line);
        rows.insert(line.to_owned());
      },
      | LockRowOrder::Ok => {
        previous = Some(line);
        rows.insert(line.to_owned());
      },
    }
  }
  (rows, errors)
}

pub(super) fn parse_lock_epoch(text: &str) -> u32 {
  text.lines().find_map(|line| line.trim().strip_prefix(LOCK_EPOCH_PREFIX)?.trim().parse::<u32>().ok()).unwrap_or(1)
}
