// SPDX-License-Identifier: Apache-2.0
//! Inventory used by both the embedded and file-backed base checkouts.
use std::{collections::BTreeSet, fs, path::Path};

pub(crate) fn rust_files(dir: &Path) -> BTreeSet<String> {
  let Ok(entries) = fs::read_dir(dir) else { return BTreeSet::new() };
  entries
    .filter_map(Result::ok)
    .filter(|entry| entry.path().is_file())
    .filter_map(|entry| entry.file_name().into_string().ok())
    .filter(|name| name.ends_with(".rs"))
    .collect()
}
