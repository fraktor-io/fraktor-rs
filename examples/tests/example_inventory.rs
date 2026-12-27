// SPDX-License-Identifier: Apache-2.0

//! Finds the examples on disk and in `Cargo.toml` for the other integration tests.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
};

pub(crate) fn manifest_dir() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

pub(crate) fn read(path: &Path) -> String {
  fs::read_to_string(path).unwrap_or_else(|err| panic!("failed to read {}: {err}", path.display()))
}

/// Returns the files below `root` that have `extension`, relative to `root`, without the extension
/// and with `/` as the separator (for example `actor/classic/classic_timers`).
pub(crate) fn relative_stems(root: &Path, extension: &str) -> BTreeSet<String> {
  let mut stems = BTreeSet::new();
  let mut dirs = vec![root.to_path_buf()];
  while let Some(dir) = dirs.pop() {
    for entry in fs::read_dir(&dir).unwrap_or_else(|err| panic!("failed to read {}: {err}", dir.display())) {
      let path = entry.unwrap_or_else(|err| panic!("failed to read entry in {}: {err}", dir.display())).path();
      if path.is_dir() {
        dirs.push(path);
      } else if path.extension().and_then(|ext| ext.to_str()) == Some(extension) {
        let relative = path.strip_prefix(root).expect("the walk stays below its root").with_extension("");
        let parts: Vec<&str> =
          relative.iter().map(|part| part.to_str().expect("example paths must be UTF-8")).collect();
        stems.insert(parts.join("/"));
      }
    }
  }
  stems
}

/// Returns the last part of a relative stem, which is the name Cargo knows the example by.
pub(crate) fn example_name(stem: &str) -> &str {
  stem.rsplit('/').next().unwrap_or(stem)
}

/// Maps each example name to its relative stem below `examples/examples/`.
pub(crate) fn examples_by_name() -> BTreeMap<String, String> {
  let mut examples = BTreeMap::new();
  for stem in relative_stems(&manifest_dir().join("examples"), "rs") {
    let name = example_name(&stem).to_string();
    if let Some(other) = examples.insert(name, stem.clone()) {
      panic!("`{other}` and `{stem}` have the same example name");
    }
  }
  assert!(!examples.is_empty(), "expected at least one runnable example under examples/examples/");
  examples
}

/// Returns `(name, path)` for each `[[example]]` entry of a manifest, in order.
pub(crate) fn registered_examples(manifest: &str) -> Vec<(String, String)> {
  manifest
    .split("[[example]]")
    .skip(1)
    .map(|section| {
      let entry = section.split("\n[").next().unwrap_or(section);
      let value = |key: &str| {
        entry
          .lines()
          .find_map(|line| line.trim().strip_prefix(key)?.trim_start().strip_prefix('='))
          .map(|value| value.trim().trim_matches('"').to_string())
          .unwrap_or_else(|| panic!("an [[example]] entry has no `{key}`:{entry}"))
      };
      (value("name"), value("path"))
    })
    .collect()
}
