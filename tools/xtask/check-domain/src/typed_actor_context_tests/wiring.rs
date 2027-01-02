// SPDX-License-Identifier: Apache-2.0
//! The test files that the test kit names directly: a `[[test]]` of its manifest, or a line
//! `mod <name>;` of `tests/integration.rs`. Nothing follows a name any further.

use alloc::{
  collections::BTreeSet,
  string::{String, ToString},
  vec::Vec,
};

use super::text::mask;

/// The names in the lines `path = "tests/<name>.rs"` of the `[[test]]` tables, with any spaces
/// around the `=`.
pub fn manifest_tests(manifest: &str) -> BTreeSet<String> {
  let (mut names, mut table) = (BTreeSet::new(), "");
  for line in manifest.lines().map(str::trim) {
    if line.starts_with('[') {
      table = line;
    } else if table == "[[test]]" {
      let path = line.split_once('=').filter(|(key, _)| key.trim_end() == "path").map(|(_, path)| path.trim_start());
      let name = path.and_then(|path| path.strip_prefix("\"tests/")?.strip_suffix(".rs\""));
      names.extend(name.map(ToString::to_string));
    }
  }
  names
}

/// The names in the lines `mod <name>;` that are not indented. A line directly below an attribute
/// does not count, because the attribute may move the module or leave it out.
pub fn harness_modules(source: &[char]) -> BTreeSet<String> {
  let masked: String = mask(source).into_iter().collect();
  let lines: Vec<_> = masked.lines().map(str::trim_end).filter(|line| !line.is_empty()).collect();
  let above = [""].into_iter().chain(lines.iter().copied());
  let free = above.zip(&lines).filter(|(above, _)| !above.ends_with(']'));
  free.filter_map(|(_, line)| line.strip_prefix("mod ")?.strip_suffix(';').map(ToString::to_string)).collect()
}
