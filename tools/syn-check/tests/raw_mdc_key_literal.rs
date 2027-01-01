// SPDX-License-Identifier: Apache-2.0
//! Cases for `raw-mdc-key-literal` (#4095).
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use syn_check::{layout::Layout, options::Options};

const CRATES: &str = "tests/ui/synthetic/raw-mdc-key-literal/crates";

/// The findings in the fixture `file`, as the line and the key in the message.
///
/// The rule skips every file below a `tests` directory, so this checks a copy outside of it.
fn findings(file: &str) -> Vec<(usize, String)> {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf =
    env::temp_dir().join(format!("raw-mdc-key-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let copy = root.join("crates").join(file);
  fs::create_dir_all(copy.parent().expect("a file has a directory")).expect("make the directory");
  fs::copy(Path::new(CRATES).join(file), &copy).expect("copy the fixture");
  let options = Options { layout: Layout::Ng, rules: Some(vec!["raw-mdc-key-literal".to_string()]) };
  let report = syn_check::run(&[copy], &options).expect("run the checker");
  fs::remove_dir_all(root).expect("remove the copy");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  let key = |message: &str| message.split('`').nth(1).expect("the message names the key").to_string();
  report.violations.iter().map(|found| (found.position.line, key(&found.message))).collect()
}

#[test]
fn the_rule_is_enabled_by_default() {
  assert!(syn_check::rule_ids().contains(&("raw-mdc-key-literal", true)));
}

/// 6: a raw string. 8: an argument of a macro. 13: a pattern.
#[test]
fn every_key_is_reported_wherever_its_literal_stands() {
  let expected = [
    (1, "pekkoSource"),
    (2, "sourceThread"),
    (5, "pekkoTimestamp"),
    (6, "sourceActorSystem"),
    (7, "pekkoAddress"),
    (8, "pekkoUid"),
    (13, "pekkoSource"),
  ];
  assert_eq!(findings("sample/src/raw_keys.rs"), expected.map(|(line, key)| (line, key.to_string())));
}

/// Another key, prose, a text that only contains a key, bytes, and an item under `#[cfg(test)]`.
#[test]
fn other_strings_are_not_reported() {
  assert_eq!(findings("sample/src/other_strings.rs"), []);
}

#[test]
fn only_the_defining_file_of_the_actor_domain_is_exempt() {
  assert_eq!(findings("actor/domain/src/event/mdc_keys.rs"), []);
  assert_eq!(findings("sample/src/mdc_keys.rs"), [(4, "pekkoSource".to_string())]);
}

#[test]
fn test_example_and_bench_files_are_out_of_scope() {
  for file in ["src/raw_keys_test.rs", "tests/raw_keys.rs", "examples/raw_keys.rs", "benches/raw_keys.rs"] {
    assert_eq!(findings(&format!("sample/{file}")), [], "{file}");
  }
}
