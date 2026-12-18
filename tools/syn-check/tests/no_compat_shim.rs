// SPDX-License-Identifier: Apache-2.0
//! Each backward-compatibility form `no-compat-shim` rejects, and the look-alikes it keeps.
use std::{env, fs, process};

use syn_check::{layout::Layout, options::Options};

/// The lines of the findings in a file holding `source`.
fn lines(source: &str) -> Vec<usize> {
  let dir = env::temp_dir().join(format!("no-compat-shim-{}-{}", process::id(), source.len()));
  fs::create_dir_all(&dir).unwrap();
  let path = dir.join("lib.rs");
  fs::write(&path, source).unwrap();
  let options = Options { layout: Layout::Ng, rules: Some(vec!["no-compat-shim".to_string()]) };
  let report = syn_check::run(&[path], &options).expect("run the checker");
  fs::remove_dir_all(dir).unwrap();
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  report.violations.iter().map(|violation| violation.position.line).collect()
}

#[test]
fn deprecated_anywhere_is_rejected() {
  let source = "#[deprecated]\npub fn old() {}\npub struct S {\n  #[deprecated(note = \"x\")]\n  pub f: u8,\n}\n";
  assert_eq!(lines(source), [1, 4]);
}

#[test]
fn same_name_alias_of_a_moved_type_is_rejected() {
  assert_eq!(lines("pub type Thing = sub::Thing;\n"), [1]);
  assert_eq!(lines("pub(crate) type Thing = crate::sub::Thing;\n"), [1]);
}

#[test]
fn other_aliases_are_kept() {
  let source = "pub type Arc<T> = sync::Arc<T>;\npub type Other = sub::Thing;\npub type Thing = Thing2;\ntype Thing = sub::Thing;\npub type Map = sub::Map<u8>;\n";
  assert_eq!(lines(source), Vec::<usize>::new());
}

#[test]
fn glob_reexports_are_rejected() {
  let source = "pub use a::*;\npub(crate) use b::{c, d::*};\nuse e::*;\npub(self) use f::*;\npub use g::{h, i};\n";
  assert_eq!(lines(source), [1, 2]);
}
