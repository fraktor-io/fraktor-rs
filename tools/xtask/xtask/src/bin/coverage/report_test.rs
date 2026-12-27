// SPDX-License-Identifier: Apache-2.0
use std::process::Stdio;

use serde_json::json;

use super::*;

fn lcov_record(path: &Path) -> String {
  format!("SF:{}\nDA:1,1\nDA:2,0\nLF:2\nLH:1\nend_of_record\n", path.display())
}

fn is_excluded(path: &str) -> bool {
  let mut grep =
    Command::new("grep").args(["-qE", EXCLUDE]).stdin(Stdio::piped()).spawn().expect("grep must be installed");
  writeln!(grep.stdin.take().unwrap(), "{path}").unwrap();
  match grep.wait().unwrap().code() {
    | Some(0) => true,
    | Some(1) => false,
    | code => panic!("grep failed on {path}: {code:?}"),
  }
}

#[test]
fn exclude_matches_test_and_generated_sources_only() {
  for path in [
    "/workspace/crates/a/src/lib_test.rs",
    "/workspace/crates/a/src/tests.rs",
    "/workspace/crates/a/src/generated/lib.rs",
    "/workspace/crates/a/src/wire.generated.rs",
    "/workspace/crates/a/tests/lib.rs",
    "/workspace/crates/a/benches/lib.rs",
    "/workspace/crates/a/build.rs",
  ] {
    assert!(is_excluded(path), "{path}");
  }
  for path in [
    "/workspace/crates/a/src/lib.rs",
    "/workspace/crates/a/src/latest.rs",
    "/checkout/fraktor-remote-port/src/tls/tls_error.rs",
  ] {
    assert!(!is_excluded(path), "{path}");
  }
}

fn sample_roots(root: &Path) -> Vec<PathBuf> {
  let metadata = json!({
    "packages": [
      { "name": "fraktor-actor", "manifest_path": root.join("crates/actor/bundle/Cargo.toml") },
      { "name": "fraktor-testkit-pbt", "manifest_path": root.join("tools/fraktor-testkit-pbt/Cargo.toml") },
      { "name": "fraktor-examples", "manifest_path": root.join("examples/Cargo.toml") },
      { "name": "fraktor-remote-port", "manifest_path": root.join("crates/remote/port/Cargo.toml") },
    ]
  });
  workspace::measured_packages(&metadata).unwrap().into_iter().map(|(_, src)| src).collect()
}

#[test]
fn include_accepts_crates_and_tools_workspace_member_src_files() {
  let root = Path::new("/workspace");
  let src_roots = sample_roots(root);
  let actor_file = root.join("crates/actor/bundle/src/lib.rs");
  let pbt_file = root.join("tools/fraktor-testkit-pbt/src/rng/split_mix64.rs");
  let records = format!("{}{}", lcov_record(&actor_file), lcov_record(&pbt_file));
  let mut lines = Coverage::new();

  include(&mut lines, &records, &src_roots).expect("crates/ and tools/ member src files must be accepted");

  assert_eq!(lines.get(actor_file.to_str().unwrap()), Some(&BTreeMap::from([(1, true), (2, false)])));
  assert_eq!(lines.get(pbt_file.to_str().unwrap()), Some(&BTreeMap::from([(1, true), (2, false)])));
}

// Every binary that links the port carries the mappings of its `Display` code (#3307).
#[test]
fn include_accepts_the_executable_sources_of_the_remote_port_crate() {
  let root = Path::new("/workspace");
  let tls_error = root.join("crates/remote/port/src/tls/tls_error.rs");
  let mut lines = Coverage::new();

  include(&mut lines, &lcov_record(&tls_error), &sample_roots(root)).expect("the port crate is measured");

  assert_eq!(lines.get(tls_error.to_str().unwrap()), Some(&BTreeMap::from([(1, true), (2, false)])));
}

#[test]
fn include_rejects_out_of_workspace_non_src_and_omitted_crate_files() {
  let root = Path::new("/workspace");
  let src_roots = sample_roots(root);
  let rejected = [
    root.join("tools/fraktor-testkit-pbt/tests/negative_control_test.rs"),
    root.join("tools/fraktor-testkit-pbt/src"),
    root.join("tools/fraktor-testkit-pbt/src/../tests/negative_control_test.rs"),
    root.join("tools/fraktor-testkit-pbt/src2/lib.rs"),
    root.join("crates/unregistered-crate/src/lib.rs"),
    root.join("examples/src/main.rs"),
    root.join("crates/remote/port/tests/tls_error.rs"),
    PathBuf::from("/outside/tools/fraktor-testkit-pbt/src/lib.rs"),
  ];

  for path in rejected {
    let mut lines = Coverage::new();
    let error = include(&mut lines, &lcov_record(&path), &src_roots).unwrap_err();
    assert!(error.to_string().contains("unexpected source"), "{}: {error}", path.display());
    assert!(lines.is_empty(), "{}: rejected record must not mutate coverage lines", path.display());
  }
}

#[test]
fn include_rejects_batch_atomically_when_second_record_is_out_of_scope() {
  let root = Path::new("/workspace");
  let src_roots = sample_roots(root);
  let valid = root.join("tools/fraktor-testkit-pbt/src/lib.rs");
  let invalid = root.join("tools/fraktor-testkit-pbt/tests/negative_control_test.rs");
  let records = format!("{}{}", lcov_record(&valid), lcov_record(&invalid));
  let mut lines = Coverage::new();

  let error = include(&mut lines, &records, &src_roots).unwrap_err();

  assert!(error.to_string().contains("unexpected source"), "{error}");
  assert!(lines.is_empty());
}
