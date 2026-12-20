// SPDX-License-Identifier: Apache-2.0
use super::*;
use serde_json::json;

fn sample_metadata(root: &Path) -> Value {
  json!({
    "packages": [
      { "name": "fraktor-alpha", "manifest_path": root.join("crates/fraktor-alpha/Cargo.toml") },
      { "name": "fraktor-beta", "manifest_path": root.join("crates/fraktor-beta/Cargo.toml") },
      { "name": "fraktor-examples", "manifest_path": root.join("crates/fraktor-examples/Cargo.toml") },
      { "name": "fraktor-remote-port", "manifest_path": root.join("crates/fraktor-remote-port/Cargo.toml") },
    ]
  })
}

fn sample_meta() -> RunMeta {
  RunMeta {
    commit:        "0123456789abcdef".into(),
    test_command:  "cargo test --locked --workspace --exclude fraktor-remote-port --tests".into(),
    runner_label:  "ubuntu-24.04".into(),
    runner_os:     "linux".into(),
    runner_arch:   "x86_64".into(),
    cpu_count:     Some(4),
    memory_mib:    Some(16384),
    build_seconds: Some(120),
    test_seconds:  Some(180),
    test_binaries: Some(42),
    tests_passed:  Some(1234),
  }
}

#[test]
fn render_success_includes_per_crate_totals_uncovered_areas_scope_and_metadata() {
  let root = Path::new("/workspace");
  let metadata = sample_metadata(root);
  let mut lines = Coverage::new();
  lines.insert(
    "/workspace/crates/fraktor-alpha/src/lib.rs".into(),
    BTreeMap::from([(1, true), (2, true), (3, false), (4, false)]),
  );
  lines.insert(
    "/workspace/crates/fraktor-alpha/src/extra.rs".into(),
    BTreeMap::from([(10, true), (11, true)]),
  );
  lines.insert(
    "/workspace/crates/fraktor-beta/src/core.rs".into(),
    BTreeMap::from([(1, true), (2, false), (3, false), (4, false)]),
  );

  let (headline, md) = render_success(&lines, &metadata, root, &sample_meta(), 15, "EXCLUDE_REGEX").unwrap();

  assert_eq!(headline, "Linux line coverage: 5/10 distinct lines (50.00%)");
  assert!(md.contains("| Commit | `0123456789abcdef` |"));
  assert!(md.contains("| Executed tests | 42 binaries, 1234 tests passed |"));
  assert!(md.contains("| Duration | build 120s, test 180s, collect 15s (total 315s) |"));
  assert!(md.contains("| Runner & resources | `ubuntu-24.04` (linux/x86_64, 4 vCPU, 16384 MiB RAM) |"));
  assert!(md.contains("| Runner cost basis | GitHub-hosted standard Linux runner"));
  assert!(md.contains("| `fraktor-alpha` | 4 | 6 | 66.67% |"));
  assert!(md.contains("| `fraktor-beta` | 1 | 4 | 25.00% |"));
  assert!(md.contains("| **Total** | **5** | **10** | **50.00%** |"));

  let beta_pos = md.find("| `crates/fraktor-beta/src/core.rs` | 3 | 1 / 4 | 25.00% |").unwrap();
  let alpha_pos = md.find("| `crates/fraktor-alpha/src/lib.rs` | 2 | 2 / 4 | 50.00% |").unwrap();
  assert!(beta_pos < alpha_pos, "file with more uncovered lines must appear first");
  assert!(!md.contains("crates/fraktor-alpha/src/extra.rs"), "fully covered file must not be in uncovered list");

  assert!(md.contains("**Feature selection**"));
  assert!(md.contains("**`no_std` scope**"));
  assert!(md.contains("EXCLUDE_REGEX"));
  assert!(md.contains("`fraktor-examples`:"));
  assert!(md.contains("`fraktor-remote-port`:"));
  assert!(md.contains("**Missing instrumentation & failure handling**"));
}

#[test]
fn render_success_handles_100_percent_coverage_and_rejects_empty_or_unmapped() {
  let root = Path::new("/workspace");
  let metadata = sample_metadata(root);

  let full = Coverage::from([(
    "/workspace/crates/fraktor-alpha/src/lib.rs".into(),
    BTreeMap::from([(1, true), (2, true)]),
  )]);
  let (_, md) = render_success(&full, &metadata, root, &RunMeta::default(), 3, "EX").unwrap();
  assert!(md.contains("None (100% of executable lines covered)."));

  let empty = Coverage::new();
  assert!(render_success(&empty, &metadata, root, &RunMeta::default(), 0, "EX").is_err());

  let unmapped = Coverage::from([("/other/src/lib.rs".into(), BTreeMap::from([(1, true)]))]);
  let err = render_success(&unmapped, &metadata, root, &RunMeta::default(), 0, "EX").unwrap_err();
  assert!(err.to_string().contains("unmapped source file"));
}
