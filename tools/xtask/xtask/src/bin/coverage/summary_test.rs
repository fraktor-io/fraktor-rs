// SPDX-License-Identifier: Apache-2.0
use std::path::PathBuf;

use serde_json::json;

use super::*;

fn sample_metadata(root: &Path) -> Value {
  json!({
    "packages": [
      { "name": "fraktor-alpha", "manifest_path": root.join("crates/fraktor-alpha/Cargo.toml") },
      { "name": "fraktor-beta", "manifest_path": root.join("crates/fraktor-beta/Cargo.toml") },
      { "name": "fraktor-testkit-pbt", "manifest_path": root.join("tools/fraktor-testkit-pbt/Cargo.toml") },
      { "name": "fraktor-examples", "manifest_path": root.join("examples/Cargo.toml") },
      { "name": "fraktor-remote-port", "manifest_path": root.join("crates/remote/port/Cargo.toml") },
    ]
  })
}

fn sample_meta() -> RunMeta {
  RunMeta {
    commit:        "0123456789abcdef".into(),
    test_command:  "cargo test --locked --workspace --tests".into(),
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
  lines.insert("/workspace/crates/fraktor-alpha/src/extra.rs".into(), BTreeMap::from([(10, true), (11, true)]));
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
  assert!(md.contains("`fraktor-remote-port`: not instrumented in this run"));
  assert!(md.contains("**Missing instrumentation & failure handling**"));
}

#[test]
fn render_success_handles_100_percent_coverage_and_rejects_empty_or_unmapped() {
  let root = Path::new("/workspace");
  let metadata = sample_metadata(root);

  let full =
    Coverage::from([("/workspace/crates/fraktor-alpha/src/lib.rs".into(), BTreeMap::from([(1, true), (2, true)]))]);
  let (_, md) = render_success(&full, &metadata, root, &RunMeta::default(), 3, "EX").unwrap();
  assert!(md.contains("None (100% of executable lines covered)."));

  let empty = Coverage::new();
  assert!(render_success(&empty, &metadata, root, &RunMeta::default(), 0, "EX").is_err());

  let unmapped = Coverage::from([("/other/src/lib.rs".into(), BTreeMap::from([(1, true)]))]);
  let err = render_success(&unmapped, &metadata, root, &RunMeta::default(), 0, "EX").unwrap_err();
  assert!(err.to_string().contains("unmapped source file"));

  let omitted = Coverage::from([("/workspace/examples/src/main.rs".into(), BTreeMap::from([(1, true)]))]);
  let omitted_err = render_success(&omitted, &metadata, root, &RunMeta::default(), 0, "EX").unwrap_err();
  assert!(omitted_err.to_string().contains("unmapped source file"));

  let port_only =
    Coverage::from([("/workspace/crates/remote/port/src/tls/tls_error.rs".into(), BTreeMap::from([(1, true)]))]);
  let (_, port_md) = render_success(&port_only, &metadata, root, &RunMeta::default(), 0, "EX").unwrap();
  assert!(port_md.contains("| `fraktor-remote-port` | 1 | 1 | 100.00% |"));

  let tools_only = Coverage::from([(
    "/workspace/tools/fraktor-testkit-pbt/src/lib.rs".into(),
    BTreeMap::from([(1, true), (2, false)]),
  )]);
  let (headline, tools_md) = render_success(&tools_only, &metadata, root, &RunMeta::default(), 2, "EX").unwrap();
  assert_eq!(headline, "Linux line coverage: 1/2 distinct lines (50.00%)");
  assert!(tools_md.contains("| `fraktor-testkit-pbt` | 1 | 2 | 50.00% |"));
  assert!(tools_md.contains("| `tools/fraktor-testkit-pbt/src/lib.rs` | 1 | 1 / 2 | 50.00% |"));
}

fn temp_diagnostics_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("coverage-summary-test-{tag}-{}", std::process::id()));
  if dir.exists() {
    fs::remove_dir_all(&dir).unwrap();
  }
  fs::create_dir_all(&dir).unwrap();
  dir
}

#[test]
fn failure_summary_marks_skipped_and_incomplete_gates_honestly() {
  let dir = temp_diagnostics_dir("gates");

  // All-merge failure: export and reconciliation never ran.
  let all_merge_failed = render_failure(
    RunOutcomes {
      complete:       false,
      merged_count:   0,
      exported_count: 0,
      export_failed:  false,
      reconcile_ok:   false,
      has_lines:      false,
    },
    &dir,
  )
  .unwrap();
  assert!(all_merge_failed.contains("| Profile inventory complete | `failed` |"));
  assert!(all_merge_failed.contains("| Per-object LLVM export | `skipped` |"));
  assert!(all_merge_failed.contains("| Reconciliation & workspace scope | `skipped` |"));

  // Per-object export failure when another object exported and covered scope:
  // reconciliation must not be reported as passed.
  let partial_export_failed = render_failure(
    RunOutcomes {
      complete:       true,
      merged_count:   2,
      exported_count: 1,
      export_failed:  true,
      reconcile_ok:   true,
      has_lines:      true,
    },
    &dir,
  )
  .unwrap();
  assert!(partial_export_failed.contains("| Profile inventory complete | `passed` |"));
  assert!(partial_export_failed.contains("| Per-object LLVM export | `failed` |"));
  assert!(partial_export_failed.contains("| Reconciliation & workspace scope | `incomplete` |"));

  // All exports failed: reconciliation never ran at all.
  let all_export_failed = render_failure(
    RunOutcomes {
      complete:       true,
      merged_count:   2,
      exported_count: 0,
      export_failed:  true,
      reconcile_ok:   false,
      has_lines:      false,
    },
    &dir,
  )
  .unwrap();
  assert!(all_export_failed.contains("| Profile inventory complete | `passed` |"));
  assert!(all_export_failed.contains("| Per-object LLVM export | `failed` |"));
  assert!(all_export_failed.contains("| Reconciliation & workspace scope | `skipped` |"));

  // Incomplete inventory (e.g. unowned profile or partial merge failure) while merged subset
  // exported.
  let incomplete_inventory = render_failure(
    RunOutcomes {
      complete:       false,
      merged_count:   1,
      exported_count: 1,
      export_failed:  false,
      reconcile_ok:   true,
      has_lines:      true,
    },
    &dir,
  )
  .unwrap();
  assert!(incomplete_inventory.contains("| Profile inventory complete | `failed` |"));
  assert!(incomplete_inventory.contains("| Per-object LLVM export | `incomplete` |"));
  assert!(incomplete_inventory.contains("| Reconciliation & workspace scope | `incomplete` |"));

  // Inventory and export passed, reconciliation failed (or produced empty lines).
  let reconcile_failed = render_failure(
    RunOutcomes {
      complete:       true,
      merged_count:   2,
      exported_count: 2,
      export_failed:  false,
      reconcile_ok:   false,
      has_lines:      true,
    },
    &dir,
  )
  .unwrap();
  assert!(reconcile_failed.contains("| Profile inventory complete | `passed` |"));
  assert!(reconcile_failed.contains("| Per-object LLVM export | `passed` |"));
  assert!(reconcile_failed.contains("| Reconciliation & workspace scope | `failed` |"));

  let empty_lines = render_failure(
    RunOutcomes {
      complete:       true,
      merged_count:   1,
      exported_count: 1,
      export_failed:  false,
      reconcile_ok:   true,
      has_lines:      false,
    },
    &dir,
  )
  .unwrap();
  assert!(empty_lines.contains("| Reconciliation & workspace scope | `failed` |"));

  fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn failure_diagnostics_include_all_export_errors_and_nonzero_status_lines() {
  let dir = temp_diagnostics_dir("diagnostics");
  fs::write(
    dir.join("inventory.log"),
    concat!(
      "rustc 1.100.1 (20ddd0171 2026-11-25)\n",
      "binary: rustc\n",
      "commit-hash: 20ddd01716a87c0fcf06ae4752d85a4abc15bcdf\n",
      "commit-date: 2026-11-25\n",
      "host: x86_64-unknown-linux-gnu\n",
      "release: 1.100.1\n",
      "LLVM version: 23.1.5\n",
      "LLVM (http://llvm.org/):\n",
      "  LLVM version 23.1.5-rust-1.100.1-stable\n",
      "  Optimized build.\n",
      "aaaa\t/workspace/coverage-work/target/one\t/workspace/coverage-work/raw/one/aaaa-1-1.profraw\n",
      "/workspace/coverage-work/target/one: empty LCOV despite mapped files\n",
      "/workspace/coverage-work/target/two: missing file inventory\n",
      "missing launch cccc /workspace/coverage-work/raw/three\n",
    ),
  )
  .unwrap();

  let obj_a = dir.join("aaaa");
  fs::create_dir(&obj_a).unwrap();
  fs::write(
    obj_a.join("status"),
    concat!(
      "lcov exit status: 0 mismatches=0\n",
      "summary exit status: 0 mismatches=0\n",
      "inventory exit status: 0 mismatches=0\n",
    ),
  )
  .unwrap();

  let obj_b = dir.join("bbbb");
  fs::create_dir(&obj_b).unwrap();
  fs::write(
    obj_b.join("status"),
    concat!(
      "lcov exit status: 1 mismatches=0\n",
      "views signal: 6 (SIGABRT) mismatches=0\n",
      "summary exit status: 0 mismatches=12\n",
      "merge failed: bad profraw\n",
    ),
  )
  .unwrap();

  let md = render_failure(
    RunOutcomes {
      complete:       true,
      merged_count:   2,
      exported_count: 0,
      export_failed:  true,
      reconcile_ok:   false,
      has_lines:      false,
    },
    &dir,
  )
  .unwrap();

  assert!(md.contains("- `/workspace/coverage-work/target/one: empty LCOV despite mapped files`"));
  assert!(md.contains("- `/workspace/coverage-work/target/two: missing file inventory`"));
  assert!(md.contains("- `missing launch cccc /workspace/coverage-work/raw/three`"));
  assert!(md.contains("- `bbbb: lcov exit status: 1 mismatches=0`"));
  assert!(md.contains("- `bbbb: views signal: 6 (SIGABRT) mismatches=0`"));
  assert!(md.contains("- `bbbb: summary exit status: 0 mismatches=12`"));
  assert!(md.contains("- `bbbb: merge failed: bad profraw`"));

  assert!(!md.contains("rustc 1.100.1"));
  assert!(!md.contains("Optimized build."));
  assert!(!md.contains("aaaa-1-1.profraw"));
  assert!(!md.contains("aaaa: lcov exit status: 0 mismatches=0"));

  fs::remove_dir_all(&dir).unwrap();
}
