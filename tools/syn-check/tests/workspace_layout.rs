// SPDX-License-Identifier: Apache-2.0

//! Equivalence and negative-control tests across flat (`crates/fraktor-<group>-<role>`)
//! and two-level (`crates/<group>/<role>`) workspace layouts (#2184).

use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;

static NEXT_ID: AtomicUsize = AtomicUsize::new(0);

struct TempWorkspace {
  root: PathBuf,
}

impl TempWorkspace {
  fn new(label: &str) -> Self {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!("syn-check-layout-{label}-{}-{id}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("create temp dir");
    Self { root }
  }

  fn write(&self, rel: &str, content: &str) {
    let path = self.root.join(rel);
    if let Some(parent) = path.parent() {
      fs::create_dir_all(parent).expect("create parent dirs");
    }
    fs::write(path, content).expect("write fixture file");
  }

  fn path(&self) -> &Path {
    &self.root
  }
}

impl Drop for TempWorkspace {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.root);
  }
}

fn syn_check_bin() -> &'static str {
  env!("CARGO_BIN_EXE_syn-check")
}

fn pub_api_list_bin() -> &'static str {
  env!("CARGO_BIN_EXE_pub_api_list")
}

struct LayoutSpec {
  actor_kernel: &'static str,
  actor_adaptor: &'static str,
  actor_testkit: &'static str,
  stream_kernel: &'static str,
  deleted_sibling: &'static str,
}

const FLAT: LayoutSpec = LayoutSpec {
  actor_kernel: "crates/fraktor-actor-kernel",
  actor_adaptor: "crates/fraktor-actor-adaptor",
  actor_testkit: "crates/fraktor-actor-testkit",
  stream_kernel: "crates/fraktor-stream-kernel",
  deleted_sibling: "crates/fraktor-actor-deleted/src",
};

const TWO_LEVEL: LayoutSpec = LayoutSpec {
  actor_kernel: "crates/actor/kernel",
  actor_adaptor: "crates/actor/adaptor",
  actor_testkit: "crates/actor-testkit/bundle",
  stream_kernel: "crates/stream/kernel",
  deleted_sibling: "crates/actor/deleted/src",
};

fn build_fixture(label: &str, spec: &LayoutSpec) -> TempWorkspace {
  let ws = TempWorkspace::new(label);
  ws.write(
    "Cargo.toml",
    &format!(
      "[workspace]\nresolver = \"2\"\nmembers = [\n  \"{}\",\n  \"{}\",\n  \"{}\",\n  \"{}\",\n  \"examples\",\n]\n",
      spec.actor_kernel, spec.actor_adaptor, spec.actor_testkit, spec.stream_kernel,
    ),
  );

  // actor kernel: cfg-std-forbid (#2), module-examples (#3), internal-pub-fn (#12/#13), pub_api_list (#11)
  ws.write(
    &format!("{}/Cargo.toml", spec.actor_kernel),
    "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
  );
  ws.write(&format!("{}/src/lib.rs", spec.actor_kernel), "pub mod kernel;\nmod internal;\npub fn actor_api() {}\n");
  ws.write(
    &format!("{}/src/kernel.rs", spec.actor_kernel),
    "mod clock;\nuse std::vec::Vec;\npub fn bad_kernel() -> Vec<u8> { Vec::new() }\n",
  );
  ws.write(
    &format!("{}/src/kernel/clock.rs", spec.actor_kernel),
    "use std::time::Duration;\nfn bad_nested_kernel() -> Duration { Duration::from_secs(1) }\n",
  );
  ws.write(
    &format!("{}/src/internal.rs", spec.actor_kernel),
    "pub fn used_by_stream() {}\npub fn only_used_by_testkit() {}\n",
  );
  ws.write(&format!("{}/examples/demo.rs", spec.actor_kernel), "fn main() {}\n");

  // actor adaptor: port-adaptor-boundary (#2)
  ws.write(
    &format!("{}/Cargo.toml", spec.actor_adaptor),
    "[package]\nname = \"fraktor-actor-adaptor\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
  );
  ws.write(&format!("{}/src/lib.rs", spec.actor_adaptor), "pub mod adaptor;\n");
  ws.write(
    &format!("{}/src/adaptor.rs", spec.actor_adaptor),
    "mod bridge;\nuse fraktor_actor::kernel::ClusterApi;\npub struct Wrapper { pub api: ClusterApi }\n",
  );
  ws.write(
    &format!("{}/src/adaptor/bridge.rs", spec.actor_adaptor),
    "use fraktor_actor::kernel::ClusterApi;\npub struct Bridge { pub api: ClusterApi }\n",
  );

  // actor testkit: excluded from production callers (#13)
  ws.write(
    &format!("{}/Cargo.toml", spec.actor_testkit),
    "[package]\nname = \"fraktor-actor-testkit\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
  );
  ws.write(&format!("{}/src/lib.rs", spec.actor_testkit), "pub fn call_tk() { only_used_by_testkit(); }\n");

  // stream kernel: shares basename `kernel` in 2-level layout (#11, #15) and calls `used_by_stream` (#12)
  ws.write(
    &format!("{}/Cargo.toml", spec.stream_kernel),
    "[package]\nname = \"fraktor-stream-kernel\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
  );
  ws.write(&format!("{}/src/lib.rs", spec.stream_kernel), "pub fn stream_api() { used_by_stream(); }\n");

  // workspace examples crate (must NOT trigger module-examples)
  ws.write("examples/Cargo.toml", "[package]\nname = \"fraktor-examples\"\nversion = \"0.1.0\"\nedition = \"2024\"\n");
  ws.write("examples/src/lib.rs", "pub fn helper() {}\n");
  ws.write("examples/examples/ok_demo.rs", "fn main() {}\n");

  // cohesion lock with a deleted sibling crate (#14)
  ws.write("cohesion.lock", &format!("{} - 25 #1081\n", spec.deleted_sibling));

  ws
}

fn normalized_violations(ws: &TempWorkspace, spec: &LayoutSpec) -> Vec<(String, String, String)> {
  let output = Command::new(syn_check_bin())
    .args([
      "--format",
      "json",
      "--rules",
      "cfg-std-forbid,port-adaptor-boundary,module-examples,internal-pub-fn,package-cohesion",
      "--cohesion-baseline",
      ws.path().join("cohesion.lock").to_str().unwrap(),
      "--workspace",
      ws.path().to_str().unwrap(),
    ])
    .output()
    .expect("run syn-check --workspace");
  assert_eq!(output.status.code(), Some(1), "stderr: {}", String::from_utf8_lossy(&output.stderr));
  let report: Value = serde_json::from_slice(&output.stdout).expect("parse syn-check json");
  let prefix = format!("{}/", ws.path().display());
  let mut rows: Vec<(String, String, String)> = report["violations"]
    .as_array()
    .unwrap()
    .iter()
    .map(|v| {
      let rule = v["rule"].as_str().unwrap().to_string();
      let raw_path = v["path"].as_str().unwrap().strip_prefix(&prefix).unwrap_or(v["path"].as_str().unwrap());
      let norm_path = raw_path
        .replace(spec.actor_kernel, "<actor-kernel>")
        .replace(spec.actor_adaptor, "<actor-adaptor>")
        .replace(spec.actor_testkit, "<actor-testkit>")
        .replace(spec.stream_kernel, "<stream-kernel>")
        .replace(spec.deleted_sibling, "<deleted-sibling>");
      let msg = v["message"].as_str().unwrap().to_string();
      (rule, norm_path, msg)
    })
    .collect();
  rows.sort();
  rows
}

fn collect_pub_api(ws: &TempWorkspace, spec: &LayoutSpec) -> BTreeMap<String, Vec<String>> {
  let output = Command::new(pub_api_list_bin())
    .args([
      ws.path().join(spec.actor_kernel),
      ws.path().join(spec.actor_adaptor),
      ws.path().join(spec.actor_testkit),
      ws.path().join(spec.stream_kernel),
    ])
    .output()
    .expect("run pub_api_list");
  assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).expect("parse pub_api_list json")
}

fn collect_metrics_crates(ws: &TempWorkspace, spec: &LayoutSpec) -> Vec<String> {
  let output = Command::new(syn_check_bin())
    .args([
      "metrics",
      ws.path().join(spec.actor_kernel).to_str().unwrap(),
      ws.path().join(spec.stream_kernel).to_str().unwrap(),
    ])
    .output()
    .expect("run syn-check metrics");
  assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
  let report: Value = serde_json::from_slice(&output.stdout).expect("parse metrics json");
  let mut crates: Vec<String> =
    report["summary"].as_array().unwrap().iter().map(|s| s["crate"].as_str().unwrap().to_string()).collect();
  crates.sort();
  crates.dedup();
  crates
}

#[test]
fn flat_and_two_level_layouts_produce_identical_verdicts() {
  let flat_ws = build_fixture("flat", &FLAT);
  let two_ws = build_fixture("two-level", &TWO_LEVEL);

  let flat_violations = normalized_violations(&flat_ws, &FLAT);
  let two_violations = normalized_violations(&two_ws, &TWO_LEVEL);
  assert_eq!(flat_violations, two_violations);

  // Confirm every single rule fired on the expected target (none went silent),
  // including directory-form modules (`src/kernel/*` and `src/adaptor/*`).
  let rules: Vec<&str> = two_violations.iter().map(|(r, _, _)| r.as_str()).collect();
  assert!(rules.contains(&"cfg-std-forbid"), "{two_violations:?}");
  assert!(rules.contains(&"port-adaptor-boundary"), "{two_violations:?}");
  assert!(rules.contains(&"module-examples"), "{two_violations:?}");
  assert!(rules.contains(&"internal-pub-fn"), "{two_violations:?}");
  assert!(rules.contains(&"package-cohesion"), "{two_violations:?}");
  let rule_paths: Vec<(&str, &str)> = two_violations.iter().map(|(r, p, _)| (r.as_str(), p.as_str())).collect();
  assert!(rule_paths.contains(&("cfg-std-forbid", "<actor-kernel>/src/kernel.rs")), "{two_violations:?}");
  assert!(rule_paths.contains(&("cfg-std-forbid", "<actor-kernel>/src/kernel/clock.rs")), "{two_violations:?}");
  assert!(rule_paths.contains(&("port-adaptor-boundary", "<actor-adaptor>/src/adaptor.rs")), "{two_violations:?}");
  assert!(
    rule_paths.contains(&("port-adaptor-boundary", "<actor-adaptor>/src/adaptor/bridge.rs")),
    "{two_violations:?}"
  );
  // `used_by_stream` is called from `stream/kernel`, so only `only_used_by_testkit` is flagged.
  let internal_msgs: Vec<&str> =
    two_violations.iter().filter(|(r, _, _)| r == "internal-pub-fn").map(|(_, _, m)| m.as_str()).collect();
  assert_eq!(internal_msgs.len(), 1, "{internal_msgs:?}");
  assert!(internal_msgs[0].contains("only_used_by_testkit"), "{}", internal_msgs[0]);

  // #11 pub_api_list keys are identical package names (no `kernel` collision).
  let flat_api = collect_pub_api(&flat_ws, &FLAT);
  let two_api = collect_pub_api(&two_ws, &TWO_LEVEL);
  assert_eq!(flat_api, two_api);
  assert!(two_api.contains_key("fraktor-actor-kernel"));
  assert!(two_api.contains_key("fraktor-stream-kernel"));

  // #15 metrics crate names match package names in both layouts.
  let flat_crates = collect_metrics_crates(&flat_ws, &FLAT);
  let two_crates = collect_metrics_crates(&two_ws, &TWO_LEVEL);
  assert_eq!(flat_crates, vec!["fraktor-actor-kernel", "fraktor-stream-kernel"]);
  assert_eq!(flat_crates, two_crates);
}

#[test]
fn workspace_mode_fails_naming_unregistered_crate() {
  for (label, spec, hidden) in [
    ("flat-hidden", &FLAT, "crates/fraktor-hidden/Cargo.toml"),
    ("two-hidden", &TWO_LEVEL, "crates/actor/hidden/Cargo.toml"),
    ("dot-hidden", &TWO_LEVEL, "crates/.hidden/Cargo.toml"),
  ] {
    let ws = build_fixture(label, spec);
    ws.write(hidden, "[package]\nname = \"fraktor-hidden\"\nversion = \"0.1.0\"\nedition = \"2024\"\n");
    let output = Command::new(syn_check_bin())
      .args(["--format", "json", "--workspace", ws.path().to_str().unwrap()])
      .output()
      .expect("run syn-check --workspace");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("unregistered crate manifest"), "stderr: {stderr}");
    assert!(stderr.contains(hidden), "stderr must name hidden manifest {hidden}: {stderr}");
  }
}

#[cfg(unix)]
#[test]
fn workspace_mode_follows_symlinks_to_unregistered_crate() {
  use std::os::unix::fs::symlink;

  let ws = build_fixture("symlink-hidden", &TWO_LEVEL);
  let external = TempWorkspace::new("external-hidden");
  external.write("Cargo.toml", "[package]\nname = \"fraktor-symlinked\"\nversion = \"0.1.0\"\nedition = \"2024\"\n");
  external.write("src/lib.rs", "pub fn hidden() {}\n");
  symlink(external.path(), ws.path().join("crates/actor/linked")).expect("symlink external crate");

  let output = Command::new(syn_check_bin())
    .args(["--format", "json", "--workspace", ws.path().to_str().unwrap()])
    .output()
    .expect("run syn-check --workspace");
  assert_eq!(output.status.code(), Some(2));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.contains("unregistered crate manifest"), "stderr: {stderr}");
  assert!(stderr.contains("crates/actor/linked/Cargo.toml"), "stderr: {stderr}");
}

#[test]
fn cohesion_fails_when_workspace_metadata_is_unreadable() {
  let ws = build_fixture("broken-cohesion-ws", &TWO_LEVEL);
  ws.write("Cargo.toml", "[workspace]\nresolver = \"2\"\nmembers = [\"crates/actor/missing\"]\n");
  let output = Command::new(syn_check_bin())
    .args([
      "--format",
      "json",
      "--rules",
      "package-cohesion",
      "--cohesion-baseline",
      ws.path().join("cohesion.lock").to_str().unwrap(),
      ws.path().join(TWO_LEVEL.actor_kernel).to_str().unwrap(),
    ])
    .output()
    .expect("run syn-check package-cohesion");
  assert_eq!(output.status.code(), Some(2), "stdout: {}", String::from_utf8_lossy(&output.stdout));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.contains("cargo metadata"), "stderr must report metadata failure: {stderr}");
}

#[test]
fn workspace_mode_fails_when_zero_product_crates() {
  let ws = TempWorkspace::new("zero-crates");
  ws.write("Cargo.toml", "[workspace]\nresolver = \"2\"\nmembers = [\"examples\"]\n");
  ws.write("examples/Cargo.toml", "[package]\nname = \"fraktor-examples\"\nversion = \"0.1.0\"\nedition = \"2024\"\n");
  ws.write("examples/src/lib.rs", "pub fn ok() {}\n");

  let output = Command::new(syn_check_bin())
    .args(["--format", "json", "--workspace", ws.path().to_str().unwrap()])
    .output()
    .expect("run syn-check --workspace");
  assert_eq!(output.status.code(), Some(2));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.contains("no workspace crates found under crates/"), "stderr: {stderr}");
}

#[test]
fn pub_api_list_rejects_duplicate_package_keys() {
  let ws = TempWorkspace::new("dup-key");
  ws.write("a/Cargo.toml", "[package]\nname = \"dup-pkg\"\nversion = \"0.1.0\"\nedition = \"2024\"\n");
  ws.write("a/src/lib.rs", "pub fn one() {}\n");
  ws.write("b/Cargo.toml", "[package]\nname = \"dup-pkg\"\nversion = \"0.1.0\"\nedition = \"2024\"\n");
  ws.write("b/src/lib.rs", "pub fn two() {}\n");

  let output = Command::new(pub_api_list_bin())
    .args([ws.path().join("a"), ws.path().join("b")])
    .output()
    .expect("run pub_api_list");
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.contains("duplicate package key `dup-pkg`"), "stderr: {stderr}");
}

#[test]
fn checkout_under_ancestor_named_crates_does_not_flag_examples_package() {
  let outer = TempWorkspace::new("ancestor-crates");
  let checkout = outer.path().join("crates/repo");
  let write = |rel: &str, content: &str| {
    let path = checkout.join(rel);
    if let Some(parent) = path.parent() {
      fs::create_dir_all(parent).expect("create parent dirs");
    }
    fs::write(path, content).expect("write file");
  };

  write("Cargo.toml", "[workspace]\nresolver = \"2\"\nmembers = [\"crates/actor/kernel\", \"examples\"]\n");
  write(
    "crates/actor/kernel/Cargo.toml",
    "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
  );
  write("crates/actor/kernel/src/lib.rs", "pub fn ok() {}\n");

  write("examples/Cargo.toml", "[package]\nname = \"fraktor-examples\"\nversion = \"0.1.0\"\nedition = \"2024\"\n");
  write("examples/src/lib.rs", "pub mod kernel;\npub mod adaptor;\n");
  write("examples/src/kernel.rs", "use std::vec::Vec;\npub fn example_uses_std() -> Vec<u8> { Vec::new() }\n");
  write(
    "examples/src/adaptor.rs",
    "use fraktor_actor::kernel::ClusterApi;\npub struct Wrapper { pub api: ClusterApi }\n",
  );
  write("examples/examples/ok_demo.rs", "fn main() {}\n");

  let output = Command::new(syn_check_bin())
    .args(["--format", "json", "--rules", "cfg-std-forbid,port-adaptor-boundary,module-examples", "--workspace"])
    .arg(&checkout)
    .output()
    .expect("run syn-check --workspace");
  assert_eq!(
    output.status.code(),
    Some(0),
    "stdout: {}\nstderr: {}",
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr)
  );
  let report: Value = serde_json::from_slice(&output.stdout).expect("parse json");
  assert!(report["violations"].as_array().unwrap().is_empty(), "{report:?}");
}

#[cfg(unix)]
#[test]
fn workspace_mode_handles_symlinked_crates_directory() {
  use std::os::unix::fs::symlink;

  let real_crates = TempWorkspace::new("real-crates-target");
  real_crates.write(
    "actor/kernel/Cargo.toml",
    "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
  );
  real_crates.write("actor/kernel/src/lib.rs", "pub mod kernel;\n");
  real_crates
    .write("actor/kernel/src/kernel.rs", "use std::vec::Vec;\npub fn bad_kernel() -> Vec<u8> { Vec::new() }\n");
  real_crates.write("actor/kernel/examples/demo.rs", "fn main() {}\n");

  let ws = TempWorkspace::new("symlinked-crates-ws");
  ws.write("Cargo.toml", "[workspace]\nresolver = \"2\"\nmembers = [\"crates/actor/kernel\"]\n");
  symlink(real_crates.path(), ws.path().join("crates")).expect("symlink crates dir");

  let output = Command::new(syn_check_bin())
    .args(["--format", "json", "--rules", "cfg-std-forbid,module-examples", "--workspace", ws.path().to_str().unwrap()])
    .output()
    .expect("run syn-check --workspace");
  assert_eq!(
    output.status.code(),
    Some(1),
    "stdout: {}\nstderr: {}",
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr)
  );
  let report: Value = serde_json::from_slice(&output.stdout).expect("parse json");
  let rules: Vec<&str> = report["violations"].as_array().unwrap().iter().map(|v| v["rule"].as_str().unwrap()).collect();
  assert!(rules.contains(&"cfg-std-forbid"), "{report:?}");
  assert!(rules.contains(&"module-examples"), "{report:?}");
}

#[test]
fn workspace_mode_scans_every_product_crate_and_examples() {
  for (label, spec) in [("flat-all-roots", &FLAT), ("two-level-all-roots", &TWO_LEVEL)] {
    let ws = build_fixture(label, spec);
    // Give every workspace root (including stream-kernel, testkit, and examples) a detectable
    // `mod-file` finding so silently dropping any single root from `--workspace` fails.
    let expected_roots = [spec.actor_kernel, spec.actor_adaptor, spec.actor_testkit, spec.stream_kernel, "examples"];
    for root in expected_roots {
      ws.write(&format!("{root}/src/sub/mod.rs"), "pub fn item() {}\n");
    }

    let mut actual_roots: Vec<PathBuf> =
      syn_check::resolve_workspace_roots(ws.path()).expect("resolve_workspace_roots");
    actual_roots.sort();
    let mut want_roots: Vec<PathBuf> = expected_roots.iter().map(|rel| ws.path().join(rel)).collect();
    want_roots.sort();
    assert_eq!(actual_roots, want_roots, "{label}: resolved workspace roots mismatch");

    let output = Command::new(syn_check_bin())
      .args(["--format", "json", "--rules", "mod-file", "--workspace", ws.path().to_str().unwrap()])
      .output()
      .expect("run syn-check --workspace");
    assert_eq!(
      output.status.code(),
      Some(1),
      "{label}: stdout: {}\nstderr: {}",
      String::from_utf8_lossy(&output.stdout),
      String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).expect("parse json");
    let prefix = format!("{}/", ws.path().display());
    let mut flagged_paths: Vec<String> = report["violations"]
      .as_array()
      .unwrap()
      .iter()
      .map(|v| {
        assert_eq!(v["rule"].as_str(), Some("mod-file"));
        let p = v["path"].as_str().unwrap();
        p.strip_prefix(&prefix).unwrap_or(p).to_string()
      })
      .collect();
    flagged_paths.sort();
    let mut want_paths: Vec<String> = expected_roots.iter().map(|rel| format!("{rel}/src/sub/mod.rs")).collect();
    want_paths.sort();
    assert_eq!(flagged_paths, want_paths, "{label}: --workspace missed one or more roots");
  }
}

#[test]
fn workspace_mode_rejects_stray_rs_files_and_ignores_target_in_both_layouts() {
  for (layout_label, spec, cases) in [
    (
      "flat",
      &FLAT,
      [
        ("root-stray", "crates/stray.rs"),
        ("group-stray", "crates/actor/left.rs"),
        ("orphan-crate-stray", "crates/fraktor-orphaned/src/lib.rs"),
      ],
    ),
    (
      "two-level",
      &TWO_LEVEL,
      [
        ("root-stray", "crates/stray.rs"),
        ("group-stray", "crates/actor/left.rs"),
        ("old-crate-left-behind", "crates/fraktor-actor-kernel/src/lib.rs"),
      ],
    ),
  ] {
    // Clean fixture with `.rs` files only inside `target/` must pass `--workspace`.
    let clean = build_fixture(&format!("{layout_label}-stray-clean"), spec);
    clean.write("crates/target/generated.rs", "pub fn ignored() {}\n");
    clean.write("crates/actor/target/generated.rs", "pub fn ignored() {}\n");
    let clean_out = Command::new(syn_check_bin())
      .args(["--format", "json", "--rules", "mod-file", "--workspace", clean.path().to_str().unwrap()])
      .output()
      .expect("run syn-check --workspace on clean fixture");
    assert_eq!(
      clean_out.status.code(),
      Some(0),
      "{layout_label}: clean fixture with target/*.rs failed: {}",
      String::from_utf8_lossy(&clean_out.stderr)
    );

    // Each stray `.rs` placement outside a registered crate must exit 2 and name the file.
    for (case_label, stray_path) in cases {
      let ws = build_fixture(&format!("{layout_label}-{case_label}"), spec);
      ws.write(stray_path, "pub fn left_behind() {}\n");
      let output = Command::new(syn_check_bin())
        .args(["--format", "json", "--rules", "mod-file", "--workspace", ws.path().to_str().unwrap()])
        .output()
        .expect("run syn-check --workspace with stray .rs");
      assert_eq!(
        output.status.code(),
        Some(2),
        "{layout_label}/{case_label}: expected exit 2, stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
      );
      let stderr = String::from_utf8_lossy(&output.stderr);
      assert!(stderr.contains("stray Rust file(s) under crates/"), "{layout_label}/{case_label}: {stderr}");
      assert!(stderr.contains(stray_path), "{layout_label}/{case_label}: stderr must name {stray_path}: {stderr}");
    }
  }
}
