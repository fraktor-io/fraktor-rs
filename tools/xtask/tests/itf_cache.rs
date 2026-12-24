// SPDX-License-Identifier: Apache-2.0
//! End-to-end CLI tests for `xtask itf-cache verify` and `xtask itf-cache generate` (#2879).

use std::{fs, path::Path};

use serde_json::{json, Value};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

fn write_file(root: &Path, rel: &str, content: &str) {
  let path = root.join(rel);
  if let Some(parent) = path.parent() {
    fs::create_dir_all(parent).expect("create parent dirs");
  }
  fs::write(path, content).expect("write fixture file");
}

#[cfg(unix)]
fn write_stub_quint(dir: &Path) -> std::path::PathBuf {
  use std::os::unix::fs::PermissionsExt;
  let bin = dir.join("stub-quint");
  let script = r##"#!/usr/bin/env sh
set -eu
out=""
n_traces=1
while [ "$#" -gt 0 ]; do
  case "$1" in
    --out-itf)
      out="$2"
      shift 2
      ;;
    --n-traces)
      n_traces="$2"
      shift 2
      ;;
    *)
      shift
      ;;
  esac
done
if [ -z "$out" ]; then
  echo "missing --out-itf" >&2
  exit 2
fi
i=0
while [ "$i" -lt "$n_traces" ]; do
  target=$(printf '%s' "$out" | sed "s/{seq}/$i/g")
  printf '{"#meta":{"format":"ITF"},"vars":["x"],"states":[{"#meta":{"index":0},"x":%s}]}\n' "$i" > "$target"
  i=$((i + 1))
done
"##;
  fs::write(&bin, script).expect("write stub quint");
  let mut perms = fs::metadata(&bin).expect("stat stub quint").permissions();
  perms.set_mode(0o755);
  fs::set_permissions(&bin, perms).expect("chmod stub quint");
  bin
}

fn setup_repo(root: &Path) {
  write_file(
    root,
    "crates/demo/specs/base.qnt",
    "// SPDX-License-Identifier: Apache-2.0\nmodule base {\n  pure val LIMIT = 2\n}\n",
  );
  write_file(
    root,
    "crates/demo/specs/contract.qnt",
    "// SPDX-License-Identifier: Apache-2.0\nmodule contract {\n  import base.* from \"./base\"\n  pure val CAP = \
     LIMIT + 1\n}\n",
  );
  write_file(
    root,
    "crates/demo/specs/model.qnt",
    "// SPDX-License-Identifier: Apache-2.0\nmodule model {\n  import contract as c from \"./contract\"\n  var x: \
     int\n  action init = x' = c::CAP\n  action step = x' = x\n}\n",
  );
  let manifest = json!({
    "schema_version": 1,
    "entries": {
      "demo/init": {
        "spec": "crates/demo/specs/model.qnt",
        "trace": "itf-cache/traces/demo/init.itf.json",
        "kind": "run",
        "init": "init",
        "seed": "0x1",
        "max_samples": 2,
        "max_steps": 5,
        "mbt": true,
        "qnt_closure_hash": "0000000000000000000000000000000000000000000000000000000000000000",
        "itf_json_hash": "0000000000000000000000000000000000000000000000000000000000000000"
      },
      "demo/single": {
        "spec": "crates/demo/specs/model.qnt",
        "trace": "itf-cache/traces/demo/single.itf.json",
        "kind": "test",
        "test": "smokeTest",
        "seed": "0x2",
        "max_samples": 1,
        "qnt_closure_hash": "0000000000000000000000000000000000000000000000000000000000000000",
        "itf_json_hash": "0000000000000000000000000000000000000000000000000000000000000000"
      }
    }
  });
  write_file(
    root,
    "itf-cache/manifest.json",
    &format!("{}\n", serde_json::to_string_pretty(&manifest).expect("format manifest")),
  );
}

#[cfg(unix)]
#[test]
fn generate_then_verify_and_catch_all_drift_and_tamper_modes() {
  let tmp = TempDir::new().expect("tempdir");
  let root = tmp.path();
  setup_repo(root);
  let stub_quint = write_stub_quint(root);

  // 1. Generate all entries by spec path.
  let gen_out = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("crates/demo/specs/model.qnt")
    .output()
    .expect("run generate");
  assert!(
    gen_out.status.success(),
    "generate failed:\nstdout={}\nstderr={}",
    String::from_utf8_lossy(&gen_out.stdout),
    String::from_utf8_lossy(&gen_out.stderr)
  );

  // Confirm multi-trace bundle vs single-trace format.
  let bundled: Value =
    serde_json::from_str(&fs::read_to_string(root.join("itf-cache/traces/demo/init.itf.json")).expect("read bundle"))
      .expect("parse bundle");
  assert_eq!(bundled["format"], "fraktor-itf-bundle-v1");
  assert_eq!(bundled["traces"].as_array().expect("traces array").len(), 2);

  let single: Value =
    serde_json::from_str(&fs::read_to_string(root.join("itf-cache/traces/demo/single.itf.json")).expect("read single"))
      .expect("parse single");
  assert!(single.get("states").is_some(), "single trace should be plain ITF JSON");

  // 2. Verify passes cleanly.
  let verify_ok = xtask_cli().args(["itf-cache", "verify", "--root"]).arg(root).output().expect("run verify");
  assert!(verify_ok.status.success(), "verify failed: {}", String::from_utf8_lossy(&verify_ok.stderr));
  assert!(String::from_utf8_lossy(&verify_ok.stdout).contains("itf-cache verify: ok (2 entries verified"));

  // 3. Edit transitive 2-hop imported `.qnt` -> QNT_DRIFT caught!
  let base_path = root.join("crates/demo/specs/base.qnt");
  let original_base = fs::read_to_string(&base_path).expect("read base.qnt");
  fs::write(&base_path, original_base.replace("LIMIT = 2", "LIMIT = 99")).expect("edit base.qnt");
  let drift_transitive = xtask_cli().args(["itf-cache", "verify", "--root"]).arg(root).output().expect("run verify");
  assert!(!drift_transitive.status.success(), "transitive .qnt edit must fail verify");
  let stderr = String::from_utf8_lossy(&drift_transitive.stderr);
  assert!(stderr.contains("[QNT_DRIFT] demo/init"), "expected QNT_DRIFT on demo/init: {stderr}");
  assert!(stderr.contains("[QNT_DRIFT] demo/single"), "expected QNT_DRIFT on demo/single: {stderr}");
  fs::write(&base_path, original_base).expect("restore base.qnt");

  // 4. Edit root `.qnt` -> QNT_DRIFT caught!
  let model_path = root.join("crates/demo/specs/model.qnt");
  let original_model = fs::read_to_string(&model_path).expect("read model.qnt");
  fs::write(&model_path, original_model.replace("x' = x", "x' = x + 1")).expect("edit model.qnt");
  let drift_root = xtask_cli().args(["itf-cache", "verify", "--root"]).arg(root).output().expect("run verify");
  assert!(!drift_root.status.success(), "root .qnt edit must fail verify");
  assert!(String::from_utf8_lossy(&drift_root.stderr).contains("[QNT_DRIFT] demo/init"));
  fs::write(&model_path, original_model).expect("restore model.qnt");

  // 5. Tamper cached `.itf.json` -> TRACE_TAMPER caught!
  let trace_path = root.join("itf-cache/traces/demo/single.itf.json");
  let original_trace = fs::read_to_string(&trace_path).expect("read single trace");
  fs::write(&trace_path, original_trace.replace("\"x\":0", "\"x\":777")).expect("tamper trace");
  let tamper = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .args(["--entry", "demo/single"])
    .output()
    .expect("run verify");
  assert!(!tamper.status.success(), "tampered trace must fail verify");
  assert!(String::from_utf8_lossy(&tamper.stderr).contains("[TRACE_TAMPER] demo/single"));

  // 6. Delete cached `.itf.json` -> MISSING_TRACE caught!
  fs::remove_file(&trace_path).expect("delete trace");
  let missing_trace = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .args(["--entry", "demo/single"])
    .output()
    .expect("run verify");
  assert!(!missing_trace.status.success(), "missing trace must fail verify");
  assert!(String::from_utf8_lossy(&missing_trace.stderr).contains("[MISSING_TRACE] demo/single"));
}

#[test]
fn verify_rejects_traversal_paths_before_touching_filesystem() {
  let outer = TempDir::new().expect("outer tempdir");
  let root = outer.path().join("repo");
  fs::create_dir_all(&root).expect("create repo root");

  // Place real files outside `root` so a buggy verifier that reads before schema validation would
  // either read them or hit raw I/O errors instead of `[INVALID_ENTRY]`.
  write_file(outer.path(), "outside.qnt", "module outside {}\n");
  write_file(outer.path(), "outside.json", "{\"states\":[{\"x\":0}]}\n");

  let dummy_hash = "0000000000000000000000000000000000000000000000000000000000000000";
  let manifest = json!({
    "schema_version": 1,
    "entries": {
      "escape/both": {
        "spec": "../outside.qnt",
        "trace": "../outside.json",
        "kind": "run",
        "qnt_closure_hash": dummy_hash,
        "itf_json_hash": dummy_hash
      }
    }
  });
  write_file(
    &root,
    "itf-cache/manifest.json",
    &format!("{}\n", serde_json::to_string_pretty(&manifest).expect("format manifest")),
  );

  let output = xtask_cli().args(["itf-cache", "verify", "--root"]).arg(&root).output().expect("run verify");
  assert!(!output.status.success(), "traversal paths must fail verify");
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.contains("[INVALID_ENTRY] escape/both: `spec` must be a safe repo-relative `.qnt` path"), "{stderr}");
  assert!(stderr.contains("[INVALID_ENTRY] escape/both: `trace` must be a safe repo-relative `.json` path"), "{stderr}");
  assert!(!stderr.contains("[QNT_DRIFT]"), "must reject before reading outside files: {stderr}");
  assert!(!stderr.contains("[TRACE_TAMPER]"), "must reject before reading outside files: {stderr}");
}
