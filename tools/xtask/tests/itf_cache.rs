// SPDX-License-Identifier: Apache-2.0
//! End-to-end CLI tests for `xtask itf-cache verify` and `xtask itf-cache generate` (#2879, #2887,
//! #2888, #3889).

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
fn write_stub_quint_at(bin: &Path) {
  use std::os::unix::fs::PermissionsExt;
  if let Some(parent) = bin.parent() {
    fs::create_dir_all(parent).expect("create stub quint dir");
  }
  let script = r##"#!/usr/bin/env sh
set -eu
out=""
n_traces=1
mbt=0
spec=""
sub="$1"
shift
if [ "$#" -gt 0 ]; then
  spec="$1"
  shift
fi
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
    --mbt)
      mbt=1
      shift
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
  if [ "$mbt" -eq 1 ]; then
    printf '{"#meta":{"format":"ITF","source":"%s"},"vars":["x"],"states":[{"#meta":{"index":0},"mbt::actionTaken":"init","x":%s}]}\n' "$spec" "$i" > "$target"
  else
    printf '{"#meta":{"format":"ITF","source":"%s"},"vars":["x"],"states":[{"#meta":{"index":0},"x":%s}]}\n' "$spec" "$i" > "$target"
  fi
  i=$((i + 1))
done
"##;
  fs::write(bin, script).expect("write stub quint");
  let mut perms = fs::metadata(bin).expect("stat stub quint").permissions();
  perms.set_mode(0o755);
  fs::set_permissions(bin, perms).expect("chmod stub quint");
}

#[cfg(unix)]
fn write_stub_quint(dir: &Path) -> std::path::PathBuf {
  let bin = dir.join("stub-quint");
  write_stub_quint_at(&bin);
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
     int\n  action init = x' = c::CAP\n  action step = x' = x\n  run smokeTest = init.then(step)\n}\n",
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
    "itf-cache/manifests/demo.json",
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

#[cfg(unix)]
#[test]
fn generate_with_relative_root_resolves_local_node_modules_quint() {
  // Regression test for #2888: relative `--root` must absolutize `<root>/node_modules/.bin/quint`
  // before spawning the subprocess with `current_dir(root)`.
  let outer = TempDir::new().expect("outer tempdir");
  let rel_root = "nested/repo";
  let repo_root = outer.path().join(rel_root);
  setup_repo(&repo_root);
  write_stub_quint_at(&repo_root.join("node_modules/.bin/quint"));

  let gen_out = xtask_cli()
    .current_dir(outer.path())
    .env_remove("QUINT_BIN")
    .args(["itf-cache", "generate", "--root", rel_root, "--all"])
    .output()
    .expect("run generate with relative root");
  assert!(
    gen_out.status.success(),
    "generate with relative --root failed:\nstdout={}\nstderr={}",
    String::from_utf8_lossy(&gen_out.stdout),
    String::from_utf8_lossy(&gen_out.stderr)
  );

  let verify_out = xtask_cli()
    .current_dir(outer.path())
    .args(["itf-cache", "verify", "--root", rel_root])
    .output()
    .expect("run verify with relative root");
  assert!(
    verify_out.status.success(),
    "verify with relative --root failed:\nstdout={}\nstderr={}",
    String::from_utf8_lossy(&verify_out.stdout),
    String::from_utf8_lossy(&verify_out.stderr)
  );
}

#[cfg(unix)]
#[test]
fn generate_with_relative_quint_bin_prefers_repo_root_and_falls_back_to_cwd() {
  use std::os::unix::fs::PermissionsExt;

  let outer = TempDir::new().expect("outer tempdir");
  let rel_root = "nested/repo";
  let repo_root = outer.path().join(rel_root);
  setup_repo(&repo_root);

  // Place a failing decoy at `<cwd>/bin/quint` and the valid stub at `<root>/bin/quint`:
  // `--root`-relative resolution must win over `cwd`.
  let cwd_decoy = outer.path().join("bin/quint");
  fs::create_dir_all(cwd_decoy.parent().unwrap()).expect("create cwd bin dir");
  fs::write(&cwd_decoy, "#!/usr/bin/env sh\necho 'wrong cwd decoy executed' >&2\nexit 42\n").expect("write decoy");
  let mut perms = fs::metadata(&cwd_decoy).expect("stat decoy").permissions();
  perms.set_mode(0o755);
  fs::set_permissions(&cwd_decoy, perms).expect("chmod decoy");

  write_stub_quint_at(&repo_root.join("bin/quint"));

  let gen_from_root = xtask_cli()
    .current_dir(outer.path())
    .env_remove("QUINT_BIN")
    .args(["itf-cache", "generate", "--root", rel_root, "--quint-bin", "./bin/quint", "--all"])
    .output()
    .expect("run generate with root-relative --quint-bin");
  assert!(
    gen_from_root.status.success(),
    "generate with --root-relative --quint-bin failed:\nstdout={}\nstderr={}",
    String::from_utf8_lossy(&gen_from_root.stdout),
    String::from_utf8_lossy(&gen_from_root.stderr)
  );

  // When the relative `--quint-bin` exists only under `cwd`, fall back to `cwd` resolution.
  write_stub_quint_at(&outer.path().join("caller-bin/quint"));
  let gen_from_cwd = xtask_cli()
    .current_dir(outer.path())
    .env_remove("QUINT_BIN")
    .args(["itf-cache", "generate", "--root", rel_root, "--quint-bin", "./caller-bin/quint", "--all"])
    .output()
    .expect("run generate with cwd-relative --quint-bin");
  assert!(
    gen_from_cwd.status.success(),
    "generate with cwd-relative --quint-bin failed:\nstdout={}\nstderr={}",
    String::from_utf8_lossy(&gen_from_cwd.stdout),
    String::from_utf8_lossy(&gen_from_cwd.stderr)
  );

  let verify_out = xtask_cli()
    .current_dir(outer.path())
    .args(["itf-cache", "verify", "--root", rel_root])
    .output()
    .expect("run verify");
  assert!(verify_out.status.success(), "verify failed: {}", String::from_utf8_lossy(&verify_out.stderr));
}

#[cfg(unix)]
#[test]
fn verify_require_full_coverage_enforces_one_to_one_mapping() {
  let tmp = TempDir::new().expect("tempdir");
  let root = tmp.path();
  setup_repo(root);
  let stub_quint = write_stub_quint(root);

  let gen_out = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("--all")
    .output()
    .expect("run generate");
  assert!(gen_out.status.success(), "generate failed: {}", String::from_utf8_lossy(&gen_out.stderr));

  // Missing `mbt-replays/` fails closed when `--require-full-coverage` is passed.
  let unreadable = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .arg("--require-full-coverage")
    .output()
    .expect("run verify");
  assert!(!unreadable.status.success(), "missing mbt-replays must fail closed");
  assert!(String::from_utf8_lossy(&unreadable.stderr).contains("[UNREADABLE_REPLAYS]"));

  // Exact 1:1 coverage passes.
  write_file(
    root,
    "mbt-replays/demo.json",
    &serde_json::to_string_pretty(&json!({
      "spec": "crates/demo/specs/model.qnt",
      "job": "quint"
    }))
    .expect("format replay"),
  );
  // Non-quint jobs do not affect `--job quint` 1:1 coverage.
  write_file(
    root,
    "mbt-replays/check-only.json",
    &serde_json::to_string_pretty(&json!({
      "spec": "tools/xtask/specs/other.qnt",
      "job": "check"
    }))
    .expect("format check replay"),
  );
  let covered = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .arg("--require-full-coverage")
    .output()
    .expect("run verify");
  assert!(
    covered.status.success(),
    "exact 1:1 coverage must pass:\nstderr={}",
    String::from_utf8_lossy(&covered.stderr)
  );
  assert!(String::from_utf8_lossy(&covered.stdout).contains("1:1 coverage 1 target(s)"));

  // Combining `--require-full-coverage` with `--entry` must fail closed so unverified entries can
  // never satisfy full 1:1 coverage.
  let filtered_full = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .args(["--require-full-coverage", "--entry", "demo/init"])
    .output()
    .expect("run verify");
  assert!(!filtered_full.status.success(), "--require-full-coverage with --entry must fail closed");
  assert!(
    String::from_utf8_lossy(&filtered_full.stderr)
      .contains("`--require-full-coverage` cannot be combined with `--entry`"),
    "unexpected stderr: {}",
    String::from_utf8_lossy(&filtered_full.stderr)
  );

  // Adding an uncovered `job: quint` replay fails closed with `[UNCOVERED_TARGET]`.
  write_file(
    root,
    "mbt-replays/uncovered.json",
    &serde_json::to_string_pretty(&json!({
      "spec": "crates/demo/specs/uncovered.qnt",
      "job": "quint"
    }))
    .expect("format uncovered replay"),
  );
  let uncovered = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .arg("--require-full-coverage")
    .output()
    .expect("run verify");
  assert!(!uncovered.status.success(), "uncovered target must fail closed");
  assert!(String::from_utf8_lossy(&uncovered.stderr).contains("[UNCOVERED_TARGET] `crates/demo/specs/uncovered.qnt`"));

  // Removing `demo.json` makes both `demo/init` and `demo/single` orphaned entries.
  fs::remove_file(root.join("mbt-replays/demo.json")).expect("remove demo.json");
  let orphaned = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .arg("--require-full-coverage")
    .output()
    .expect("run verify");
  assert!(!orphaned.status.success(), "orphaned entries must fail closed");
  let stderr = String::from_utf8_lossy(&orphaned.stderr);
  assert!(stderr.contains("[ORPHANED_ENTRY] `demo/init`"), "{stderr}");
  assert!(stderr.contains("[ORPHANED_ENTRY] `demo/single`"), "{stderr}");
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
    "itf-cache/manifests/escape.json",
    &format!("{}\n", serde_json::to_string_pretty(&manifest).expect("format manifest")),
  );

  let output = xtask_cli().args(["itf-cache", "verify", "--root"]).arg(&root).output().expect("run verify");
  assert!(!output.status.success(), "traversal paths must fail verify");
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.contains("[INVALID_ENTRY] escape/both: `spec` must be a safe repo-relative `.qnt` path"), "{stderr}");
  assert!(
    stderr.contains("[INVALID_ENTRY] escape/both: `trace` must be a safe repo-relative `.json` path"),
    "{stderr}"
  );
  assert!(!stderr.contains("[QNT_DRIFT]"), "must reject before reading outside files: {stderr}");
  assert!(!stderr.contains("[TRACE_TAMPER]"), "must reject before reading outside files: {stderr}");
}

#[cfg(unix)]
fn write_spec_aware_stub_quint(dir: &Path) -> std::path::PathBuf {
  use std::os::unix::fs::PermissionsExt;
  let bin = dir.join("spec-aware-stub-quint");
  let script = r##"#!/usr/bin/env sh
set -eu
out=""
n_traces=1
mbt=0
spec=""
sub="$1"
shift
if [ "$#" -gt 0 ]; then
  spec="$1"
  shift
fi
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
    --mbt)
      mbt=1
      shift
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
x_offset=0
if grep -q "BUG_ROOT" "$spec" 2>/dev/null; then
  x_offset=100
fi
base_file="$(dirname "$spec")/base.qnt"
if grep -q "LIMIT = 99" "$base_file" 2>/dev/null; then
  x_offset=200
fi
ts_meta=""
if grep -q "COMMENT_ONLY_NOOP" "$spec" 2>/dev/null; then
  ts_meta=',"timestamp":999999'
fi
i=0
while [ "$i" -lt "$n_traces" ]; do
  target=$(printf '%s' "$out" | sed "s/{seq}/$i/g")
  val=$((i + x_offset))
  if [ "$mbt" -eq 1 ]; then
    printf '{"#meta":{"format":"ITF","source":"%s"%s},"vars":["x"],"states":[{"#meta":{"index":0},"mbt::actionTaken":"init","x":%s}]}\n' "$spec" "$ts_meta" "$val" > "$target"
  else
    printf '{"#meta":{"format":"ITF","source":"%s"%s},"vars":["x"],"states":[{"#meta":{"index":0},"x":%s}]}\n' "$spec" "$ts_meta" "$val" > "$target"
  fi
  i=$((i + 1))
done
"##;
  fs::write(&bin, script).expect("write spec-aware stub quint");
  let mut perms = fs::metadata(&bin).expect("stat spec-aware stub quint").permissions();
  perms.set_mode(0o755);
  fs::set_permissions(&bin, perms).expect("chmod spec-aware stub quint");
  bin
}

fn setup_repo_with_mutants(root: &Path) {
  setup_repo(root);
  let sentinel_bug = "{\"#meta\":{\"format\":\"ITF\",\"source\":\"crates/demo/specs/model.qnt\"},\"vars\":[\"x\"],\"states\":[{\"#meta\":{\"index\":0},\"x\":777}]}\n";
  let sentinel_inv = "{\"#meta\":{\"format\":\"ITF\",\"source\":\"crates/demo/specs/model.qnt\"},\"vars\":[\"x\"],\"states\":[{\"#meta\":{\"index\":0},\"x\":888}]}\n";
  write_file(root, "itf-cache/traces/demo/mutant/BugOne.itf.json", sentinel_bug);
  write_file(root, "itf-cache/traces/demo/invariant_mutant/InvBug.itf.json", sentinel_inv);

  let manifest_path = root.join("itf-cache/manifests/demo.json");
  let mut manifest: Value =
    serde_json::from_str(&fs::read_to_string(&manifest_path).expect("read manifest")).expect("parse manifest");
  let entries = manifest["entries"].as_object_mut().expect("entries object");
  entries.insert(
    "demo/mutant/BugOne".to_owned(),
    json!({
      "spec": "crates/demo/specs/model.qnt",
      "trace": "itf-cache/traces/demo/mutant/BugOne.itf.json",
      "kind": "test",
      "test": "smokeTest",
      "seed": "0x2",
      "max_samples": 1,
      "qnt_closure_hash": "0000000000000000000000000000000000000000000000000000000000000000",
      "itf_json_hash": "0000000000000000000000000000000000000000000000000000000000000000"
    }),
  );
  entries.insert(
    "demo/invariant_mutant/InvBug".to_owned(),
    json!({
      "spec": "crates/demo/specs/model.qnt",
      "trace": "itf-cache/traces/demo/invariant_mutant/InvBug.itf.json",
      "kind": "test",
      "test": "smokeTest",
      "seed": "0x2",
      "max_samples": 1,
      "qnt_closure_hash": "0000000000000000000000000000000000000000000000000000000000000000",
      "itf_json_hash": "0000000000000000000000000000000000000000000000000000000000000000"
    }),
  );
  fs::write(&manifest_path, format!("{}\n", serde_json::to_string_pretty(&manifest).expect("format manifest")))
    .expect("write manifest with mutants");
}

#[cfg(unix)]
#[test]
fn generate_refuses_unmutated_mutant_overwrite_and_supports_edits_spec_and_skip_mutants() {
  let tmp = TempDir::new().expect("tempdir");
  let root = tmp.path();
  setup_repo_with_mutants(root);
  let stub_quint = write_spec_aware_stub_quint(root);

  let bug_trace_path = root.join("itf-cache/traces/demo/mutant/BugOne.itf.json");
  let inv_trace_path = root.join("itf-cache/traces/demo/invariant_mutant/InvBug.itf.json");
  let initial_bug_trace = fs::read_to_string(&bug_trace_path).expect("read initial BugOne trace");
  let initial_inv_trace = fs::read_to_string(&inv_trace_path).expect("read initial InvBug trace");

  // 1. Direct generate on a `*/mutant/*` entry without mutant source refuses and preserves trace.
  let direct_refused = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("demo/mutant/BugOne")
    .output()
    .expect("run generate on mutant");
  assert!(!direct_refused.status.success(), "direct mutant generate without mutant source must fail");
  let direct_stderr = String::from_utf8_lossy(&direct_refused.stderr);
  assert!(direct_stderr.contains("[MUTANT_REGENERATE_REFUSED]"), "{direct_stderr}");
  assert!(direct_stderr.contains("demo/mutant/BugOne"), "{direct_stderr}");
  assert_eq!(fs::read_to_string(&bug_trace_path).expect("read preserved BugOne"), initial_bug_trace);

  // 2. Spec-path generate without `--skip-mutants` refuses before overwriting any mutant trace.
  let spec_refused = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("crates/demo/specs/model.qnt")
    .output()
    .expect("run spec generate without --skip-mutants");
  assert!(!spec_refused.status.success(), "spec generate with mutant entries must fail without --skip-mutants");
  let spec_stderr = String::from_utf8_lossy(&spec_refused.stderr);
  assert!(spec_stderr.contains("[MUTANT_REGENERATE_REFUSED]"), "{spec_stderr}");
  assert!(spec_stderr.contains("demo/mutant/BugOne"), "{spec_stderr}");
  assert!(spec_stderr.contains("demo/invariant_mutant/InvBug"), "{spec_stderr}");
  assert_eq!(fs::read_to_string(&bug_trace_path).expect("read preserved BugOne"), initial_bug_trace);
  assert_eq!(fs::read_to_string(&inv_trace_path).expect("read preserved InvBug"), initial_inv_trace);

  // 3. `--skip-mutants` with explicit mutant entry ID still refuses.
  let skip_explicit = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .args(["--skip-mutants", "demo/mutant/BugOne"])
    .output()
    .expect("run --skip-mutants on explicit mutant");
  assert!(!skip_explicit.status.success(), "--skip-mutants on explicit mutant ID must fail");
  assert!(String::from_utf8_lossy(&skip_explicit.stderr).contains("[MUTANT_REGENERATE_REFUSED]"));

  // 4. Spec-path generate WITH `--skip-mutants` updates baseline entries while preserving mutants.
  let gen_baselines = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .args(["--skip-mutants", "crates/demo/specs/model.qnt"])
    .output()
    .expect("run baseline generate with --skip-mutants");
  assert!(
    gen_baselines.status.success(),
    "baseline generate with --skip-mutants failed:\nstdout={}\nstderr={}",
    String::from_utf8_lossy(&gen_baselines.stdout),
    String::from_utf8_lossy(&gen_baselines.stderr)
  );
  assert_eq!(fs::read_to_string(&bug_trace_path).expect("read preserved BugOne"), initial_bug_trace);
  assert_eq!(fs::read_to_string(&inv_trace_path).expect("read preserved InvBug"), initial_inv_trace);

  // 5. Regenerate `demo/mutant/BugOne` using `--mutant-edits` targeting a transitive imported
  //    `.qnt`.
  let edits_path = root.join("bug_one_edits.json");
  fs::write(
    &edits_path,
    serde_json::to_string_pretty(&json!([
      {
        "file": "crates/demo/specs/base.qnt",
        "find": "LIMIT = 2",
        "replace": "LIMIT = 99"
      }
    ]))
    .expect("format edits"),
  )
  .expect("write edits");
  let gen_bug_one = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("--mutant-edits")
    .arg(&edits_path)
    .arg("demo/mutant/BugOne")
    .output()
    .expect("run mutant generate with --mutant-edits");
  assert!(
    gen_bug_one.status.success(),
    "mutant generate with --mutant-edits failed:\nstdout={}\nstderr={}",
    String::from_utf8_lossy(&gen_bug_one.stdout),
    String::from_utf8_lossy(&gen_bug_one.stderr)
  );
  let bug_one_json: Value =
    serde_json::from_str(&fs::read_to_string(&bug_trace_path).expect("read generated BugOne")).expect("parse BugOne");
  assert_eq!(bug_one_json["states"][0]["x"], 200);
  // Original repo `base.qnt` must remain completely unmutated on disk!
  assert!(fs::read_to_string(root.join("crates/demo/specs/base.qnt")).expect("read base.qnt").contains("LIMIT = 2"));

  // 6. Regenerate `demo/invariant_mutant/InvBug` using `--mutant-spec`.
  let mutated_spec_path = root.join("inv_bug.qnt");
  let unmutated_model = fs::read_to_string(root.join("crates/demo/specs/model.qnt")).expect("read model.qnt");
  fs::write(&mutated_spec_path, format!("{unmutated_model}// BUG_ROOT\n")).expect("write mutated spec");
  let gen_inv_bug = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("--mutant-spec")
    .arg(&mutated_spec_path)
    .arg("demo/invariant_mutant/InvBug")
    .output()
    .expect("run mutant generate with --mutant-spec");
  assert!(
    gen_inv_bug.status.success(),
    "mutant generate with --mutant-spec failed:\nstdout={}\nstderr={}",
    String::from_utf8_lossy(&gen_inv_bug.stdout),
    String::from_utf8_lossy(&gen_inv_bug.stderr)
  );
  let inv_bug_json: Value =
    serde_json::from_str(&fs::read_to_string(&inv_trace_path).expect("read generated InvBug")).expect("parse InvBug");
  assert_eq!(inv_bug_json["states"][0]["x"], 100);

  // 7. Full verify passes cleanly across both baseline and mutant entries.
  let verify_ok = xtask_cli().args(["itf-cache", "verify", "--root"]).arg(root).output().expect("run verify");
  assert!(
    verify_ok.status.success(),
    "verify after mutant generation failed:\nstderr={}",
    String::from_utf8_lossy(&verify_ok.stderr)
  );
  assert!(String::from_utf8_lossy(&verify_ok.stdout).contains("itf-cache verify: ok (4 entries verified"));

  // 8. Unchanged `--mutant-spec` fails closed with `[MUTANT_SPEC_UNCHANGED]` and preserves trace.
  let unchanged_spec_path = root.join("unchanged.qnt");
  fs::write(&unchanged_spec_path, &unmutated_model).expect("write unchanged spec");
  let unchanged_out = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("--mutant-spec")
    .arg(&unchanged_spec_path)
    .arg("demo/mutant/BugOne")
    .output()
    .expect("run unchanged mutant spec");
  assert!(!unchanged_out.status.success(), "unchanged mutant spec must fail");
  assert!(String::from_utf8_lossy(&unchanged_out.stderr).contains("[MUTANT_SPEC_UNCHANGED]"));

  // 9. Comment-only mutant producing baseline-identical states (even with a new timestamp) fails
  // closed with `[MUTANT_MATCHES_BASELINE]` and preserves the valid BugOne trace!
  let saved_bug_one = fs::read_to_string(&bug_trace_path).expect("read valid BugOne");
  let noop_spec_path = root.join("comment_noop.qnt");
  fs::write(&noop_spec_path, format!("{unmutated_model}// COMMENT_ONLY_NOOP\n")).expect("write comment noop spec");
  let noop_out = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("--mutant-spec")
    .arg(&noop_spec_path)
    .arg("demo/mutant/BugOne")
    .output()
    .expect("run non-diverging mutant");
  assert!(!noop_out.status.success(), "non-diverging mutant trace must be rejected");
  assert!(
    String::from_utf8_lossy(&noop_out.stderr).contains("[MUTANT_MATCHES_BASELINE]"),
    "stderr={}",
    String::from_utf8_lossy(&noop_out.stderr)
  );
  assert_eq!(fs::read_to_string(&bug_trace_path).expect("BugOne preserved after baseline-match"), saved_bug_one);

  // 10. Applying `--mutant-spec` to a non-mutant baseline entry fails closed.
  let baseline_with_mutant_flag = xtask_cli()
    .args(["itf-cache", "generate", "--root"])
    .arg(root)
    .arg("--quint-bin")
    .arg(&stub_quint)
    .arg("--mutant-spec")
    .arg(&mutated_spec_path)
    .arg("demo/single")
    .output()
    .expect("run --mutant-spec on baseline");
  assert!(!baseline_with_mutant_flag.status.success(), "--mutant-spec on baseline entry must fail");

  // 11. Simulating a silent baseline overwrite (both exact bytes and timestamp-shifted semantic
  // copy with updated `itf_json_hash` in manifest) is caught by `itf-cache verify --entry`.
  let manifest_path = root.join("itf-cache/manifests/demo.json");
  let mut manifest: Value =
    serde_json::from_str(&fs::read_to_string(&manifest_path).expect("read manifest")).expect("parse manifest");
  let baseline_bytes = fs::read(root.join("itf-cache/traces/demo/single.itf.json")).expect("read baseline trace");
  fs::write(&bug_trace_path, &baseline_bytes).expect("overwrite BugOne with exact baseline trace");
  let baseline_hash = manifest["entries"]["demo/single"]["itf_json_hash"].clone();
  manifest["entries"]["demo/mutant/BugOne"]["itf_json_hash"] = baseline_hash;
  fs::write(&manifest_path, format!("{}\n", serde_json::to_string_pretty(&manifest).expect("format manifest")))
    .expect("update manifest with overwritten baseline hash");

  let verify_exact_overwrite = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .args(["--entry", "demo/mutant/BugOne"])
    .output()
    .expect("run verify on exact overwritten mutant");
  assert!(!verify_exact_overwrite.status.success(), "verify must catch exact baseline overwrite");
  let verify_exact_stderr = String::from_utf8_lossy(&verify_exact_overwrite.stderr);
  assert!(verify_exact_stderr.contains("[MUTANT_MATCHES_BASELINE] demo/mutant/BugOne"), "{verify_exact_stderr}");
  assert!(verify_exact_stderr.contains("demo/single"), "{verify_exact_stderr}");

  // Now overwrite with a timestamp-shifted baseline trace (different raw hash, identical states).
  let shifted_trace = "{\"#meta\":{\"format\":\"ITF\",\"source\":\"crates/demo/specs/model.qnt\",\"timestamp\":424242},\"vars\":[\"x\"],\"states\":[{\"#meta\":{\"index\":0},\"x\":0}]}\n";
  let shifted_hash = "f69a4ed6afaea0af9d0a3417249be40281f5846c9f33119f4d0193df0f8770f9";
  fs::write(&bug_trace_path, shifted_trace).expect("overwrite BugOne with timestamp-shifted baseline trace");
  manifest["entries"]["demo/mutant/BugOne"]["itf_json_hash"] = Value::String(shifted_hash.to_owned());
  fs::write(&manifest_path, format!("{}\n", serde_json::to_string_pretty(&manifest).expect("format manifest")))
    .expect("update manifest with shifted baseline hash");

  let verify_shifted_overwrite = xtask_cli()
    .args(["itf-cache", "verify", "--root"])
    .arg(root)
    .args(["--entry", "demo/mutant/BugOne"])
    .output()
    .expect("run verify on timestamp-shifted overwritten mutant");
  assert!(!verify_shifted_overwrite.status.success(), "verify must catch timestamp-shifted baseline overwrite");
  let verify_shifted_stderr = String::from_utf8_lossy(&verify_shifted_overwrite.stderr);
  assert!(verify_shifted_stderr.contains("[MUTANT_MATCHES_BASELINE] demo/mutant/BugOne"), "{verify_shifted_stderr}");
  assert!(verify_shifted_stderr.contains("demo/single"), "{verify_shifted_stderr}");
}

#[cfg(unix)]
fn run_itf_cache(root: &Path, args: &[&str]) -> std::process::Output {
  let (sub, rest) = args.split_first().expect("subcommand");
  xtask_cli().args(["itf-cache", sub, "--root"]).arg(root).args(rest).output().expect("run itf-cache")
}

#[cfg(unix)]
fn assert_itf_cache_ok(root: &Path, args: &[&str]) {
  let output = run_itf_cache(root, args);
  assert!(output.status.success(), "{args:?} failed: {}", String::from_utf8_lossy(&output.stderr));
}

#[cfg(unix)]
fn assert_itf_cache_fails_with(root: &Path, args: &[&str], expected: &str) {
  let output = run_itf_cache(root, args);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(!output.status.success(), "{args:?} must fail with `{expected}`");
  assert!(stderr.contains(expected), "{args:?} must report `{expected}`: {stderr}");
}

/// Generated repo whose `demo/mutant/BugOne` diverges (`x = 100`) from both sibling baselines, with
/// `noop.qnt` ready as a mutant source that reproduces the states of `demo/single`.
#[cfg(unix)]
fn setup_generated_mutant_repo(root: &Path) {
  setup_repo_with_mutants(root);
  write_spec_aware_stub_quint(root);
  let model = fs::read_to_string(root.join("crates/demo/specs/model.qnt")).expect("read model.qnt");
  write_file(root, "bug.qnt", &format!("{model}// BUG_ROOT\n"));
  write_file(root, "noop.qnt", &format!("{model}// COMMENT_ONLY_NOOP\n"));
  let bin = root.join("spec-aware-stub-quint");
  let bin = bin.to_str().expect("utf-8 stub path");
  assert_itf_cache_ok(root, &["generate", "--quint-bin", bin, "--skip-mutants", "crates/demo/specs/model.qnt"]);
  assert_itf_cache_ok(root, &["generate", "--quint-bin", bin, "--mutant-spec", "bug.qnt", "demo/mutant/BugOne"]);
  assert_itf_cache_ok(root, &["verify", "--entry", "demo/mutant/BugOne"]);
}

#[cfg(unix)]
#[test]
fn unselected_sibling_baseline_outside_the_repo_is_rejected_without_reading_it() {
  let outer = TempDir::new().expect("outer tempdir");
  let root = outer.path().join("repo");
  setup_generated_mutant_repo(&root);
  // The outside file has the mutant's states: a verifier that reads it reports a match.
  write_file(outer.path(), "outside.json", "{\"states\":[{\"#meta\":{\"index\":0},\"x\":100}]}\n");
  let bin = root.join("spec-aware-stub-quint");
  let bin = bin.to_str().expect("utf-8 stub path");
  let manifest_path = root.join("itf-cache/manifests/demo.json");
  let raw = fs::read_to_string(&manifest_path).expect("read manifest");

  // The first path starts with the trace directory of `demo`, so only the check of the path itself
  // can stop `generate`. The layout check stops it for the other two.
  let within_the_stem = "itf-cache/traces/demo/../../../../outside.json";
  let absolute = outer.path().join("outside.json").to_string_lossy().into_owned();
  for escaping in [within_the_stem, "../outside.json", absolute.as_str()] {
    let mut manifest: Value = serde_json::from_str(&raw).expect("parse manifest");
    manifest["entries"]["demo/single"]["trace"] = json!(escaping);
    fs::write(&manifest_path, manifest.to_string()).expect("write manifest");
    let unsafe_path = format!("`demo/single`: `trace` must be a safe repo-relative `.json` path, got `{escaping}`");
    assert_itf_cache_fails_with(&root, &["verify", "--entry", "demo/mutant/BugOne"], &unsafe_path);
    let generate = ["generate", "--quint-bin", bin, "--mutant-spec", "bug.qnt", "demo/mutant/BugOne"];
    let refusal = if escaping == within_the_stem { unsafe_path.as_str() } else { "[FOREIGN_TRACE] demo/single" };
    assert_itf_cache_fails_with(&root, &generate, refusal);
  }
}

#[cfg(unix)]
#[test]
fn missing_or_unparseable_sibling_baseline_fails_the_divergence_guard() {
  let tmp = TempDir::new().expect("tempdir");
  let root = tmp.path();
  setup_generated_mutant_repo(root);
  let bin = root.join("spec-aware-stub-quint");
  let bin = bin.to_str().expect("utf-8 stub path");
  let baseline = root.join("itf-cache/traces/demo/single.itf.json");
  let mutant = root.join("itf-cache/traces/demo/mutant/BugOne.itf.json");
  let mutant_before = fs::read(&mutant).expect("read mutant trace");
  let expected = "[UNVERIFIABLE_BASELINE] demo/mutant/BugOne: cannot compare with baseline entry `demo/single`";
  let generate = ["generate", "--quint-bin", bin, "--mutant-spec", "noop.qnt", "demo/mutant/BugOne"];

  for broken in [None, Some("not json"), Some("{\"vars\":[]}"), Some("{\"states\":[]}")] {
    match broken {
      | None => fs::remove_file(&baseline).expect("remove baseline trace"),
      | Some(content) => fs::write(&baseline, content).expect("break baseline trace"),
    }
    assert_itf_cache_fails_with(root, &["verify", "--entry", "demo/mutant/BugOne"], expected);
    assert_itf_cache_fails_with(root, &generate, expected);
    assert_eq!(fs::read(&mutant).expect("read mutant trace"), mutant_before, "mutant trace must be preserved");
  }
}

#[cfg(unix)]
#[test]
fn stale_sibling_baseline_fails_the_divergence_guard() {
  let tmp = TempDir::new().expect("tempdir");
  let root = tmp.path();
  setup_generated_mutant_repo(root);
  let bin = root.join("spec-aware-stub-quint");
  let bin = bin.to_str().expect("utf-8 stub path");
  let manifest = root.join("itf-cache/manifests/demo.json");
  let mutant = root.join("itf-cache/traces/demo/mutant/BugOne.itf.json");
  let mutant_before = fs::read(&mutant).expect("read mutant trace");
  let manifest_before = fs::read(&manifest).expect("read manifest");

  // The edited baseline parses and differs from every mutant, so only its hash shows the edit.
  write_file(root, "itf-cache/traces/demo/single.itf.json", "{\"states\":[{\"#meta\":{\"index\":0},\"x\":7}]}\n");
  let expected = "[UNVERIFIABLE_BASELINE] demo/mutant/BugOne: cannot compare with baseline entry `demo/single`: \
                  `itf-cache/traces/demo/single.itf.json`: itf_json_hash mismatch";
  assert_itf_cache_fails_with(root, &["verify", "--entry", "demo/mutant/BugOne"], expected);
  // `noop.qnt` gives the states of the real `demo/single`, which the edited file no longer shows.
  for source in ["bug.qnt", "noop.qnt"] {
    let generate = ["generate", "--quint-bin", bin, "--mutant-spec", source, "demo/mutant/BugOne"];
    assert_itf_cache_fails_with(root, &generate, expected);
    assert_eq!(fs::read(&mutant).expect("read mutant trace"), mutant_before, "mutant trace must be preserved");
    assert_eq!(fs::read(&manifest).expect("read manifest"), manifest_before, "manifest must be preserved");
  }
}

#[cfg(unix)]
#[test]
fn baseline_regeneration_rechecks_preserved_mutants_before_writing_anything() {
  let tmp = TempDir::new().expect("tempdir");
  let root = tmp.path();
  setup_repo_with_mutants(root);
  let bin = write_spec_aware_stub_quint(root);
  let bin = bin.to_str().expect("utf-8 stub path");
  let mutant = "itf-cache/traces/demo/mutant/BugOne.itf.json";
  let manifest_before = fs::read(root.join("itf-cache/manifests/demo.json")).expect("read manifest");
  let by_spec = ["generate", "--quint-bin", bin, "--skip-mutants", "crates/demo/specs/model.qnt"];
  let by_id = ["generate", "--quint-bin", bin, "demo/single"];

  // The preserved mutant has the states that the regenerated `demo/single` is about to get.
  write_file(root, mutant, "{\"states\":[{\"#meta\":{\"index\":0},\"x\":0}]}\n");
  for args in [&by_spec[..], &by_id[..]] {
    assert_itf_cache_fails_with(root, args, "[MUTANT_MATCHES_BASELINE] demo/mutant/BugOne");
    assert!(!root.join("itf-cache/traces/demo/single.itf.json").exists(), "{args:?} wrote the refused baseline");
    assert!(!root.join("itf-cache/traces/demo/init.itf.json").exists(), "{args:?} wrote a part of the run");
    assert_eq!(fs::read(root.join("itf-cache/manifests/demo.json")).expect("read manifest"), manifest_before);
  }

  // A preserved mutant that cannot be compared is refused as well.
  write_file(root, mutant, "not json");
  assert_itf_cache_fails_with(root, &by_spec, "[INVALID_TRACE_JSON] demo/mutant/BugOne");

  // A mutant that has no trace yet cannot block the first generation of its baselines.
  fs::remove_file(root.join(mutant)).expect("remove mutant trace");
  assert_itf_cache_ok(root, &by_spec);
}

/// Generated repo with the specs `demo` and `other`, whose manifests and traces are complete.
#[cfg(unix)]
fn setup_two_generated_specs(root: &Path) {
  setup_repo(root);
  let model = fs::read_to_string(root.join("crates/demo/specs/model.qnt")).expect("read model.qnt");
  write_file(root, "crates/demo/specs/other.qnt", &model.replace("module model", "module other"));
  let zero = "0".repeat(64);
  let other = json!({
    "schema_version": 1,
    "entries": {
      "other/single": {
        "spec": "crates/demo/specs/other.qnt",
        "trace": "itf-cache/traces/other/single.itf.json",
        "kind": "test",
        "test": "smokeTest",
        "qnt_closure_hash": zero,
        "itf_json_hash": zero
      }
    }
  });
  write_file(root, OTHER_MANIFEST, &other.to_string());
  write_stub_quint(root);
  let bin = root.join("stub-quint");
  assert_itf_cache_ok(root, &["generate", "--quint-bin", bin.to_str().expect("utf-8 stub path"), "--all"]);
  assert_itf_cache_ok(root, &["verify"]);
}

#[cfg(unix)]
const DEMO_MANIFEST: &str = "itf-cache/manifests/demo.json";
#[cfg(unix)]
const OTHER_MANIFEST: &str = "itf-cache/manifests/other.json";

#[cfg(unix)]
fn edit_manifest(root: &Path, rel: &str, edit: impl FnOnce(&mut Value)) {
  let raw = fs::read_to_string(root.join(rel)).expect("read manifest");
  let mut manifest: Value = serde_json::from_str(&raw).expect("parse manifest");
  edit(&mut manifest);
  write_file(root, rel, &manifest.to_string());
}

#[cfg(unix)]
#[test]
fn verify_and_generate_reject_every_fault_of_the_manifest_layout() {
  let fixture = TempDir::new().expect("tempdir");
  setup_two_generated_specs(fixture.path());
  let demo = fs::read_to_string(fixture.path().join(DEMO_MANIFEST)).expect("read demo manifest");

  type Fault<'a> = (&'a str, Box<dyn Fn(&Path) + 'a>);
  let faults: Vec<Fault<'_>> = vec![
    (
      "[LEGACY_MANIFEST] `itf-cache/manifest.json`",
      Box::new(|root| write_file(root, "itf-cache/manifest.json", &demo)),
    ),
    (
      "[LEGACY_MANIFEST] `itf-cache/manifest.json`",
      Box::new(|root| fs::create_dir(root.join("itf-cache/manifest.json")).expect("create a directory")),
    ),
    (
      "[STRAY_FILE] `itf-cache/manifests/demo.json.orig`",
      Box::new(|root| write_file(root, "itf-cache/manifests/demo.json.orig", &demo)),
    ),
    ("[STRAY_FILE] `itf-cache/manifests/.json`", Box::new(|root| write_file(root, "itf-cache/manifests/.json", &demo))),
    (
      "[STRAY_FILE] `itf-cache/manifests/nested.json`",
      Box::new(|root| write_file(root, "itf-cache/manifests/nested.json/demo.json", &demo)),
    ),
    (
      "[NO_MANIFESTS] `itf-cache/manifests`",
      Box::new(|root| {
        for rel in [DEMO_MANIFEST, OTHER_MANIFEST] {
          fs::remove_file(root.join(rel)).expect("remove manifest");
        }
      }),
    ),
    (
      "[EMPTY_MANIFEST] `itf-cache/manifests/none.json`",
      Box::new(|root| write_file(root, "itf-cache/manifests/none.json", "{\"schema_version\":1,\"entries\":{}}")),
    ),
    (
      "parse manifest itf-cache/manifests/none.json",
      Box::new(|root| write_file(root, "itf-cache/manifests/none.json", "")),
    ),
    (
      "[INVALID_MANIFEST] unsupported schema_version `2` (expected `1`) in `itf-cache/manifests/other.json`",
      Box::new(|root| edit_manifest(root, OTHER_MANIFEST, |manifest| manifest["schema_version"] = json!(2))),
    ),
    (
      "[FOREIGN_ENTRY] demo/moved: `itf-cache/manifests/other.json` may hold only entry IDs that start with `other/`",
      Box::new(|root| {
        edit_manifest(root, OTHER_MANIFEST, |manifest| {
          let entry = manifest["entries"]["other/single"].clone();
          manifest["entries"]["demo/moved"] = entry;
        });
      }),
    ),
    (
      "[DUPLICATE_ENTRY] demo/single: `itf-cache/manifests/other.json` repeats an entry of another manifest file",
      Box::new(|root| {
        edit_manifest(root, OTHER_MANIFEST, |manifest| {
          let entry = manifest["entries"]["other/single"].clone();
          manifest["entries"]["demo/single"] = entry;
        });
      }),
    ),
    (
      "duplicate entry ID `other/single`",
      Box::new(|root| {
        let raw = fs::read_to_string(root.join(OTHER_MANIFEST)).expect("read manifest");
        let twice = raw.replacen("\"entries\": {", "\"entries\": { \"other/single\": ENTRY,", 1);
        let entry = serde_json::from_str::<Value>(&raw).expect("parse manifest")["entries"]["other/single"].to_string();
        assert_ne!(raw, twice, "the manifest is printed in another form");
        write_file(root, OTHER_MANIFEST, &twice.replace("ENTRY", &entry));
      }),
    ),
    (
      "[FOREIGN_TRACE] other/single: `itf-cache/manifests/other.json` may hold only traces under \
       `itf-cache/traces/other/`, got `itf-cache/traces/demo/single.itf.json`",
      Box::new(|root| {
        edit_manifest(root, OTHER_MANIFEST, |manifest| {
          manifest["entries"]["other/single"]["trace"] = json!("itf-cache/traces/demo/single.itf.json");
        });
      }),
    ),
  ];
  let expected_traces = ["demo/init", "demo/single", "other/single"];
  for (expected, inject) in faults {
    let tmp = TempDir::new().expect("tempdir");
    let root = tmp.path();
    setup_two_generated_specs(root);
    inject(root);
    assert_itf_cache_fails_with(root, &["verify"], expected);
    let trace = |id: &str| fs::read(root.join(format!("itf-cache/traces/{id}.itf.json"))).expect("read trace");
    let before = expected_traces.map(trace);
    let bin = root.join("stub-quint");
    let bin = bin.to_str().expect("utf-8 stub path");
    assert_itf_cache_fails_with(root, &["generate", "--quint-bin", bin, "demo/init"], expected);
    assert_eq!(expected_traces.map(trace), before, "a refused `generate` changed a trace");
  }
}

#[cfg(unix)]
#[test]
fn verify_rejects_a_trace_file_without_an_entry() {
  let tmp = TempDir::new().expect("tempdir");
  let root = tmp.path();
  setup_two_generated_specs(root);
  for orphan in ["demo/left_over.itf.json", "demo/mutant/left_over.itf.json", "unknown/init.itf.json", "top.itf.json"] {
    let path = format!("itf-cache/traces/{orphan}");
    write_file(root, &path, "{\"states\":[{\"x\":0}]}\n");
    let expected = format!("[ORPHAN_TRACE] `{path}` belongs to no manifest entry");
    assert_itf_cache_fails_with(root, &["verify"], &expected);
    fs::remove_file(root.join(&path)).expect("remove orphan");
  }
  assert_itf_cache_ok(root, &["verify"]);

  // Deleting a manifest leaves the traces of its spec without an entry.
  fs::remove_file(root.join(OTHER_MANIFEST)).expect("remove manifest");
  assert_itf_cache_fails_with(root, &["verify"], "[ORPHAN_TRACE] `itf-cache/traces/other/single.itf.json`");
}

#[cfg(unix)]
#[test]
fn generate_writes_only_the_manifests_of_the_generated_entries() {
  let tmp = TempDir::new().expect("tempdir");
  let root = tmp.path();
  setup_two_generated_specs(root);
  let bin = root.join("stub-quint");
  let bin = bin.to_str().expect("utf-8 stub path");
  let demo_before = fs::read(root.join(DEMO_MANIFEST)).expect("read demo manifest");

  // `generate` would print the other manifest in its canonical form, so this one shows a write.
  let raw = fs::read_to_string(root.join(OTHER_MANIFEST)).expect("read other manifest");
  let compact = serde_json::from_str::<Value>(&raw).expect("parse other manifest").to_string();
  write_file(root, OTHER_MANIFEST, &compact);
  edit_manifest(root, DEMO_MANIFEST, |manifest| {
    manifest["entries"]["demo/init"]["itf_json_hash"] = json!("0".repeat(64))
  });

  assert_itf_cache_ok(root, &["generate", "--quint-bin", bin, "demo/init"]);
  assert_eq!(fs::read(root.join(DEMO_MANIFEST)).expect("read demo manifest"), demo_before, "one canonical form");
  assert_eq!(fs::read_to_string(root.join(OTHER_MANIFEST)).expect("read other manifest"), compact);
  let files = fs::read_dir(root.join("itf-cache/manifests")).expect("list manifests").count();
  assert_eq!(files, 2, "`generate` left a temporary file");
  assert_itf_cache_ok(root, &["verify"]);
}

/// A repo with the baselines `demo/init` and `demo/single` and the mutant `demo/mutant/BugOne`, all
/// generated, whose temporary files go to the returned directory.
#[cfg(unix)]
struct RecordedMutant {
  repo:      TempDir,
  temporary: TempDir,
}

#[cfg(unix)]
impl RecordedMutant {
  const ID: &str = "demo/mutant/BugOne";
  const MANIFEST: &str = "itf-cache/manifests/demo.json";
  const SPECS: [&str; 3] =
    ["crates/demo/specs/base.qnt", "crates/demo/specs/contract.qnt", "crates/demo/specs/model.qnt"];
  const TRACE: &str = "itf-cache/traces/demo/mutant/BugOne.itf.json";

  fn new() -> Self {
    let repo = TempDir::new().expect("tempdir");
    setup_generated_mutant_repo(repo.path());
    write_file(repo.path(), "package.json", r#"{"devDependencies":{"@informalsystems/quint":"0.35.0"}}"#);
    edit_manifest(repo.path(), Self::MANIFEST, |manifest| {
      manifest["entries"].as_object_mut().expect("entries").remove("demo/invariant_mutant/InvBug");
    });
    fs::remove_dir_all(repo.path().join("itf-cache/traces/demo/invariant_mutant")).expect("remove InvBug trace");
    Self { repo, temporary: TempDir::new().expect("directory for temporary files") }
  }

  fn record(&self, entry_id: &str, edits: &Value) {
    edit_manifest(self.repo.path(), Self::MANIFEST, |manifest| {
      manifest["entries"][entry_id]["mutant_edits"] = edits.clone();
    });
  }

  fn recorded(&self, entry_id: &str) -> Option<Value> {
    let manifest: Value = serde_json::from_slice(&self.read(Self::MANIFEST)).expect("parse manifest");
    manifest["entries"][entry_id].get("mutant_edits").cloned()
  }

  fn read(&self, rel: &str) -> Vec<u8> {
    fs::read(self.repo.path().join(rel)).expect("read file of the repo")
  }

  /// Runs the command and returns its stderr. It must leave every spec as it was and no temporary
  /// file behind, also when it fails.
  fn run(&self, succeeds: bool, args: &[&str]) -> String {
    let root = self.repo.path();
    let specs = Self::SPECS.map(|spec| self.read(spec));
    let output = xtask_cli()
      .arg("itf-cache")
      .args(args)
      .arg("--root")
      .arg(root)
      .arg("--quint-bin")
      .arg(root.join("spec-aware-stub-quint"))
      .env("TMPDIR", self.temporary.path())
      .output()
      .expect("run itf-cache");
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(output.status.success(), succeeds, "{args:?}: {stderr}");
    assert_eq!(Self::SPECS.map(|spec| self.read(spec)), specs, "{args:?} changed a spec");
    assert_eq!(fs::read_dir(self.temporary.path()).expect("list temporary files").count(), 0, "{args:?} left files");
    stderr
  }
}

#[cfg(unix)]
const REGENERATE_MISSING: [&str; 3] = ["fetch", "--offline", "--generate-missing"];

#[cfg(unix)]
#[test]
fn recorded_mutant_edits_repeat_a_mutant_without_a_patched_spec() {
  let mutant = RecordedMutant::new();
  let root = mutant.repo.path();
  let edits = json!([{ "find": "LIMIT = 2", "replace": "LIMIT = 99", "file": "crates/demo/specs/base.qnt" }]);
  write_file(root, "edits.json", &edits.to_string());

  // `--mutant-edits` records what made the trace, and an entry without edits gets no new field.
  mutant.run(true, &["generate", "--mutant-edits", "edits.json", RecordedMutant::ID]);
  assert_eq!(mutant.recorded(RecordedMutant::ID), Some(edits.clone()));
  assert_eq!(mutant.recorded("demo/single"), None);
  let (trace, manifest) = (mutant.read(RecordedMutant::TRACE), mutant.read(RecordedMutant::MANIFEST));
  let states: Value = serde_json::from_slice(&trace).expect("parse the trace of the mutant");
  assert_eq!(states["states"][0]["x"], 200);

  // The manifest alone is enough from now on.
  for command in [&REGENERATE_MISSING[..], &["generate", RecordedMutant::ID], &["generate", "--all"]] {
    fs::remove_file(root.join(RecordedMutant::TRACE)).expect("remove the trace of the mutant");
    mutant.run(true, command);
    assert_eq!(mutant.read(RecordedMutant::TRACE), trace, "{command:?}");
    assert_eq!(mutant.read(RecordedMutant::MANIFEST), manifest, "{command:?}");
  }

  // Edits that make another trace than the recorded one are no source for it.
  mutant.record(RecordedMutant::ID, &json!([{ "find": "c::CAP", "replace": "c::CAP // BUG_ROOT" }]));
  fs::remove_file(root.join(RecordedMutant::TRACE)).expect("remove the trace of the mutant");
  let refusal = mutant.run(false, &REGENERATE_MISSING);
  assert!(refusal.contains("[HASH_MISMATCH]"), "{refusal}");
  assert!(!root.join(RecordedMutant::TRACE).exists());
}

#[cfg(unix)]
#[test]
fn recorded_mutant_edits_that_do_not_fit_the_spec_are_refused() {
  let mutant = RecordedMutant::new();
  let root = mutant.repo.path();
  let trace = mutant.read(RecordedMutant::TRACE);
  let fitting = json!({ "find": "c::CAP", "replace": "c::CAP // BUG_ROOT" });
  let cases = [
    (json!([fitting, { "find": "absent", "replace": "x" }]), "mutant edit #1 did not match in"),
    (json!([{ "find": "action", "replace": "x" }]), "mutant edit #0 matched 2 times in"),
    (json!([fitting, { "find": "c::CAP // BUG_ROOT", "replace": "c::CAP" }]), "[MUTANT_SPEC_UNCHANGED]"),
  ];
  for (edits, objection) in cases {
    mutant.record(RecordedMutant::ID, &edits);
    let manifest = mutant.read(RecordedMutant::MANIFEST);
    let refusal = mutant.run(false, &["generate", RecordedMutant::ID]);
    assert!(refusal.contains(objection), "{refusal}");
    assert_eq!(mutant.read(RecordedMutant::TRACE), trace);

    fs::remove_file(root.join(RecordedMutant::TRACE)).expect("remove the trace of the mutant");
    let refusal = mutant.run(false, &REGENERATE_MISSING);
    assert!(refusal.contains(objection), "{refusal}");
    assert!(!root.join(RecordedMutant::TRACE).exists());
    assert_eq!(mutant.read(RecordedMutant::MANIFEST), manifest);
    fs::write(root.join(RecordedMutant::TRACE), &trace).expect("restore the trace of the mutant");
  }
}

#[cfg(unix)]
#[test]
fn recorded_mutant_edits_follow_the_flags_and_belong_to_mutants() {
  let mutant = RecordedMutant::new();
  let by_spec = ["generate", "crates/demo/specs/model.qnt"];
  let edits = json!([{ "find": "c::CAP", "replace": "c::CAP // BUG_ROOT" }]);
  mutant.record(RecordedMutant::ID, &edits);

  // `--skip-mutants` still preserves the mutant, and refuses one that is named by its ID.
  let trace = mutant.read(RecordedMutant::TRACE);
  mutant.run(true, &[&by_spec[..], &["--skip-mutants"]].concat());
  assert_eq!(mutant.read(RecordedMutant::TRACE), trace);
  let refusal = mutant.run(false, &["generate", "--skip-mutants", RecordedMutant::ID]);
  assert!(refusal.contains("[MUTANT_REGENERATE_REFUSED]"), "{refusal}");

  // A whole mutated spec takes the place of the recorded edits, which no longer make the trace.
  mutant.run(true, &["generate", "--mutant-spec", "bug.qnt", RecordedMutant::ID]);
  assert_eq!(mutant.recorded(RecordedMutant::ID), None);

  // A baseline comes from the spec as it is.
  mutant.record("demo/single", &edits);
  for args in [&["generate", "demo/single"][..], &["generate", "--skip-mutants", "demo/single"]] {
    let refusal = mutant.run(false, args);
    assert!(refusal.contains("can only be used with a mutant entry, but `demo/single` is a baseline"), "{refusal}");
  }
}

/// A change of the spec can make a mutant and its baseline equal although both differ from their
/// cached traces, so the new traces are compared with each other.
#[cfg(unix)]
#[test]
fn a_bulk_run_compares_the_new_traces_of_mutants_and_baselines_with_each_other() {
  let mutant = RecordedMutant::new();
  let root = mutant.repo.path();
  mutant.record(RecordedMutant::ID, &json!([{ "find": "c::CAP", "replace": "c::CAP // BUG_ROOT" }]));
  mutant.run(true, &["generate", "--all"]);
  let files = [
    RecordedMutant::MANIFEST,
    RecordedMutant::TRACE,
    "itf-cache/traces/demo/init.itf.json",
    "itf-cache/traces/demo/single.itf.json",
  ];
  let cached = files.map(|file| mutant.read(file));

  // `x` was 0 in the baseline and 100 in the mutant. With this constant it is 200 in both.
  let base = String::from_utf8(mutant.read("crates/demo/specs/base.qnt")).expect("UTF-8 spec");
  write_file(root, "crates/demo/specs/base.qnt", &base.replace("LIMIT = 2", "LIMIT = 99"));
  for target in ["--all", "crates/demo/specs/model.qnt"] {
    let refusal = mutant.run(false, &["generate", target]);
    assert!(refusal.contains("[MUTANT_MATCHES_BASELINE] demo/mutant/BugOne"), "{refusal}");
    assert!(refusal.contains("baseline entry `demo/single`"), "{refusal}");
    assert_eq!(files.map(|file| mutant.read(file)), cached, "{target} changed the cache");
  }

  // Without any trace in the checkout, the new ones are enough for the comparison.
  write_file(root, "crates/demo/specs/base.qnt", &base);
  for trace in &files[1..] {
    fs::remove_file(root.join(trace)).expect("remove a trace");
  }
  mutant.run(true, &["generate", "--all"]);
  assert_eq!(files.map(|file| mutant.read(file)), cached);
}
