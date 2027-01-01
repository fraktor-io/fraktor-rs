// SPDX-License-Identifier: Apache-2.0
//! How `scripts/check_pr.sh` starts the light check, reports what it left out, and keeps the full
//! run (#2363). Every tool it calls is a stand-in that records its arguments.
#![cfg(unix)]

use std::{
  fs,
  os::unix::fs::PermissionsExt,
  path::Path,
  process::{Command, Output},
};

use tempfile::{tempdir, TempDir};

const CARGO: &str = r#"#!/bin/sh
echo "cargo $*" >> "$CALLS"
case " $* " in
  *" light-check "*)
    echo "CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS" >> "$CALLS"
    for last; do :; done
    echo 'doctests: ci.yml check-lints-build (ready PR)' >> "$last"
    exit "${LIGHT_EXIT:-0}" ;;
esac
"#;
const FORMAL: &str = "import os, sys\nprint(os.environ['LEAN'] if 'lean' in sys.argv else '{\"targets\": []}')\n";
const NO_TARGETS: &str = r#"{"targets": []}"#;

fn executable(root: &Path, path: &str, text: &str) {
  let path = root.join(path);
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(&path, text).unwrap();
  fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn repository() -> TempDir {
  let root = tempdir().unwrap();
  let r = root.path();
  let scripts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts");
  for name in ["check_pr.sh", "syn_check.sh"] {
    executable(r, &format!("scripts/{name}"), &fs::read_to_string(scripts.join(name)).unwrap());
  }
  executable(r, "scripts/local_rust_pause_guard.py", "");
  executable(r, "scripts/select_rust_scope.py", "print('')\n");
  executable(r, "scripts/select_check_pr_jobs.py", "print('')\n");
  executable(r, "scripts/select_formal_targets.py", FORMAL);
  executable(r, "scripts/check_fast_gates.sh", "#!/bin/sh\necho \"fast gates $*\" >> \"$CALLS\"\n");
  executable(r, "tools/lean/scripts/build.sh", "#!/bin/sh\necho \"build.sh $*\" >> \"$CALLS\"\n");
  executable(r, "bin/cargo", CARGO);
  executable(r, "bin/git", "#!/bin/sh\necho deadbeef\n");
  executable(r, "bin/lake", "#!/bin/sh\n");
  executable(r, "bin/rustup", "#!/bin/sh\necho thumbv7em-none-eabihf\n");
  root
}

fn check_pr(root: &TempDir, args: &[&str], envs: &[(&str, &str)]) -> (Output, String) {
  let r = root.path();
  let calls = r.join("calls");
  let output = Command::new("bash")
    .arg(r.join("scripts/check_pr.sh"))
    .args(args)
    .env("PATH", format!("{}:{}", r.join("bin").display(), std::env::var("PATH").unwrap()))
    .env("HOME", r)
    .env("CALLS", &calls)
    .env("LEAN", NO_TARGETS)
    .env("CI", "true")
    .env("FRAKTOR_CHECK_PR_LOG_DIR", r.join("logs"))
    .envs(envs.iter().copied())
    .output()
    .unwrap();
  (output, fs::read_to_string(calls).unwrap_or_default())
}

fn text(output: &Output) -> String {
  [output.stdout.as_slice(), output.stderr.as_slice()].map(String::from_utf8_lossy).concat()
}

#[test]
fn the_default_run_is_light_and_lists_what_ci_runs() {
  let (output, calls) = check_pr(&repository(), &[], &[]);
  let text = text(&output);
  assert_eq!(output.status.code(), Some(0), "{text}");
  assert_eq!(calls.lines().count(), 2, "{calls}");
  assert!(calls.contains("-- light-check --skipped "), "{calls}");
  let (_, list) = text.split_once("check_pr: left to CI").expect(&text);
  assert!(list.contains("doctests: ci.yml check-lints-build (ready PR)"), "{text}");
}

#[test]
fn the_cargo_commands_of_a_light_run_keep_the_job_limit() {
  for (envs, jobs) in [(&[][..], "2"), (&[("FRAKTOR_JOBS", "3")], "3")] {
    let (output, calls) = check_pr(&repository(), &[], envs);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output));
    assert!(calls.contains(&format!("\nCARGO_BUILD_JOBS={jobs}\n")), "{calls}");
  }
}

#[test]
fn a_failed_light_check_fails_the_run_and_still_lists_what_ci_runs() {
  let (output, _) = check_pr(&repository(), &[], &[("LIGHT_EXIT", "1")]);
  let text = text(&output);
  assert_eq!(output.status.code(), Some(1), "{text}");
  assert!(text.contains("doctests: ci.yml check-lints-build (ready PR)") && !text.contains("PASS"), "{text}");
}

#[test]
fn the_full_run_starts_no_light_check() {
  let (output, calls) = check_pr(&repository(), &["--full"], &[]);
  assert_eq!(output.status.code(), Some(0), "{}", text(&output));
  assert!(calls.contains("fast gates") && !calls.contains("light-check"), "{calls}");
}

#[test]
fn a_light_run_lints_a_changed_lean_target_and_builds_no_proof() {
  let lean = r#"{"targets": [{"name": "RoundUp", "axioms_file": "RoundUp/Axioms.lean", "rust_changed": false}]}"#;
  let (output, calls) = check_pr(&repository(), &[], &[("LEAN", lean)]);
  assert_eq!(output.status.code(), Some(0), "{}", text(&output));
  assert_eq!(calls.lines().last(), Some("build.sh lint RoundUp"), "{calls}");
}

#[test]
fn an_unknown_argument_runs_nothing() {
  let (output, calls) = check_pr(&repository(), &["--fast"], &[]);
  assert_eq!(output.status.code(), Some(2));
  assert!(calls.is_empty() && text(&output).contains("[--full | --all]"), "{calls}");
}
