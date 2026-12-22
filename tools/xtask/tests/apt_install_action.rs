// SPDX-License-Identifier: Apache-2.0
//! `.github/actions/apt-install` leaves a slow mirror and names a failed download (#2265).
#![cfg(unix)]

use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command};

use serde_json::Value;

const SLOW: &str = "http://slow.example/ubuntu/\tpriority:1\n";
const OTHER: &str = "https://other.example/ubuntu/\tpriority:2\n";

struct Run {
  code: Option<i32>,
  stderr: String,
  calls: Vec<String>,
  mirrors: String,
}

/// Runs the script of the action. `timeout` reports an exceeded limit while the first mirror of the
/// list is the slow one.
fn install(mirrors: &str) -> Run {
  let action = include_str!("../../../.github/actions/apt-install/action.yml");
  let action: Value = pr_signal_yaml::parse(action.as_bytes()).unwrap();
  let script = action["runs"]["steps"][0]["run"].as_str().expect("composite run script");
  let dir = tempfile::tempdir().unwrap();
  let list = dir.path().join("mirrors");
  let calls = dir.path().join("calls");
  fs::write(&list, mirrors).unwrap();
  for (name, body) in [
    ("sudo", "exec \"$@\""),
    (
      "timeout",
      "echo \"timeout $2\" >> \"$CALLS\"\nshift 2\nhead -n 1 \"$MIRRORS\" | grep -q slow && exit 124\nexec \"$@\"",
    ),
    ("apt-get", "echo \"apt-get $*\" >> \"$CALLS\""),
  ] {
    let stub = dir.path().join(name);
    fs::write(&stub, format!("#!/bin/sh\n{body}\n")).unwrap();
    fs::set_permissions(&stub, fs::Permissions::from_mode(0o755)).unwrap();
  }
  let path = format!("{}:{}", dir.path().display(), std::env::var("PATH").unwrap());
  let out = Command::new("/bin/bash")
    .args(["--noprofile", "--norc", "-eo", "pipefail", "-c", script])
    .env("PATH", path)
    .env("PACKAGES", "gcc qemu-user")
    .env("MIRRORS", &list)
    .env("CALLS", &calls)
    .output()
    .unwrap();
  Run {
    code: out.status.code(),
    stderr: String::from_utf8(out.stderr).unwrap(),
    calls: fs::read_to_string(&calls).unwrap().lines().map(str::to_owned).collect(),
    mirrors: fs::read_to_string(&list).unwrap(),
  }
}

const DOWNLOAD: &str = "apt-get install -y --no-install-recommends --download-only gcc qemu-user";
const INSTALL: &str = "apt-get install -y --no-install-recommends --no-download gcc qemu-user";

#[test]
fn a_normal_download_takes_one_attempt() {
  let run = install(&format!("{OTHER}{SLOW}"));
  assert_eq!(run.code, Some(0), "{}", run.stderr);
  assert_eq!(run.calls, ["timeout 120", "apt-get update", DOWNLOAD, INSTALL]);
}

#[test]
fn a_slow_mirror_is_left_for_the_next_one() {
  let run = install(&format!("{SLOW}{OTHER}"));
  assert_eq!(run.code, Some(0), "{}", run.stderr);
  assert_eq!(run.calls, ["timeout 120", "timeout 300", "apt-get update", DOWNLOAD, INSTALL]);
  assert_eq!(run.mirrors, OTHER);
}

#[test]
fn a_download_that_fails_twice_is_named_and_installs_nothing() {
  let run = install(SLOW);
  assert_eq!(run.code, Some(1));
  assert!(run.stderr.contains("::error::package download failed or timed out twice"), "{}", run.stderr);
  assert_eq!(run.calls, ["timeout 120", "timeout 300"]);
  assert_eq!(run.mirrors, SLOW, "the only mirror stays in the list");
}

#[test]
fn workflows_install_ubuntu_packages_through_the_action() {
  let workflows = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows");
  for entry in fs::read_dir(workflows).unwrap() {
    let path = entry.unwrap().path();
    if !path.extension().is_some_and(|extension| extension == "yml") {
      continue;
    }
    for (index, line) in fs::read_to_string(&path).unwrap().lines().enumerate() {
      assert!(
        line.trim_start().starts_with('#') || !line.contains("apt-get"),
        "{}:{}: use ./.github/actions/apt-install instead of apt-get, which has no limit on a slow mirror",
        path.display(),
        index + 1
      );
    }
  }
}
