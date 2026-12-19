// SPDX-License-Identifier: Apache-2.0
//! Runs `scripts/syn_check.sh` against a stand-in cargo and checks the scan it starts (#1873).
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  fs::{self, Permissions},
  process::Command,
};

use tempfile::tempdir;
use workflows_domain::syn_scan::{syn_scan_fault, SynScanFault};

use super::Check;

const SCRIPT: &str = "scripts/syn_check.sh";
const MANIFEST: &str = "tools/syn-check/Cargo.toml";
/// The stand-in cargo fails with this status; the script must exit with it.
const FAILED: i32 = 3;
const CRATES: [&str; 2] = ["crates/fraktor-actor", "crates/fraktor-stream"];
// The stand-in cargo writes one tab-separated line of arguments per call and fails.
const CARGO: &str = "#!/bin/sh\nfor arg in \"$@\"; do printf '%s\\t' \"$arg\"; done >> \"$SCAN_CALLS\"\necho >> \
                     \"$SCAN_CALLS\"\nexit \"$SCAN_STATUS\"\n";

fn is_scan(args: &[&str]) -> bool {
  args.first() == Some(&"run") && args.windows(2).any(|pair| pair == ["--manifest-path", MANIFEST])
}

pub(super) fn check() -> Check {
  let tmp = tempdir()?;
  let root = tmp.path();
  for dir in ["scripts", "bin"].iter().chain(CRATES.iter()) {
    fs::create_dir_all(root.join(dir))?;
  }
  // A file directly under crates/ is not a crate and must not be scanned.
  fs::write(root.join("crates/README.md"), "")?;
  fs::copy(SCRIPT, root.join(SCRIPT))?;
  let cargo = root.join("bin/cargo");
  fs::write(&cargo, CARGO)?;
  #[cfg(unix)]
  fs::set_permissions(&cargo, Permissions::from_mode(0o755))?;
  let calls = root.join("calls");
  fs::write(&calls, "")?;
  let status = Command::new("bash")
    .arg(SCRIPT)
    .current_dir(root)
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", root.join("bin").display()))
    .env("HOME", root)
    .env("SCAN_CALLS", &calls)
    .env("SCAN_STATUS", FAILED.to_string())
    .status()?;
  let log = fs::read_to_string(&calls)?;
  let scans: Vec<Vec<&str>> =
    log.lines().map(|line| line.split_terminator('\t').collect::<Vec<_>>()).filter(|args| is_scan(args)).collect();
  let scan: &[&str] = scans.first().map_or(&[], Vec::as_slice);
  let tail = scan.iter().position(|arg| *arg == "--").map_or(&[][..], |i| &scan[i + 1..]);
  let options = tail.get(..2) == Some(&["--format", "text"][..]) && !tail[2..].iter().any(|arg| arg.starts_with('-'));
  let paths = tail.get(2..).unwrap_or_default();
  let mut expected: Vec<&str> = CRATES.iter().copied().chain(["examples"]).collect();
  let mut actual = paths.to_vec();
  expected.sort_unstable();
  actual.sort_unstable();
  let reason = match syn_scan_fault(
    scans.len() == 1,
    !tail.contains(&"--rules"),
    options,
    actual == expected,
    status.code() == Some(FAILED),
  ) {
    | None => return Ok(()),
    | Some(SynScanFault::Count) => format!("expected one syn-check scan, found {}", scans.len()),
    | Some(SynScanFault::Rules) => "the syn-check scan narrows its rules with --rules; run every default rule".into(),
    | Some(SynScanFault::Options) => {
      format!("the syn-check scan must pass only --format text before its paths, found {tail:?}")
    },
    | Some(SynScanFault::Paths) => {
      format!("the syn-check scan must cover every crates/* directory and examples, found {paths:?}")
    },
    | Some(SynScanFault::Status) => {
      let code = status.code().map_or_else(|| "on a signal".into(), |code| code.to_string());
      format!("a failed syn-check scan exited {code}; return the scan status {FAILED}")
    },
  };
  Err(format!("{SCRIPT}: {reason}").into())
}
