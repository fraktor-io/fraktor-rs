// SPDX-License-Identifier: Apache-2.0
//! Runs `scripts/syn_check.sh` against a stand-in cargo and checks the scan it starts (#1873).
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  collections::BTreeSet,
  fs,
  path::{Path, PathBuf},
  process::Command,
  thread,
};

use sha2::{Digest, Sha256};
use tempfile::tempdir;
use workflows_domain::{
  contract::SYN_CHECK_SCRIPT,
  syn_scan::{syn_scan_fault, SynScanFault},
};

use super::Check;

const SCRIPT: &str = "scripts/syn_check.sh";
const MANIFEST: &str = "tools/syn-check/Cargo.toml";
const STUB_DIR: &str = "tools/xtask/xtask/syn-scan-stub";
/// SHA-256 of the reviewed stand-in cargo; every verdict of [`check`] rests on what it records.
const STUBS: &[(&str, &str)] = &[("cargo", "08a100312fd3ed4b98a9341f49d4f6d5a975853b43c86cbc3c40aad3dbc8e3a3")];
const DIGEST: &str = "differs from the reviewed script; review the change and update SYN_CHECK_SCRIPT in contract.rs";
/// Each run of the script: the value of CI, if set, and the status of the failed scan. Exit 1 is a
/// violation and exit 2 a usage or I/O error of syn-check; CI and local runs take the same scan.
const RUNS: [(Option<&str>, i32); 4] = [(None, 1), (None, 2), (Some("true"), 1), (Some("true"), 2)];

fn is_scan(args: &[&str]) -> bool {
  args.first() == Some(&"run") && args.windows(2).any(|pair| pair == ["--manifest-path", MANIFEST])
}

/// Every workspace product crate directory of the checkout (from `cargo metadata`) and `examples`.
fn expected_paths(root: &Path) -> Result<Vec<String>, Box<dyn std::error::Error>> {
  let mut paths: Vec<String> = crate::workspace_crates::load_product_crates(root)
    .map_err(|err| format!("{SCRIPT}: {err}"))?
    .into_iter()
    .map(|krate| krate.rel_dir)
    .collect();
  paths.push("examples".into());
  paths.sort_unstable();
  Ok(paths)
}

/// Run the checkout's script once and name the first property of its scan that differs.
///
/// `stub_dir` must point to a pre-existing directory containing the static executable `cargo`
/// stand-in, so no freshly written file is ever executed (avoiding Linux `ETXTBSY` when sibling
/// threads spawn child processes concurrently, #2200).
fn probe(
  script: &Path,
  stub_dir: &Path,
  ci: Option<&str>,
  failed: i32,
  expected: &[String],
) -> Result<Option<String>, Box<dyn std::error::Error>> {
  let tmp = tempdir()?;
  let calls = tmp.path().join("calls");
  fs::write(&calls, "")?;
  let mut command = Command::new("bash");
  command
    .arg(script)
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", stub_dir.display()))
    .env("HOME", tmp.path())
    .env("SCAN_CALLS", &calls)
    .env("SCAN_STATUS", failed.to_string());
  if let Some(value) = ci {
    command.env("CI", value);
  }
  let status = command.status()?;
  let log = fs::read_to_string(&calls)?;
  let scans: Vec<Vec<&str>> =
    log.lines().map(|line| line.split_terminator('\t').collect::<Vec<_>>()).filter(|args| is_scan(args)).collect();
  let scan: &[&str] = scans.first().map_or(&[], Vec::as_slice);
  let tail = scan.iter().position(|arg| *arg == "--").map_or(&[][..], |i| &scan[i + 1..]);
  let is_workspace = tail.get(2..) == Some(&["--workspace"][..]);
  let options = tail.get(..2) == Some(&["--format", "text"][..])
    && (is_workspace || !tail[2..].iter().any(|arg| arg.starts_with('-')));
  let mut paths: Vec<&str> = if is_workspace { Vec::new() } else { tail.get(2..).unwrap_or_default().to_vec() };
  paths.sort_unstable();
  let missing: Vec<&str> = expected.iter().map(String::as_str).filter(|path| !paths.contains(path)).collect();
  let unexpected: Vec<&str> = paths.iter().copied().filter(|path| !expected.iter().any(|e| e == path)).collect();
  let context = format!("{}, cargo exit {failed}", ci.map_or_else(|| "CI unset".into(), |value| format!("CI={value}")));
  let reason = match syn_scan_fault(
    scans.len() == 1,
    !tail.contains(&"--rules"),
    options,
    is_workspace || (paths.len() == expected.len() && missing.is_empty()),
    status.code() == Some(failed),
    true,
  ) {
    | None => return Ok(None),
    | Some(SynScanFault::Count) => format!("expected one syn-check scan, found {} ({context})", scans.len()),
    | Some(SynScanFault::Rules) => {
      format!("the syn-check scan narrows its rules with --rules ({context}); run every default rule")
    },
    | Some(SynScanFault::Options) => {
      let flags: Vec<&str> = tail.iter().copied().filter(|arg| !expected.iter().any(|e| e == arg)).collect();
      format!("the syn-check scan must pass only --format text before its paths, found {flags:?} ({context})")
    },
    | Some(SynScanFault::Paths) => format!(
      "the syn-check scan must cover every crates/* directory and examples, missing {}, unexpected {} ({context})",
      listing(&missing),
      listing(&unexpected)
    ),
    | Some(SynScanFault::Status) => {
      let code = status.code().map_or_else(|| "on a signal".into(), |code| code.to_string());
      format!("a failed syn-check scan exited {code}; return the scan status {failed} ({context})")
    },
    | Some(SynScanFault::Digest) => DIGEST.into(),
  };
  Ok(Some(reason))
}

/// At most three paths and how many more there are.
fn listing(paths: &[&str]) -> String {
  let shown = paths.iter().take(3).copied().collect::<Vec<_>>().join(", ");
  match paths.len() {
    | 0 => "none".into(),
    | 1..=3 => shown,
    | n => format!("{shown} and {} more", n - 3),
  }
}

/// The directory `dir` of committed stand-in executables, once it holds exactly the reviewed
/// `stubs` (file name and SHA-256).
///
/// Callers put it on `PATH` as is. Executing a copy written at runtime can fail with `ETXTBSY` on
/// Linux (#2200, #2215).
pub(super) fn reviewed_stubs(
  root: &Path,
  dir: &str,
  stubs: &[(&str, &str)],
) -> Result<PathBuf, Box<dyn std::error::Error>> {
  let path = fs::canonicalize(root.join(dir)).map_err(|err| format!("{dir}: {err}"))?;
  let mut found = BTreeSet::new();
  for entry in fs::read_dir(&path)? {
    found.insert(entry?.file_name().to_string_lossy().into_owned());
  }
  let reviewed: BTreeSet<String> = stubs.iter().map(|(name, _)| (*name).to_owned()).collect();
  if found != reviewed {
    return Err(format!("{dir}: expected the stand-ins {reviewed:?}, found {found:?}").into());
  }
  for (name, digest) in stubs {
    let file = path.join(name);
    #[cfg(unix)]
    if fs::metadata(&file)?.permissions().mode() & 0o111 == 0 {
      return Err(format!("{dir}/{name}: the stand-in is not executable").into());
    }
    let actual = format!("{:x}", Sha256::digest(fs::read(&file)?));
    if actual != *digest {
      return Err(
        format!("{dir}/{name}: differs from the reviewed stand-in; review the change and pin its SHA-256 {actual}")
          .into(),
      );
    }
  }
  Ok(path)
}

fn stub_dir(root: &Path) -> Result<PathBuf, Box<dyn std::error::Error>> {
  reviewed_stubs(root, STUB_DIR, STUBS)
}

/// Run the checkout's own script, so its crates, files and environment are the ones CI and
/// `scripts/check_pr.sh` see, under every failure status and with and without CI. A change the runs
/// cannot see, such as narrowing on another variable, still fails the reviewed digest.
pub(super) fn check() -> Check {
  check_in(Path::new("."))
}

fn check_in(root: &Path) -> Check {
  let stub_dir = stub_dir(root)?;
  let stub_dir_path = stub_dir.as_path();
  let expected = expected_paths(root)?;
  let expected_slice = expected.as_slice();
  let script = root.join(SCRIPT);
  let script_path = script.as_path();
  let reviewed = format!("{:x}", Sha256::digest(fs::read(script_path)?)) == SYN_CHECK_SCRIPT;
  // Every run is judged in RUNS order before the digest, so the diagnostic names what a run saw.
  let outcomes: Vec<Result<Option<String>, String>> = thread::scope(|scope| {
    let handles: Vec<_> = RUNS
      .into_iter()
      .map(|(ci, failed)| {
        scope
          .spawn(move || probe(script_path, stub_dir_path, ci, failed, expected_slice).map_err(|err| err.to_string()))
      })
      .collect();
    handles.into_iter().map(|h| h.join().expect("syn_scan probe thread panicked")).collect()
  });
  for outcome in outcomes {
    if let Some(reason) = outcome.map_err(|err| -> Box<dyn std::error::Error> { err.into() })? {
      return Err(format!("{SCRIPT}: {reason}").into());
    }
  }
  match syn_scan_fault(true, true, true, true, true, reviewed) {
    | None => Ok(()),
    | Some(_) => Err(format!("{SCRIPT}: {DIGEST}").into()),
  }
}

#[cfg(test)]
#[path = "syn_scan_test.rs"]
pub(super) mod tests;
