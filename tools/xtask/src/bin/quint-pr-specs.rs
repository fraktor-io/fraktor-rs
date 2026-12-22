// SPDX-License-Identifier: Apache-2.0
//! Runs `scripts/quint-check-specs.sh` (typecheck, `quint test` and a short `quint run`) on the
//! workspace crate `specs/*.qnt` files a pull request adds or modifies (Refs #1352, #2184). Every
//! spec is checked in the hourly run on main; a pull request that changes no spec runs nothing.
//!
//! Usage: `quint-pr-specs --base <rev>`, from the repository root. The change is
//! `git diff <rev> HEAD`. Exits with the script's status, 0 when no spec changed, 1 when the diff
//! or workspace crate metadata cannot be read, and 2 on a usage error.

use std::{
  env,
  path::Path,
  process::{Command, ExitCode, Stdio},
};

use quint_pr_specs_domain::{verdict, Change, Verdict};
use workflow_verify::workspace_crates::{find_crate_for_path, load_product_crates, WorkspaceCrate};

fn main() -> ExitCode {
  let args: Vec<String> = env::args().skip(1).collect();
  let [flag, base] = args.as_slice() else {
    eprintln!("quint-pr-specs: usage: quint-pr-specs --base <rev>");
    return ExitCode::from(2);
  };
  if flag != "--base" {
    eprintln!("quint-pr-specs: usage: quint-pr-specs --base <rev>");
    return ExitCode::from(2);
  }
  let paths = match changed(base) {
    | Ok(paths) => paths,
    | Err(reason) => {
      eprintln!("quint-pr-specs: {reason}");
      return ExitCode::from(1);
    },
  };
  let crates = match load_product_crates(Path::new(".")) {
    | Ok(crates) => crates,
    | Err(reason) => {
      eprintln!("quint-pr-specs: {reason}");
      return ExitCode::from(1);
    },
  };
  let mut specs = Vec::new();
  for path in &paths {
    let present = Path::new(path).is_file();
    let is_spec = crate_spec(base, path, present, &crates);
    match verdict(Change { crate_spec: is_spec, present }) {
      | Verdict::Check => specs.push(path.as_str()),
      | Verdict::Deleted => println!("quint-pr-specs: {path} is deleted"),
      | Verdict::Outside => {},
    }
  }
  if specs.is_empty() {
    println!("quint-pr-specs: the pull request changes no crate specs/*.qnt; the hourly run on main checks every spec");
    return ExitCode::SUCCESS;
  }
  println!("quint-pr-specs: checking {}", specs.join(" "));
  match Command::new("bash").arg("scripts/quint-check-specs.sh").args(&specs).status() {
    | Ok(status) if status.success() => ExitCode::SUCCESS,
    | Ok(status) => {
      eprintln!("quint-pr-specs: scripts/quint-check-specs.sh failed: {status}");
      ExitCode::from(1)
    },
    | Err(err) => {
      eprintln!("quint-pr-specs: cannot run scripts/quint-check-specs.sh: {err}");
      ExitCode::from(1)
    },
  }
}

/// The paths `git diff <base> HEAD` names, renames split into a deletion and an addition.
fn changed(base: &str) -> Result<Vec<String>, String> {
  let output = Command::new("git")
    .args(["diff", "-z", "--name-only", "--no-renames", base, "HEAD", "--"])
    .output()
    .map_err(|err| format!("cannot run git diff: {err}"))?;
  if !output.status.success() {
    return Err(format!(
      "cannot diff {base} against HEAD: {}",
      String::from_utf8_lossy(&output.stderr).trim()
    ));
  }
  let text = String::from_utf8(output.stdout).map_err(|_| "git diff printed a non-UTF-8 path".to_string())?;
  Ok(text.split('\0').filter(|path| !path.is_empty()).map(str::to_string).collect())
}

fn is_direct_spec(rest: &str) -> bool {
  let Some(name) = rest.strip_prefix("specs/") else {
    return false;
  };
  !name.is_empty() && !name.contains('/') && !name.starts_with('.') && name.ends_with(".qnt")
}

/// Whether `path` is `<crate>/specs/<name>.qnt` for a workspace crate under `crates/`.
/// When `present` is false and the crate moved or was removed since `base` (e.g. a flat-to-grouped
/// layout migration PR), checks whether `base` had `<crate_dir>/Cargo.toml`.
fn crate_spec(base: &str, path: &str, present: bool, crates: &[WorkspaceCrate]) -> bool {
  if let Some((_, rest)) = find_crate_for_path(crates, path) {
    if is_direct_spec(rest) {
      return true;
    }
  }
  if present || !path.starts_with("crates/") {
    return false;
  }
  let Some((crate_dir, name)) = path.rsplit_once("/specs/") else {
    return false;
  };
  if !crate_dir.starts_with("crates/")
    || name.is_empty()
    || name.contains('/')
    || name.starts_with('.')
    || !name.ends_with(".qnt")
  {
    return false;
  }
  Command::new("git")
    .args(["cat-file", "-e", &format!("{base}:{crate_dir}/Cargo.toml")])
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .status()
    .is_ok_and(|status| status.success())
}
