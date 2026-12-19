// SPDX-License-Identifier: Apache-2.0
//! Runs `scripts/quint-check-specs.sh` (typecheck, `quint test` and a short `quint run`) on the
//! `crates/*/specs/*.qnt` files a pull request adds or modifies (Refs #1352). Every spec is checked
//! in the hourly run on main; a pull request that changes no spec runs nothing.
//!
//! Usage: `quint-pr-specs --base <rev>`, from the repository root. The change is
//! `git diff <rev> HEAD`. Exits with the script's status, 0 when no spec changed, 1 when the diff
//! cannot be read, and 2 on a usage error.

use std::{
  env,
  path::Path,
  process::{Command, ExitCode},
};

use quint_pr_specs_domain::{verdict, Change, Verdict};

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
  let mut specs = Vec::new();
  for path in &paths {
    match verdict(Change { crate_spec: crate_spec(path), present: Path::new(path).is_file() }) {
      | Verdict::Check => specs.push(path.as_str()),
      | Verdict::Deleted => println!("quint-pr-specs: {path} is deleted"),
      | Verdict::Outside => {},
    }
  }
  if specs.is_empty() {
    println!("quint-pr-specs: the pull request changes no crates/*/specs/*.qnt; the hourly run on main checks every spec");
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

/// `crates/<crate>/specs/<name>.qnt`, the files `crates/*/specs/*.qnt` matches: `*` matches no
/// `/` and no leading `.`.
fn crate_spec(path: &str) -> bool {
  let segments: Vec<&str> = path.split('/').collect();
  match segments.as_slice() {
    | ["crates", krate, "specs", name] => {
      !krate.is_empty() && !krate.starts_with('.') && !name.starts_with('.') && name.ends_with(".qnt")
    },
    | _ => false,
  }
}
