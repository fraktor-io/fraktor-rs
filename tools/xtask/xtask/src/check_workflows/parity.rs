// SPDX-License-Identifier: Apache-2.0
//! Local `scripts/check_pr.sh` dry-run recording and CI-to-local parity checks.
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  collections::BTreeSet,
  env,
  error::Error,
  fs::{self, OpenOptions, Permissions},
  io::Write,
  process::Command,
};

use serde_json::Value;
use tempfile::tempdir;
use workflows_domain::{LOCAL, SELECTED};

use super::Check;

fn normalize(words: &[String]) -> Vec<String> {
  let mut out = vec![];
  let mut it = words.iter();
  while let Some(word) = it.next() {
    match word.as_str() {
      | "-j" => {
        it.next();
      },
      | "--locked" | "--quiet" => (),
      | value if value.strip_prefix("-j").is_some_and(|s| s.parse::<usize>().is_ok()) => (),
      | _ => out.push(word.clone()),
    }
  }
  out
}

// The isolated copy of check_pr.sh sees only recorders for build tools and script interpreters.
pub(super) fn record(tool: &str, args: &[String]) -> Check {
  let first = args.first().map(String::as_str).unwrap_or("");
  let mut log = OpenOptions::new().append(true).open(env::var("WORKFLOW_CALLS")?)?;
  let mut cargo = args;
  match tool {
    | "git" if first == "grep" => return Err("no suppression comments".into()),
    | "git" => println!("{}", "0".repeat(40)),
    | "rustup" => println!("thumbv7em-none-eabihf\nwasm32-unknown-unknown"),
    | "jq" => println!("/bin/sh"),
    | "python3" => {
      if first.ends_with("select_check_pr_jobs.py") {
        println!("{}", SELECTED.join(" "));
      }
      if first.ends_with("check_workflows_check_pr.py") {
        return Err("not listed".into());
      }
      writeln!(log, "{first}")?;
      if !first.ends_with("mbt_test_selection.py") {
        return Ok(());
      }
      let Some(i) = args.iter().position(|s| s == "--") else { return Ok(()) };
      cargo = args.get(i + 2..).ok_or("invalid MBT wrapper")?;
    },
    | "cargo" => {
      if first == "tree" && !args.iter().any(|s| s == "--no-default-features" || s == "-i") {
        println!("fraktor-actor-adaptor-std");
      }
    },
    | _ => (),
  }
  if matches!(tool, "cargo" | "python3") {
    writeln!(log, "{}\tcargo {}", env::var("RUSTFLAGS").unwrap_or_default(), normalize(cargo).join(" "))?;
  }
  Ok(())
}

fn local_calls() -> Result<String, Box<dyn Error>> {
  let tmp = tempdir()?;
  let root = tmp.path();
  let scripts = root.join("scripts");
  let bin = root.join("bin");
  fs::create_dir(&scripts)?;
  fs::create_dir(&bin)?;
  fs::create_dir_all(root.join("crates/fraktor-actor"))?;
  fs::copy("scripts/check_pr.sh", scripts.join("check_pr.sh"))?;
  fs::copy("scripts/syn_check.sh", scripts.join("syn_check.sh"))?;
  for file in
    ["check_fast_gates.sh", "syn_check_at_base.sh", "select_formal_targets.py", "check_cargo_deny_licenses.py"]
  {
    fs::write(scripts.join(file), "")?;
  }
  for tool in ["git", "cargo", "python3", "jq", "rustup", "rustc", "arm-linux-gnueabi-gcc", "qemu-arm"] {
    let file = bin.join(tool);
    fs::write(&file, format!("#!/bin/sh\nexec \"$XTASK\" check-workflows --record {tool} \"$@\"\n"))?;
    #[cfg(unix)]
    fs::set_permissions(file, Permissions::from_mode(0o755))?;
  }
  let log = root.join("calls");
  fs::write(&log, "")?;
  let output = Command::new("bash")
    .args(["scripts/check_pr.sh", "--all"])
    .current_dir(root)
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
    .env("HOME", root)
    .env("CI", "true")
    .env("XTASK", env::current_exe()?)
    .env("WORKFLOW_CALLS", &log)
    .output()?;
  if !output.status.success() {
    return Err(format!("check_pr dry run failed: {}", String::from_utf8_lossy(&output.stderr)).into());
  }
  Ok(fs::read_to_string(log)?)
}

fn compare_line(line: &str, flags: &str, log: &str, scripts: bool) -> Check {
  let line = line.trim();
  if line.starts_with('#') {
    return Ok(());
  }
  if scripts {
    for (offset, interpreter) in line.match_indices("python3") {
      let rest = &line[offset + interpreter.len()..];
      if !rest.starts_with(char::is_whitespace) {
        continue;
      }
      let token = rest.split_whitespace().next().ok_or("missing script")?;
      let name = token.split([';', '|', '&', ')']).next().ok_or("missing script")?;
      if name.ends_with(".py") && name != "scripts/report_qnt_gaps.py" && !log.lines().any(|s| s == name) {
        return Err(format!("missing local script {name}").into());
      }
    }
  }
  if !line.contains("cargo ") {
    return Ok(());
  }
  let text = line.replace("$(", " ").replace(" 2>&1", " ");
  let words = shlex::split(&text).ok_or_else(|| format!("invalid cargo line {line}"))?;
  for (i, word) in words.iter().enumerate() {
    if word != "cargo" {
      continue;
    }
    let end = words[i..]
      .iter()
      .position(|w| matches!(w.as_str(), "|" | "||" | "&&" | ";" | ")" | ">" | "<"))
      .map_or(words.len(), |n| n + i);
    let mut command = normalize(&words[i..end]).join(" ");
    if command == "cargo fmt --check" {
      command = "cargo fmt --all -- --check".into()
    }
    if command
      == "cargo test --manifest-path scripts/issue-263/irq-model/Cargo.toml --target armv5te-unknown-linux-gnueabi"
    {
      continue;
    }
    let effective = words[..i]
      .iter()
      .rev()
      .take_while(|w| w.contains('='))
      .find_map(|w| w.strip_prefix("RUSTFLAGS="))
      .unwrap_or(flags);
    let expected = format!("{effective}\t{command}");
    if !log.lines().any(|call| matches_call(&expected, call)) {
      return Err(format!("missing local command {expected}").into());
    }
  }
  Ok(())
}

fn matches_call(expected: &str, call: &str) -> bool {
  let Some((flags, cmd)) = expected.split_once('\t') else { return false };
  let Some((actual, args)) = call.split_once('\t') else { return false };
  flags == actual
    && args.split_whitespace().count() == cmd.split_whitespace().count()
    && cmd.split_whitespace().zip(args.split_whitespace()).all(|(a, b)| a == b || a.contains('$'))
}

pub(super) fn parity(ci: &Value) -> Check {
  let selected = Command::new("python3").args(["scripts/select_check_pr_jobs.py", "--scope", "all"]).output()?;
  let names = String::from_utf8(selected.stdout)?;
  if !selected.status.success()
    || names.split_whitespace().collect::<BTreeSet<_>>() != SELECTED.iter().copied().collect()
  {
    return Err("local job selector differs from workflow inventory".into());
  }
  let log = local_calls()?;
  for name in LOCAL.iter().chain(SELECTED).chain(["check-tests", "check-lints", "check-tools"].iter()) {
    let job = &ci["jobs"][*name];
    for step in job["steps"].as_array().into_iter().flatten() {
      let Some(run) = step["run"].as_str() else { continue };
      // Only the exact B2 steps already matched against the reviewed contract are CI-only.
      if matches!(*name, "check-tests" | "check-lints" | "check-tools" | "check")
        && ci["jobs"].get("check-tests").is_some()
        && run.starts_with("cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- ")
      {
        continue;
      }
      let flags = [step, job, ci].iter().find_map(|scope| scope["env"]["RUSTFLAGS"].as_str()).unwrap_or("");
      for line in run.replace("\\\n", " ").lines() {
        compare_line(line, flags, &log, SELECTED.contains(name) || *name == "no-std-reentry")?;
      }
    }
  }
  Ok(())
}
