// SPDX-License-Identifier: Apache-2.0
//! Local `scripts/check_pr.sh` dry-run recording and CI-to-local parity checks.
use std::{collections::BTreeSet, error::Error, fmt::Write as _, fs, path::Path, process::Command, thread};

use serde_json::Value;
use tempfile::tempdir;
use workflows_domain::{LOCAL, LOCAL_SELECTED, SELECTED};

use super::{syn_scan::reviewed_stubs, Check};
use crate::tool_replays::{CI_LINE, WHOLE_LINE};

const STUB_DIR: &str = "tools/xtask/xtask/check-pr-stubs";
/// SHA-256 of each reviewed stand-in for a tool `scripts/check_pr.sh` calls. They are pure POSIX
/// shell, to avoid spawning the xtask binary ~100 times per dry run (#2134). Each call goes to its
/// own per-PID file so background jobs in check_pr.sh never interleave, and a stand-in does not fail
/// when its reader stops early.
const STUBS: &[(&str, &str)] = &[
  ("arm-linux-gnueabi-gcc", "375dd747dabd066583f5d9dbb5ca5d8c8afdffaca3587e2a672c8548106ff440"),
  ("cargo", "920de0d3f1b687a8f8afcca299bd4519e094f1f75b23bd7252f3c582ccba3170"),
  ("git", "961de25ad13b975351b7832267a382adb9a9381cf4bb133c3faf1dedbee23177"),
  ("jq", "1e6f9c4e6df1e52d7b02827306638f379b0c33fd469e77086d47f06c5fd89164"),
  ("python3", "16d8afd27d1d2cd71ce20cffdd8d3ff89c0641c339ff2fb849949f4c60a6bf7b"),
  ("qemu-arm", "07542fb0f516d2ea0be71490ec2a29ab4b04f687295af4c12d7106ea8aec2327"),
  ("rustc", "4ab13f30ab979c68ff1977a51b049cd05b970f99e1aa75ccf521ea2f8d3bf85f"),
  ("rustup", "c8e698993802f5ab397ec62855578d088a322d050db87425e271aba0b6cf266a"),
];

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

fn decode_recorded_calls(calls_dir: &Path) -> Result<String, Box<dyn Error>> {
  let mut paths: Vec<_> = fs::read_dir(calls_dir)?.collect::<Result<Vec<_>, _>>()?.into_iter().map(|e| e.path()).collect();
  paths.sort();
  let mut out = String::new();
  for path in paths {
    let raw = fs::read(path)?;
    let mut fields = raw.split(|&b| b == 0);
    while let Some(tool_bytes) = fields.next() {
      if tool_bytes.is_empty() {
        break;
      }
      let tool = std::str::from_utf8(tool_bytes)?;
      let rustflags = std::str::from_utf8(fields.next().ok_or("truncated recorded call rustflags")?)?;
      let argc: usize = std::str::from_utf8(fields.next().ok_or("truncated recorded call argc")?)?.parse()?;
      let mut args = Vec::with_capacity(argc);
      for _ in 0..argc {
        let arg = std::str::from_utf8(fields.next().ok_or("truncated recorded call arg")?)?;
        args.push(arg.to_owned());
      }
      let cargo = match tool {
        | "python3" => {
          let first = args.first().map(String::as_str).unwrap_or("");
          writeln!(out, "{first}")?;
          if !first.ends_with("mbt_test_selection.py") {
            continue;
          }
          let Some(i) = args.iter().position(|s| s == "--") else { continue };
          args.get(i + 2..).ok_or("invalid MBT wrapper")?
        },
        | "cargo" => args.as_slice(),
        | _ => continue,
      };
      writeln!(out, "{rustflags}\tcargo {}", normalize(cargo).join(" "))?;
    }
  }
  Ok(out)
}

fn local_calls(checkout: &Path) -> Result<String, Box<dyn Error>> {
  let stubs = reviewed_stubs(checkout, STUB_DIR, STUBS)?;
  let tmp = tempdir()?;
  let root = tmp.path();
  let scripts = root.join("scripts");
  let calls = root.join("calls");
  fs::create_dir(&scripts)?;
  fs::create_dir(&calls)?;
  fs::create_dir_all(root.join("crates/actor/bundle"))?;
  fs::copy(checkout.join("scripts/check_pr.sh"), scripts.join("check_pr.sh"))?;
  fs::copy(checkout.join("scripts/syn_check.sh"), scripts.join("syn_check.sh"))?;
  for file in
    ["check_fast_gates.sh", "syn_check_at_base.sh", "select_formal_targets.py", "check_cargo_deny_licenses.py"]
  {
    fs::write(scripts.join(file), "")?;
  }
  let output = Command::new("bash")
    .args(["scripts/check_pr.sh", "--all"])
    .current_dir(root)
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", stubs.display()))
    .env("HOME", root)
    .env("CI", "true")
    .env("WORKFLOW_CALLS", &calls)
    .env("WORKFLOW_SELECTED", LOCAL_SELECTED.join(" "))
    .output()?;
  if !output.status.success() {
    return Err(format!("check_pr dry run failed: {}", String::from_utf8_lossy(&output.stderr)).into());
  }
  decode_recorded_calls(&calls)
}

fn compare_line(line: &str, flags: &str, log: &str, scripts: bool) -> Check {
  // The local script runs at once what the shards of `check-tools` run together.
  let line = match line.trim() {
    | CI_LINE => WHOLE_LINE,
    | line => line,
  };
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

/// The jobs of ci.yml that `check` aggregates.
const CHECK_JOBS: &[&str] =
  &["check-tests", "check-tests-workspace", "check-loom", "check-lints", "check-lints-build", "check-tools"];

pub(super) fn parity(ci: &Value) -> Check {
  let (selected, local) = thread::scope(|scope| {
    let selected =
      scope.spawn(|| Command::new("python3").args(["scripts/select_check_pr_jobs.py", "--scope", "all"]).output());
    let local = local_calls(Path::new("."));
    (selected.join().expect("select_check_pr_jobs thread panicked"), local)
  });
  let selected = selected?;
  let names = String::from_utf8(selected.stdout)?;
  if !selected.status.success()
    || names.split_whitespace().collect::<BTreeSet<_>>() != LOCAL_SELECTED.iter().copied().collect()
  {
    return Err("local job selector differs from workflow inventory".into());
  }
  let log = local?;
  for name in LOCAL.iter().chain(SELECTED).chain(CHECK_JOBS) {
    let job = &ci["jobs"][*name];
    for step in job["steps"].as_array().into_iter().flatten() {
      let Some(run) = step["run"].as_str() else { continue };
      // Only the exact B2 steps already matched against the reviewed contract are CI-only.
      const CI_ONLY_XTASK_SUBCOMMANDS: &[&str] =
        &["install-nextest", "check-inventory", "check-run", "check-workflows", "check-verify", "tool-replays"];
      if (CHECK_JOBS.contains(name) || matches!(*name, "check" | "kernel-no-std"))
        && ci["jobs"].get("check-tests").is_some()
        && run
          .strip_prefix("cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- ")
          .and_then(|rest| rest.split_whitespace().next())
          .is_some_and(|sub| CI_ONLY_XTASK_SUBCOMMANDS.contains(&sub))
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

#[cfg(test)]
#[path = "parity_test.rs"]
mod tests;
