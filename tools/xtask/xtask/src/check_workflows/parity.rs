// SPDX-License-Identifier: Apache-2.0
//! Local `scripts/check_pr.sh` dry-run recording and CI-to-local parity checks.
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  collections::BTreeSet,
  error::Error,
  fmt::Write as _,
  fs::{self, Permissions},
  path::Path,
  process::Command,
  thread,
};

use serde_json::Value;
use tempfile::tempdir;
use workflows_domain::{LOCAL, LOCAL_SELECTED, SELECTED};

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

fn write_shim(bin: &Path, name: &str, script: &str) -> Check {
  let file = bin.join(name);
  fs::write(&file, script)?;
  #[cfg(unix)]
  fs::set_permissions(file, Permissions::from_mode(0o755))?;
  Ok(())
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

fn local_calls() -> Result<String, Box<dyn Error>> {
  let tmp = tempdir()?;
  let root = tmp.path();
  let scripts = root.join("scripts");
  let bin = root.join("bin");
  let calls = root.join("calls");
  fs::create_dir(&scripts)?;
  fs::create_dir(&bin)?;
  fs::create_dir(&calls)?;
  fs::create_dir_all(root.join("crates/actor/bundle"))?;
  fs::copy("scripts/check_pr.sh", scripts.join("check_pr.sh"))?;
  fs::copy("scripts/syn_check.sh", scripts.join("syn_check.sh"))?;
  for file in
    ["check_fast_gates.sh", "syn_check_at_base.sh", "select_formal_targets.py", "check_cargo_deny_licenses.py"]
  {
    fs::write(scripts.join(file), "")?;
  }
  // Pure POSIX shell shims avoid spawning the xtask binary ~100 times per dry run (#2134).
  // Each invocation writes to its own per-PID file so background jobs in check_pr.sh never interleave,
  // and ignores SIGPIPE so pipelines like `rustup ... | grep -qx` under `set -o pipefail` cannot fail.
  write_shim(
    &bin,
    "git",
    "#!/bin/sh\ntrap '' PIPE\nif [ \"${1:-}\" = grep ]; then exit 1; fi\nprintf '0000000000000000000000000000000000000000\\n' 2>/dev/null || true\n",
  )?;
  write_shim(
    &bin,
    "rustup",
    "#!/bin/sh\ntrap '' PIPE\nprintf 'thumbv6m-none-eabi\\nthumbv7em-none-eabihf\\nthumbv8m.main-none-eabihf\\nwasm32-unknown-unknown\\n' 2>/dev/null || true\n",
  )?;
  write_shim(&bin, "jq", "#!/bin/sh\ntrap '' PIPE\nprintf '/bin/sh\\n' 2>/dev/null || true\n")?;
  for noop in ["rustc", "arm-linux-gnueabi-gcc", "qemu-arm"] {
    write_shim(&bin, noop, "#!/bin/sh\nexit 0\n")?;
  }
  write_shim(
    &bin,
    "cargo",
    "#!/bin/sh\ntrap '' PIPE\nif [ \"${1:-}\" = tree ]; then\n  no_default=0\n  for a in \"$@\"; do\n    case \"$a\" in --no-default-features|-i) no_default=1;; esac\n  done\n  [ \"$no_default\" = 0 ] && { printf 'fraktor-actor-adaptor-std\\n' 2>/dev/null || true; }\nfi\nprintf '%s\\0' 'cargo' \"${RUSTFLAGS:-}\" \"$#\" \"$@\" > \"$WORKFLOW_CALLS/$$\"\n",
  )?;
  let selected = LOCAL_SELECTED.join(" ");
  write_shim(
    &bin,
    "python3",
    &format!(
      "#!/bin/sh\ntrap '' PIPE\ncase \"${{1:-}}\" in\n  *select_check_pr_jobs.py) printf '{selected}\\n' 2>/dev/null || true;;\n  *check_workflows_check_pr.py) exit 1;;\nesac\nprintf '%s\\0' 'python3' \"${{RUSTFLAGS:-}}\" \"$#\" \"$@\" > \"$WORKFLOW_CALLS/$$\"\n"
    ),
  )?;
  let output = Command::new("bash")
    .args(["scripts/check_pr.sh", "--all"])
    .current_dir(root)
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
    .env("HOME", root)
    .env("CI", "true")
    .env("WORKFLOW_CALLS", &calls)
    .output()?;
  if !output.status.success() {
    return Err(format!("check_pr dry run failed: {}", String::from_utf8_lossy(&output.stderr)).into());
  }
  decode_recorded_calls(&calls)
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
  let (selected, local) = thread::scope(|scope| {
    let selected =
      scope.spawn(|| Command::new("python3").args(["scripts/select_check_pr_jobs.py", "--scope", "all"]).output());
    let local = local_calls();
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
  for name in LOCAL.iter().chain(SELECTED).chain(["check-tests", "check-lints", "check-tools"].iter()) {
    let job = &ci["jobs"][*name];
    for step in job["steps"].as_array().into_iter().flatten() {
      let Some(run) = step["run"].as_str() else { continue };
      // Only the exact B2 steps already matched against the reviewed contract are CI-only.
      const CI_ONLY_XTASK_SUBCOMMANDS: &[&str] =
        &["install-nextest", "check-inventory", "check-run", "check-workflows", "check-verify"];
      if matches!(*name, "check-tests" | "check-lints" | "check-tools" | "check" | "kernel-no-std")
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
