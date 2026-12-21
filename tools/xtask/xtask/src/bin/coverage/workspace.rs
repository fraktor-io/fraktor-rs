// SPDX-License-Identifier: Apache-2.0
#[cfg(test)]
#[path = "workspace_test.rs"]
mod tests;

use std::{
  cmp::Reverse,
  collections::{BTreeMap, BTreeSet},
  env,
  ffi::{OsStr, OsString},
  fs,
  io::{self, Write},
  iter,
  path::Component,
  process::Command,
  str,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::Value;

use super::{checked, collect, log, summary, Path, PathBuf, Result};

const RUNNER_ENV: &str = "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER";
/// Bodiless traits and derives get no coverage mappings, so `llvm-cov`
/// rejects this crate's test binary. Its source is outside the report anyway.
const UNMAPPED: &str = "fraktor-remote-port";
pub(super) const OMITTED_CRATES: [(&str, &str); 2] = [
  ("fraktor-examples", "example binaries and demonstration sources, excluded from production line coverage"),
  (UNMAPPED, "bodiless traits and derived types emit no LLVM coverage mappings (`--exclude fraktor-remote-port`)"),
];
const TEST: [&str; 6] = ["test", "--locked", "--workspace", "--exclude", UNMAPPED, "--tests"];

pub(super) fn compile(rustc: &OsStr, args: impl Iterator<Item = OsString>) -> Result<()> {
  let status = Command::new(rustc)
    .args(args)
    .args(["-C", "instrument-coverage", "--cfg", "coverage", "-C", "link-arg=-Wl,--build-id=sha1"])
    .status()?;
  if !status.success() {
    return Err("instrumented compilation failed".into());
  }
  Ok(())
}

fn parse_test_result(stdout: &str) -> Option<usize> {
  let line = stdout.lines().rev().find(|s| s.starts_with("test result: "))?;
  let rest = line.strip_prefix("test result: ok. ")?;
  let (passed, tail) = rest.split_once(" passed; 0 failed;")?;
  if !tail.contains("; 0 filtered out;") {
    return None;
  }
  passed.parse::<usize>().ok()
}

pub(super) fn launch(mut args: impl Iterator<Item = OsString>) -> Result<()> {
  let binary = PathBuf::from(args.next().ok_or("missing runner binary")?).canonicalize()?;
  let root = PathBuf::from(env::var_os("COVERAGE_RAW").ok_or("missing profile root")?);
  let dir = root.join(format!("{}-{}", std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()));
  fs::create_dir(&dir)?;
  fs::write(dir.join("owner"), binary.to_str().ok_or("non UTF-8 executable")?)?;
  eprintln!("coverage-binary={}", binary.display());
  let output = Command::new(&binary)
    .args(args)
    .env_remove(RUNNER_ENV)
    .env("LLVM_PROFILE_FILE", dir.join("%b-%p-%m.profraw"))
    .output()?;
  io::stdout().write_all(&output.stdout)?;
  io::stdout().flush()?;
  io::stderr().write_all(&output.stderr)?;
  if !output.status.success() {
    return Err(format!("test process {}", output.status).into());
  }
  if let Some(passed) = parse_test_result(&String::from_utf8_lossy(&output.stdout)) {
    fs::write(dir.join("passed"), passed.to_string())?;
  }
  fs::write(dir.join("completed"), "")?;
  Ok(())
}

fn plan(events: &str, metadata: &Value) -> Result<BTreeSet<PathBuf>> {
  let mut selected = BTreeSet::new();
  let mut features = BTreeMap::<String, BTreeSet<String>>::new();
  let mut expected = BTreeSet::new();
  let mut success = false;
  for line in events.lines() {
    let event: Value = serde_json::from_str(line)?;
    if event["reason"] == "build-finished" {
      success = event["success"] == true;
    }
    if event["reason"] != "compiler-artifact" {
      continue;
    }
    let id = event["package_id"].to_string();
    features
      .entry(id.clone())
      .or_default()
      .extend(event["features"].as_array().ok_or("missing feature set")?.iter().map(Value::to_string));
    if event["profile"]["test"] == true {
      if let Some(exe) = event["executable"].as_str() {
        selected.insert((id, event["target"]["kind"].to_string(), event["target"]["name"].to_string()));
        expected.insert(Path::new(exe).canonicalize()?);
      }
    }
  }
  if !success || expected.is_empty() {
    return Err("incomplete Cargo build".into());
  }
  for package in metadata["packages"].as_array().ok_or("missing packages")? {
    if package["name"] == UNMAPPED {
      continue;
    }
    let id = package["id"].to_string();
    for target in package["targets"].as_array().ok_or("missing targets")? {
      if target["test"] != true || target["kind"][0] == "custom-build" {
        continue;
      }
      if target["required-features"]
        .as_array()
        .is_some_and(|req| req.iter().any(|v| !features.get(&id).is_some_and(|set| set.contains(&v.to_string()))))
      {
        continue;
      }
      if !selected.contains(&(id.clone(), target["kind"].to_string(), target["name"].to_string())) {
        return Err(format!("missing Cargo target {}", target["name"]).into());
      }
    }
  }
  Ok(expected)
}

fn verify_workspace_results(success: bool, raw: &Path, expected: &BTreeSet<PathBuf>) -> Result<usize> {
  if !success {
    return Err("incomplete workspace test results".into());
  }
  let mut remaining = expected.clone();
  let mut total_passed = 0usize;
  for entry in fs::read_dir(raw)? {
    let dir = entry?.path();
    if !dir.is_dir() {
      continue;
    }
    if !dir.join("completed").is_file() {
      return Err("incomplete workspace test results".into());
    }
    let binary = PathBuf::from(fs::read_to_string(dir.join("owner"))?);
    if !remaining.remove(&binary) {
      return Err("incomplete workspace test results".into());
    }
    let Some(passed) = fs::read_to_string(dir.join("passed")).ok().and_then(|s| s.trim().parse::<usize>().ok()) else {
      return Err("incomplete workspace test results".into());
    };
    total_passed = total_passed.checked_add(passed).ok_or("test count overflow")?;
  }
  if !remaining.is_empty() {
    return Err(format!("unexecuted tests: {remaining:?}").into());
  }
  if total_passed == 0 {
    return Err("incomplete workspace test results".into());
  }
  Ok(total_passed)
}

fn current_commit() -> String {
  if let Ok(sha) = env::var("GITHUB_SHA") {
    if !sha.trim().is_empty() {
      return sha;
    }
  }
  Command::new("git")
    .args(["rev-parse", "HEAD"])
    .output()
    .ok()
    .filter(|out| out.status.success())
    .and_then(|out| String::from_utf8(out.stdout).ok())
    .map(|s| s.trim().to_owned())
    .filter(|s| !s.is_empty())
    .unwrap_or_else(|| "unknown".into())
}

fn run_tests(raw: &Path, target: &Path, metadata: &Value) -> Result<summary::RunMeta> {
  let cli = env::current_exe()?;
  let mut cargo = Command::new("cargo");
  cargo
    .args(TEST)
    .env("CARGO_TARGET_DIR", target)
    .env("RUSTC_WORKSPACE_WRAPPER", &cli)
    .env("COVERAGE_RAW", raw)
    .env("LLVM_PROFILE_FILE", raw.join("%b-%p-%m.profraw"))
    .env(RUNNER_ENV, format!("{} launch", cli.display()));
  let build_start = Instant::now();
  let build = cargo.args(["--no-run", "--message-format=json-render-diagnostics"]).output()?;
  let build_seconds = build_start.elapsed().as_secs();
  fs::write("diagnostics/binaries.jsonl", &build.stdout)?;
  fs::write("diagnostics/build.log", &build.stderr)?;
  if !build.status.success() {
    return Err("test build failed".into());
  }
  let expected = plan(str::from_utf8(&build.stdout)?, metadata)?;
  let test_start = Instant::now();
  let mut tests = Command::new("cargo");
  tests.envs(cargo.get_envs().filter_map(|(k, v)| v.map(|v| (k, v))));
  let output = tests.args(TEST).output()?;
  let test_seconds = test_start.elapsed().as_secs();
  fs::write("diagnostics/tests.log", &output.stdout)?;
  fs::write("diagnostics/tests.stderr", &output.stderr)?;
  let tests_passed = verify_workspace_results(output.status.success(), raw, &expected)?;
  Ok(summary::RunMeta {
    commit:        current_commit(),
    test_command:  format!("cargo {}", TEST.join(" ")),
    runner_label:  env::var("ImageOS").unwrap_or_else(|_| "ubuntu-24.04".into()),
    runner_os:     env::consts::OS.into(),
    runner_arch:   env::consts::ARCH.into(),
    cpu_count:     std::thread::available_parallelism().ok().map(std::num::NonZeroUsize::get),
    memory_mib:    summary::read_memory_mib(),
    build_seconds: Some(build_seconds),
    test_seconds:  Some(test_seconds),
    test_binaries: Some(expected.len()),
    tests_passed:  Some(tests_passed),
  })
}

pub(super) fn run() -> Result<()> {
  fs::create_dir("diagnostics")?;
  checked(Command::new("rustup").args(["component", "add", "llvm-tools-preview"]))?;
  let sysroot = checked(Command::new("rustc").args(["--print", "sysroot"]))?;
  let tools = Path::new(sysroot.trim()).join("lib/rustlib/x86_64-unknown-linux-gnu/bin");
  let paths = env::var_os("PATH").ok_or("missing PATH")?;
  env::set_var("PATH", env::join_paths(iter::once(tools).chain(env::split_paths(&paths)))?);
  for (tool, arg) in [("rustc", "-vV"), ("llvm-profdata", "--version"), ("llvm-cov", "--version")] {
    log(&checked(Command::new(tool).arg(arg))?)?;
  }
  let metadata: Value = serde_json::from_str(&checked(Command::new("cargo").args([
    "metadata",
    "--locked",
    "--no-deps",
    "--format-version=1",
  ]))?)?;
  let root = env::current_dir()?.join("coverage-work");
  fs::create_dir(&root)?;
  let raw = root.join("raw");
  fs::create_dir(&raw)?;
  let meta = run_tests(&raw, &root.join("target"), &metadata)?;
  fs::write("diagnostics/metadata.json", serde_json::to_vec(&metadata)?)?;
  fs::write("diagnostics/run-meta.json", serde_json::to_vec(&meta)?)?;
  collect()
}

fn is_omitted(name: &str) -> bool {
  OMITTED_CRATES.iter().any(|(omitted, _)| *omitted == name)
}

pub(super) fn measured_packages(metadata: &Value) -> Result<Vec<(String, PathBuf)>> {
  let packages = metadata["packages"].as_array().ok_or("missing packages")?;
  let mut roots = Vec::with_capacity(packages.len());
  for package in packages {
    let name = package["name"].as_str().ok_or("missing name")?;
    if is_omitted(name) {
      continue;
    }
    let manifest = package["manifest_path"].as_str().ok_or("manifest")?;
    let src = Path::new(manifest).parent().ok_or("missing parent")?.join("src");
    roots.push((name.to_owned(), src));
  }
  roots.sort_by_key(|a| Reverse(a.1.as_os_str().len()));
  Ok(roots)
}

pub(super) fn is_in_src_root(file: &Path, src: &Path) -> bool {
  file.strip_prefix(src).ok().is_some_and(|relative| {
    let mut components = relative.components();
    components.next().is_some_and(|c| matches!(c, Component::Normal(_)))
      && components.all(|c| matches!(c, Component::Normal(_)))
  })
}

pub(super) fn verify_scope(lines: &super::report::Coverage, metadata: &Value) -> Result<()> {
  let packages = measured_packages(metadata)?;
  for (name, src) in &packages {
    if !lines.iter().any(|(file, rows)| is_in_src_root(Path::new(file), src) && !rows.is_empty()) {
      return Err(format!("no instrumented lines for {name}").into());
    }
  }
  if !lines.keys().all(|file| packages.iter().any(|(_, src)| is_in_src_root(Path::new(file), src))) {
    return Err("coverage outside the workspace inventory".into());
  }
  Ok(())
}
