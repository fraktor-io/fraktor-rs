// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::BTreeSet,
  env,
  error::Error,
  fmt::Write as _,
  fs::{self, File, OpenOptions},
  io::{BufRead, BufReader, Read, Write as _},
  path::{Path, PathBuf},
  process::{Command, Stdio},
  sync::{Arc, Mutex},
  thread,
};

use serde_json::Value;
use workflows_domain::cargo_mutants::{fault, Fault, Findings};

type Check = Result<(), Box<dyn Error>>;

fn env_value(name: &str) -> Result<String, Box<dyn Error>> {
  env::var(name).map_err(|error| format!("{name}: {error}").into())
}

fn optional_env(name: &str) -> Result<Option<String>, Box<dyn Error>> {
  match env::var(name) {
    | Ok(value) => Ok((!value.trim().is_empty()).then(|| value.trim().to_owned())),
    | Err(env::VarError::NotPresent) => Ok(None),
    | Err(error) => Err(format!("{name}: {error}").into()),
  }
}

fn mbt() -> Result<bool, Box<dyn Error>> {
  match env::var("CARGO_MUTANTS_MBT") {
    | Err(env::VarError::NotPresent) => Ok(false),
    | Ok(value) if value.is_empty() || value == "false" => Ok(false),
    | Ok(value) if value == "true" => Ok(true),
    | Ok(value) => Err(format!("CARGO_MUTANTS_MBT must be true or false, got {value:?}").into()),
    | Err(error) => Err(format!("CARGO_MUTANTS_MBT: {error}").into()),
  }
}

fn files() -> Result<Vec<String>, Box<dyn Error>> {
  let Some(raw) = optional_env("CARGO_MUTANTS_FILES")? else { return Ok(Vec::new()) };
  let files: Vec<_> = raw.split(',').map(str::trim).map(str::to_owned).collect();
  if files.iter().any(String::is_empty) {
    return Err("CARGO_MUTANTS_FILES contains an empty glob".into());
  }
  Ok(files)
}

fn shard_spec(raw: &str) -> Result<(u64, u64), Box<dyn Error>> {
  let (index, count) = raw.split_once('/').ok_or_else(|| format!("CARGO_MUTANTS_SHARD must be i/N, got {raw:?}"))?;
  let parse = |label: &str, value: &str| -> Result<u64, Box<dyn Error>> {
    value.parse::<u64>().map_err(|_| format!("CARGO_MUTANTS_SHARD {label} must be a number, got {value:?}").into())
  };
  let index = parse("index", index)?;
  let count = parse("count", count)?;
  if count == 0 || index >= count {
    return Err(format!("invalid shard {raw:?}: require 0 <= index < count").into());
  }
  Ok((index, count))
}

fn with_node_on_path(command: &mut Command) -> Result<(), Box<dyn Error>> {
  let node = env::current_dir()?.join("node_modules").join(".bin");
  let path = env::var_os("PATH").unwrap_or_default();
  command.env("PATH", env::join_paths(std::iter::once(node).chain(env::split_paths(&path)))?);
  Ok(())
}

fn capture(command: &mut Command) -> Result<String, Box<dyn Error>> {
  let output = command.output()?;
  if !output.status.success() {
    return Err(format!("command {command:?} failed: {}", output.status).into());
  }
  Ok(String::from_utf8_lossy(&output.stdout).trim_end().to_owned())
}

fn write_environment(
  output: &Path,
  index: u64,
  count: u64,
  mbt: bool,
  files: &[String],
  test_filter: Option<&str>,
) -> Result<(), Box<dyn Error>> {
  let mut text = String::new();
  text.push_str(&capture(Command::new("git").args(["rev-parse", "HEAD"]))?);
  text.push('\n');
  text.push_str(&capture(Command::new("rustc").arg("-vV"))?);
  text.push('\n');
  text.push_str(&capture(Command::new("cargo").arg("-V"))?);
  text.push('\n');
  text.push_str(&capture(Command::new("cargo").args(["mutants", "--version"]))?);
  text.push('\n');
  writeln!(text, "shard={index}/{count}")?;
  writeln!(text, "mbt={mbt}")?;
  for file in files {
    writeln!(text, "file={file}")?;
  }
  if let Some(filter) = test_filter {
    writeln!(text, "test_filter={filter}")?;
  }
  fs::write(output.join("environment.txt"), text)?;
  fs::write(output.join("shard.txt"), format!("{index}/{count}\n"))?;
  Ok(())
}

fn pump(reader: impl Read, stderr: bool, console: Arc<Mutex<File>>) -> std::io::Result<()> {
  let mut reader = BufReader::new(reader);
  let mut line = Vec::new();
  loop {
    line.clear();
    let read = reader.read_until(b'\n', &mut line)?;
    if read == 0 {
      return Ok(());
    }
    let text = String::from_utf8_lossy(&line);
    if stderr {
      eprint!("{text}");
    } else {
      print!("{text}");
    }
    console.lock().map_err(|_| std::io::Error::other("console lock poisoned"))?.write_all(&line)?;
  }
}

fn shard() -> Check {
  let (index, count) = shard_spec(&env_value("CARGO_MUTANTS_SHARD")?)?;
  let output = PathBuf::from(env_value("CARGO_MUTANTS_OUTPUT")?);
  fs::create_dir_all(&output)?;
  let mbt = mbt()?;
  let files = files()?;
  let test_filter = optional_env("CARGO_MUTANTS_TEST_FILTER")?;
  write_environment(&output, index, count, mbt, &files, test_filter.as_deref())?;
  let mut command = Command::new("cargo");
  command.args([
    "mutants",
    "--in-place",
    "--caught",
    "--unviable",
    "--colors",
    "never",
    "--timeout",
    "75",
    "--build-timeout",
    "480",
    "--cargo-arg=--locked",
    "--cargo-arg=--lib",
    "--dir",
    "tools/kernel-source-tests",
    "--no-default-features",
    "--features",
    "test-support,blocking-api",
  ]);
  for file in &files {
    command.arg("--file").arg(file);
  }
  command.arg("--shard").arg(format!("{index}/{count}")).arg("--baseline=skip").arg("--output").arg(&output);
  let mut test_args = Vec::new();
  if let Some(filter) = &test_filter {
    test_args.push(filter.clone());
  }
  if mbt {
    test_args.push("--".into());
    test_args.push("--include-ignored".into());
    with_node_on_path(&mut command)?;
  }
  if !test_args.is_empty() {
    command.arg("--").args(&test_args);
  }
  let mut child = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
  let console = Arc::new(Mutex::new(File::create(output.join("console.txt"))?));
  let stdout = child.stdout.take().ok_or("cargo mutants stdout is not captured")?;
  let stderr = child.stderr.take().ok_or("cargo mutants stderr is not captured")?;
  let stdout_console = Arc::clone(&console);
  let stderr_console = Arc::clone(&console);
  let stdout_thread = thread::spawn(move || pump(stdout, false, stdout_console));
  let stderr_thread = thread::spawn(move || pump(stderr, true, stderr_console));
  let status = child.wait()?;
  stdout_thread.join().map_err(|_| "cargo mutants stdout thread panicked")??;
  stderr_thread.join().map_err(|_| "cargo mutants stderr thread panicked")??;
  let code = status.code().unwrap_or(-1);
  let clean = Command::new("git")
    .args(["diff", "--exit-code", "--", "crates", "Cargo.lock", "tools/kernel-source-tests"])
    .status()?;
  let clean = clean.success();
  let recorded = if code == 0 && clean {
    0
  } else if clean && matches!(code, 2 | 3) {
    code
  } else {
    1
  };
  fs::write(output.join("exit-code.txt"), format!("{recorded}\n"))?;
  if !clean {
    return Err("cargo mutants left changes in the checkout".into());
  }
  if !status.success() {
    return Err(format!("cargo mutants exited with {status}").into());
  }
  Ok(())
}

fn baseline() -> Check {
  let mbt = mbt()?;
  let test_filter = optional_env("CARGO_MUTANTS_TEST_FILTER")?;
  let mut command = Command::new("cargo");
  command.args([
    "test",
    "--locked",
    "--manifest-path",
    "tools/kernel-source-tests/Cargo.toml",
    "--lib",
    "--no-default-features",
    "--features",
    "test-support,blocking-api",
  ]);
  if let Some(filter) = &test_filter {
    command.arg(filter);
  }
  if mbt {
    command.args(["--", "--include-ignored"]);
    with_node_on_path(&mut command)?;
  }
  let status = command.status()?;
  if !status.success() {
    return Err(format!("baseline tests failed: {status}").into());
  }
  Ok(())
}

struct Report {
  index:    u64,
  shards:   u64,
  total:    u64,
  caught:   u64,
  missed:   u64,
  timeout:  u64,
  unviable: u64,
}

fn count(value: &Value, key: &str) -> Result<u64, String> {
  value.get(key).and_then(Value::as_u64).ok_or_else(|| format!("outcomes.json lacks an unsigned integer {key}"))
}

fn read_shard(dir: &Path) -> Result<Report, String> {
  let shard = fs::read_to_string(dir.join("shard.txt")).map_err(|error| format!("shard.txt: {error}"))?;
  let (index, shard_count) =
    shard.trim().split_once('/').ok_or_else(|| format!("shard.txt is not i/N: {:?}", shard.trim()))?;
  let index = index.parse::<u64>().map_err(|_| "shard index is not a number".to_owned())?;
  let shards = shard_count.parse::<u64>().map_err(|_| "shard count is not a number".to_owned())?;
  let exit = fs::read_to_string(dir.join("exit-code.txt")).map_err(|error| format!("exit-code.txt: {error}"))?;
  let code = exit.trim().parse::<i32>().map_err(|_| "exit-code.txt is not a number".to_owned())?;
  if !matches!(code, 0 | 2 | 3) {
    return Err(format!("cargo mutants exited with {code}"));
  }
  let outcomes = dir.join("mutants.out/outcomes.json");
  let raw = match fs::read_to_string(&outcomes) {
    | Ok(raw) => raw,
    | Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
      let listed = fs::read_to_string(dir.join("mutants.out/mutants.json"))
        .map_err(|error| format!("mutants.out/mutants.json: {error}"))?;
      let listed: Value = serde_json::from_str(&listed).map_err(|error| format!("mutants.json: {error}"))?;
      if code == 0 && listed.as_array().is_some_and(Vec::is_empty) {
        return Ok(Report { index, shards, total: 0, caught: 0, missed: 0, timeout: 0, unviable: 0 });
      }
      return Err("outcomes.json is missing".into());
    },
    | Err(error) => return Err(format!("mutants.out/outcomes.json: {error}")),
  };
  let value: Value = serde_json::from_str(&raw).map_err(|error| format!("outcomes.json: {error}"))?;
  if !value.get("outcomes").is_some_and(Value::is_array) {
    return Err("outcomes.json lacks an outcomes array".into());
  }
  Ok(Report {
    index,
    shards,
    total: count(&value, "total_mutants")?,
    caught: count(&value, "caught")?,
    missed: count(&value, "missed")?,
    timeout: count(&value, "timeout")?,
    unviable: count(&value, "unviable")?,
  })
}

fn fault_name(fault: Fault) -> &'static str {
  match fault {
    | Fault::BaselineFailed => "baseline failed",
    | Fault::ShardFailed => "a shard failed",
    | Fault::MissingShard => "a shard artifact is missing",
    | Fault::UnexpectedShard => "unexpected shard count",
    | Fault::NoMutants => "no mutants were tested",
    | Fault::Unaccounted => "mutant outcomes do not add up",
    | Fault::Timeout => "one or more mutants timed out",
    | Fault::Missed => "one or more mutants were missed",
  }
}

fn aggregate() -> Check {
  let expected = env_value("CARGO_MUTANTS_SHARDS")?
    .parse::<u64>()
    .map_err(|_| "CARGO_MUTANTS_SHARDS must be a number")?;
  if expected == 0 {
    return Err("CARGO_MUTANTS_SHARDS must be at least 1".into());
  }
  let baseline_ok = env::var("CARGO_MUTANTS_BASELINE_RESULT").map(|value| value == "success").unwrap_or(false);
  let root = PathBuf::from(env_value("CARGO_MUTANTS_SHARDS_DIR")?);
  let mut reports = Vec::new();
  let mut seen = BTreeSet::new();
  let mut failed_shards = 0_u64;
  let mut unexpected_shard = false;
  if root.is_dir() {
    for entry in fs::read_dir(&root)? {
      let entry = entry?;
      let path = entry.path();
      let name = entry.file_name().to_string_lossy().into_owned();
      if !path.is_dir() || !name.starts_with("cargo-mutants-shard-") {
        continue;
      }
      match read_shard(&path) {
        | Ok(report) if report.shards == expected && report.index < expected && seen.insert(report.index) => {
          reports.push(report);
        },
        | Ok(_) => unexpected_shard = true,
        | Err(_) => failed_shards += 1,
      }
    }
  }
  reports.sort_by_key(|report| report.index);
  let mut total = 0_u64;
  let mut caught = 0_u64;
  let mut missed = 0_u64;
  let mut timeout = 0_u64;
  let mut unviable = 0_u64;
  let mut summary_text =
    String::from("shard | total | caught | missed | timeout | unviable\n--- | ---: | ---: | ---: | ---: | ---:\n");
  for report in &reports {
    total = total.saturating_add(report.total);
    caught = caught.saturating_add(report.caught);
    missed = missed.saturating_add(report.missed);
    timeout = timeout.saturating_add(report.timeout);
    unviable = unviable.saturating_add(report.unviable);
    writeln!(
      summary_text,
      "{} | {} | {} | {} | {} | {}",
      report.index, report.total, report.caught, report.missed, report.timeout, report.unviable
    )?;
  }
  writeln!(summary_text, "all | {total} | {caught} | {missed} | {timeout} | {unviable}\n")?;
  println!("{summary_text}");
  if let Ok(path) = env::var("GITHUB_STEP_SUMMARY") {
    if !path.is_empty() {
      OpenOptions::new().create(true).append(true).open(path)?.write_all(summary_text.as_bytes())?;
    }
  }
  let reported = reports.len() as u64;
  let accounted = caught.saturating_add(missed).saturating_add(timeout).saturating_add(unviable);
  let findings = Findings {
    baseline_ok,
    shard_failed: failed_shards > 0,
    shard_missing: reported < expected,
    shard_unexpected: unexpected_shard || reported > expected,
    no_mutants: total == 0,
    unaccounted: accounted != total,
    timeout: timeout > 0,
    missed: missed > 0,
  };
  match fault(findings) {
    | None => Ok(()),
    | Some(fault) => Err(format!("cargo-mutants aggregate: {}", fault_name(fault)).into()),
  }
}

pub(crate) fn execute(args: &[String]) -> Check {
  match args {
    | [mode] if mode == "baseline" => baseline(),
    | [mode] if mode == "shard" => shard(),
    | [mode] if mode == "aggregate" => aggregate(),
    | _ => Err("expected cargo-mutants <baseline|shard|aggregate>".into()),
  }
}
