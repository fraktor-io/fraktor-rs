// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::BTreeSet,
  env,
  error::Error,
  fmt::Write as _,
  fs::{self, File, OpenOptions},
  io::{BufRead, BufReader, Read, Write as _},
  path::{Path, PathBuf},
  process::{Command, ExitStatus, Stdio},
  sync::mpsc,
  thread,
  time::Instant,
};

use serde_json::Value;
use workflows_domain::cargo_mutants::{
  absorb, belongs, budget_fault, coverage, fault, filter_fault, finished, mutant_timeout, shard_verdict, start, BaselineFault, Fault,
  Filter, JobResult, ShardRecord, ShardVerdict, Tally,
};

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

fn filter_kind(filter: Option<&str>) -> Filter {
  match filter {
    | None => Filter::Absent,
    | Some(filter) if filter.starts_with('-') => Filter::Option,
    | Some(_) => Filter::Name,
  }
}

fn mutant_timeout_env() -> Result<u64, Box<dyn Error>> {
  let raw = env_value("CARGO_MUTANTS_TIMEOUT")?;
  match raw.trim().parse::<u64>() {
    | Ok(timeout) if timeout > 0 => Ok(timeout),
    | _ => Err(format!("CARGO_MUTANTS_TIMEOUT must be a positive number of seconds, got {raw:?}").into()),
  }
}

/// Streams the child's output to this process and to `console`, and returns its status and
/// standard output. One thread writes; the readers only send lines to it.
fn run_streamed(command: &mut Command, console: Option<&Path>) -> Result<(ExitStatus, String), Box<dyn Error>> {
  let mut child = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
  let mut console = console.map(File::create).transpose()?;
  let stdout = child.stdout.take().ok_or("stdout is not captured")?;
  let stderr = child.stderr.take().ok_or("stderr is not captured")?;
  let (sender, lines) = mpsc::channel::<(bool, Vec<u8>)>();
  let readers =
    [(false, Box::new(stdout) as Box<dyn Read + Send>), (true, Box::new(stderr))].map(|(stderr, reader)| {
      let sender = sender.clone();
      thread::spawn(move || -> std::io::Result<()> {
        let mut reader = BufReader::new(reader);
        loop {
          let mut line = Vec::new();
          if reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(());
          }
          if sender.send((stderr, line)).is_err() {
            return Ok(());
          }
        }
      })
    });
  drop(sender);
  let mut captured = Vec::new();
  for (stderr, line) in lines {
    if stderr {
      std::io::stderr().write_all(&line)?;
    } else {
      std::io::stdout().write_all(&line)?;
      captured.extend_from_slice(&line);
    }
    if let Some(console) = console.as_mut() {
      console.write_all(&line)?;
    }
  }
  for reader in readers {
    reader.join().map_err(|_| "an output reader panicked")??;
  }
  Ok((child.wait()?, String::from_utf8_lossy(&captured).into_owned()))
}

/// `cargo mutants` over the production sources of fraktor-actor-kernel, narrowed to `files`.
fn mutants_command(files: &[String]) -> Command {
  let mut command = Command::new("cargo");
  command.args([
    "mutants",
    "--dir",
    "tools/kernel-source-tests",
    "--no-default-features",
    "--features",
    "test-support,blocking-api",
  ]);
  for file in files {
    command.arg("--file").arg(file);
  }
  command
}

fn listed_mutants(files: &[String]) -> Result<u64, Box<dyn Error>> {
  let listing = capture(mutants_command(files).args(["--list", "--json"]))?;
  let listed: Value = serde_json::from_str(&listing)?;
  Ok(listed.as_array().ok_or("cargo mutants --list --json is not an array")?.len() as u64)
}

fn write_outputs(pairs: &[(&str, u64)]) -> Check {
  let text: String = pairs.iter().map(|(key, value)| format!("{key}={value}\n")).collect();
  print!("{text}");
  if let Some(path) = env::var_os("GITHUB_OUTPUT").filter(|path| !path.is_empty()) {
    OpenOptions::new().create(true).append(true).open(path)?.write_all(text.as_bytes())?;
  }
  Ok(())
}

fn shard() -> Check {
  let (index, count) = shard_spec(&env_value("CARGO_MUTANTS_SHARD")?)?;
  let output = PathBuf::from(env_value("CARGO_MUTANTS_OUTPUT")?);
  fs::create_dir_all(&output)?;
  let mbt = mbt()?;
  let files = files()?;
  let test_filter = optional_env("CARGO_MUTANTS_TEST_FILTER")?;
  let timeout = mutant_timeout_env()?;
  write_environment(&output, index, count, mbt, &files, test_filter.as_deref())?;
  let mut command = mutants_command(&files);
  command.args([
    "--in-place",
    "--caught",
    "--unviable",
    "--colors",
    "never",
    "--build-timeout",
    "480",
    "--cargo-arg=--locked",
    "--cargo-arg=--lib",
  ]);
  command.arg("--timeout").arg(timeout.to_string());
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
  let (status, _) = run_streamed(&mut command, Some(&output.join("console.txt")))?;
  let code = status.code().and_then(|code| u32::try_from(code).ok());
  let clean = Command::new("git")
    .args(["diff", "--exit-code", "--", "crates", "Cargo.lock", "tools/kernel-source-tests"])
    .status()?
    .success();
  let recorded = match code {
    | Some(code) if clean && finished(code) => code,
    | _ => 1,
  };
  fs::write(output.join("exit-code.txt"), format!("{recorded}\n"))?;
  if !clean {
    return Err("cargo mutants left changes in the checkout".into());
  }
  if recorded == 1 {
    return Err(format!("cargo mutants exited with {status}").into());
  }
  Ok(())
}

fn passed_tests(stdout: &str) -> u64 {
  stdout
    .lines()
    .filter_map(|line| line.strip_prefix("test result: "))
    .filter_map(|result| result.split_once(" passed").map(|(head, _)| head))
    .filter_map(|head| head.rsplit(' ').next()?.parse::<u64>().ok())
    .sum()
}

fn baseline_fault_name(fault: BaselineFault) -> &'static str {
  match fault {
    | BaselineFault::FilterIsOption => "test_filter starts with '-', so Cargo would read it as an option",
    | BaselineFault::UnfilteredMbt => "mbt=true needs a test_filter: every ignored replay takes about ten minutes",
    | BaselineFault::NoTests => "the baseline ran no test, so every mutant would be missed",
    | BaselineFault::NoMutants => "the files select no mutant",
    | BaselineFault::OverBudget => {
      "the largest shard needs more than 330 minutes even if each mutant only reran the baseline tests"
    },
  }
}

fn baseline() -> Check {
  let mbt = mbt()?;
  let test_filter = optional_env("CARGO_MUTANTS_TEST_FILTER")?;
  if let Some(fault) = filter_fault(mbt, filter_kind(test_filter.as_deref())) {
    return Err(format!("cargo-mutants baseline: {}", baseline_fault_name(fault)).into());
  }
  let test = |extra: &[&str]| -> Result<Command, Box<dyn Error>> {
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
    command.args(extra);
    if let Some(filter) = &test_filter {
      command.arg(filter);
    }
    if mbt {
      command.args(["--", "--include-ignored"]);
      with_node_on_path(&mut command)?;
    }
    Ok(command)
  };
  let built = test(&["--no-run"])?.status()?;
  if !built.success() {
    return Err(format!("baseline build failed: {built}").into());
  }
  let started = Instant::now();
  let (status, stdout) = run_streamed(&mut test(&[])?, None)?;
  let elapsed = started.elapsed();
  if !status.success() {
    return Err(format!("baseline tests failed: {status}").into());
  }
  let passed = passed_tests(&stdout);
  let elapsed_secs = elapsed.as_secs() + u64::from(elapsed.subsec_nanos() > 0);
  let mutants = listed_mutants(&files()?)?;
  write_outputs(&[("passed", passed), ("secs", elapsed_secs), ("mutants", mutants)])
}

fn number_env(name: &str) -> Result<u64, Box<dyn Error>> {
  let raw = env_value(name)?;
  raw.trim().parse::<u64>().map_err(|_| format!("{name} must be a whole number, got {raw:?}").into())
}

/// `FRAKTOR_TEST_TIME_FACTOR` as `dilated` reads it, rounded up to whole seconds: unset, invalid
/// or below 1 counts as 1.
fn time_factor() -> u64 {
  env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 1.0)
    .map_or(1, |factor| factor.ceil().min(1_000.0) as u64)
}

fn plan_step() -> Check {
  let passed = number_env("CARGO_MUTANTS_BASELINE_PASSED")?;
  let secs = number_env("CARGO_MUTANTS_BASELINE_SECS")?;
  let mutants = number_env("CARGO_MUTANTS_MUTANTS")?;
  let shards = number_env("CARGO_MUTANTS_SHARDS")?;
  let planned = mutant_timeout(passed, secs, mbt()?, time_factor())
    .and_then(|timeout| budget_fault(secs, mutants, shards).map_or(Ok(timeout), Err));
  let timeout = planned.map_err(|fault| format!("cargo-mutants plan: {}", baseline_fault_name(fault)))?;
  write_outputs(&[("timeout", timeout)])
}

fn count(value: &Value, key: &str) -> Result<u64, String> {
  value.get(key).and_then(Value::as_u64).ok_or_else(|| format!("outcomes.json lacks an unsigned integer {key}"))
}

fn read_json(path: &Path) -> Result<Option<Value>, String> {
  match fs::read_to_string(path) {
    | Ok(raw) => serde_json::from_str(&raw).map(Some).map_err(|error| format!("{}: {error}", path.display())),
    | Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
    | Err(error) => Err(format!("{}: {error}", path.display())),
  }
}

fn read_tally(value: &Value) -> Result<Tally, String> {
  let outcomes = value.get("outcomes").and_then(Value::as_array).ok_or("outcomes.json lacks an outcomes array")?;
  let entries = outcomes.iter().filter(|outcome| outcome["scenario"].get("Mutant").is_some()).count() as u64;
  Ok(Tally {
    entries,
    total: count(value, "total_mutants")?,
    caught: count(value, "caught")?,
    missed: count(value, "missed")?,
    timeout: count(value, "timeout")?,
    unviable: count(value, "unviable")?,
  })
}

fn read_shard(dir: &Path) -> Result<(u64, u64, ShardRecord), String> {
  let shard = fs::read_to_string(dir.join("shard.txt")).map_err(|error| format!("shard.txt: {error}"))?;
  let (index, shard_count) =
    shard.trim().split_once('/').ok_or_else(|| format!("shard.txt is not i/N: {:?}", shard.trim()))?;
  let index = index.parse::<u64>().map_err(|_| "shard index is not a number".to_owned())?;
  let shards = shard_count.parse::<u64>().map_err(|_| "shard count is not a number".to_owned())?;
  let exit = fs::read_to_string(dir.join("exit-code.txt")).map_err(|error| format!("exit-code.txt: {error}"))?;
  let exit = exit.trim().parse::<u32>().map_err(|_| "exit-code.txt is not a number".to_owned())?;
  if !finished(exit) {
    return Ok((index, shards, ShardRecord { exit, listed: 0, tally: None }));
  }
  let listed = read_json(&dir.join("mutants.out/mutants.json"))?
    .ok_or("mutants.out/mutants.json is missing")?
    .as_array()
    .ok_or("mutants.json is not an array")?
    .len() as u64;
  let tally = read_json(&dir.join("mutants.out/outcomes.json"))?.as_ref().map(read_tally).transpose()?;
  Ok((index, shards, ShardRecord { exit, listed, tally }))
}

fn job_result(name: &str) -> Result<JobResult, Box<dyn Error>> {
  match env::var(name).as_deref() {
    | Ok("success") => Ok(JobResult::Success),
    | Ok("failure") => Ok(JobResult::Failure),
    | Ok("cancelled") => Ok(JobResult::Cancelled),
    | Ok("skipped") => Ok(JobResult::Skipped),
    | Ok(other) => Err(format!("{name} must be a job result, got {other:?}").into()),
    | Err(error) => Err(format!("{name}: {error}").into()),
  }
}

fn fault_name(fault: Fault) -> &'static str {
  match fault {
    | Fault::BaselineFailed => "baseline failed",
    | Fault::ShardJobFailed => "a shard job did not succeed",
    | Fault::ShardFailed => "a shard failed",
    | Fault::MissingShard => "a shard artifact is missing",
    | Fault::UnexpectedShard => "unexpected shard count",
    | Fault::Unaccounted => "mutant outcomes do not add up",
    | Fault::ExitMismatch => "a shard's exit code disagrees with its outcomes",
    | Fault::NoMutants => "no mutants were tested",
    | Fault::Timeout => "one or more mutants timed out",
    | Fault::Missed => "one or more mutants were missed",
  }
}

fn verdict_name(verdict: ShardVerdict) -> &'static str {
  match verdict {
    | ShardVerdict::Failed => "failed",
    | ShardVerdict::Unaccounted => "unaccounted",
    | ShardVerdict::ExitMismatch => "exit mismatch",
    | ShardVerdict::Empty => "empty",
    | ShardVerdict::Tested { timeout: true, .. } => "timeout",
    | ShardVerdict::Tested { missed: true, .. } => "missed",
    | ShardVerdict::Tested { .. } => "clean",
  }
}

fn aggregate() -> Check {
  let expected =
    env_value("CARGO_MUTANTS_SHARDS")?.parse::<u64>().map_err(|_| "CARGO_MUTANTS_SHARDS must be a number")?;
  if expected == 0 {
    return Err("CARGO_MUTANTS_SHARDS must be at least 1".into());
  }
  let mut findings = start(job_result("CARGO_MUTANTS_BASELINE_RESULT")?, job_result("CARGO_MUTANTS_SHARDS_RESULT")?);
  let root = PathBuf::from(env_value("CARGO_MUTANTS_SHARDS_DIR")?);
  let mut rows = Vec::new();
  let mut seen = BTreeSet::new();
  let mut stray = false;
  if root.is_dir() {
    for entry in fs::read_dir(&root)? {
      let entry = entry?;
      let path = entry.path();
      let name = entry.file_name().to_string_lossy().into_owned();
      if !path.is_dir() || !name.starts_with("cargo-mutants-shard-") {
        continue;
      }
      let (verdict, row) = match read_shard(&path) {
        | Ok((index, count, _)) if !belongs(expected, index, count) || !seen.insert(index) => {
          stray = true;
          continue;
        },
        | Ok((index, _, record)) => (shard_verdict(&record), (index, record.tally)),
        | Err(error) => {
          eprintln!("{name}: {error}");
          (ShardVerdict::Failed, (u64::MAX, None))
        },
      };
      findings = absorb(findings, verdict);
      rows.push((row.0, verdict, row.1));
    }
  }
  findings = coverage(findings, expected, seen.len() as u64, stray);
  rows.sort_by_key(|(index, ..)| *index);
  let mut summary_text = String::from(
    "shard | verdict | total | caught | missed | timeout | unviable\n--- | --- | ---: | ---: | ---: | ---: | ---:\n",
  );
  for (index, verdict, tally) in &rows {
    let shard = if *index == u64::MAX { "unreadable".to_owned() } else { index.to_string() };
    let t = tally.unwrap_or(Tally { entries: 0, total: 0, caught: 0, missed: 0, timeout: 0, unviable: 0 });
    writeln!(
      summary_text,
      "{shard} | {} | {} | {} | {} | {} | {}",
      verdict_name(*verdict),
      t.total,
      t.caught,
      t.missed,
      t.timeout,
      t.unviable
    )?;
  }
  println!("{summary_text}");
  if let Ok(path) = env::var("GITHUB_STEP_SUMMARY") {
    if !path.is_empty() {
      OpenOptions::new().create(true).append(true).open(path)?.write_all(summary_text.as_bytes())?;
    }
  }
  match fault(findings) {
    | None => Ok(()),
    | Some(fault) => Err(format!("cargo-mutants aggregate: {}", fault_name(fault)).into()),
  }
}

pub(crate) fn execute(args: &[String]) -> Check {
  match args {
    | [mode] if mode == "baseline" => baseline(),
    | [mode] if mode == "shard" => shard(),
    | [mode] if mode == "plan" => plan_step(),
    | [mode] if mode == "aggregate" => aggregate(),
    | _ => Err("expected cargo-mutants <baseline|plan|shard|aggregate>".into()),
  }
}

#[cfg(test)]
#[path = "cargo_mutants_test.rs"]
mod tests;
