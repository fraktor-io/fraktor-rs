// SPDX-License-Identifier: Apache-2.0
use std::{
  env,
  error::Error,
  fs::{File, OpenOptions},
  io::{BufRead, BufReader, Read, Write as _},
  path::Path,
  process::{Command, ExitStatus, Stdio},
  sync::mpsc,
  thread,
  time::Instant,
};

use serde_json::Value;
use workflows_domain::cargo_mutants::{budget_fault, filter_fault, mutant_timeout, BaselineFault, Filter};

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

fn filter_kind(filter: Option<&str>) -> Filter {
  match filter {
    | None => Filter::Absent,
    | Some(filter) if filter.starts_with('-') => Filter::Option,
    | Some(_) => Filter::Name,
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
      "the largest shard cannot finish within the job's limit even if each mutant only reran the baseline tests"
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
  let job_minutes = number_env("CARGO_MUTANTS_JOB_MINUTES")?;
  let planned = mutant_timeout(passed, secs, mbt()?, time_factor())
    .and_then(|timeout| budget_fault(secs, mutants, shards, job_minutes).map_or(Ok(timeout), Err));
  let timeout = planned.map_err(|fault| format!("cargo-mutants plan: {}", baseline_fault_name(fault)))?;
  write_outputs(&[("timeout", timeout)])
}

pub(crate) fn execute(args: &[String]) -> Check {
  match args {
    | [mode] if mode == "baseline" => baseline(),
    | [mode] if mode == "plan" => plan_step(),
    | _ => Err("expected cargo-mutants <baseline|plan>".into()),
  }
}

#[cfg(test)]
#[path = "cargo_mutants_test.rs"]
mod tests;
