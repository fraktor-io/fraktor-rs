// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  env,
  error::Error,
  fs::{self, File, OpenOptions},
  io::{BufRead, BufReader, Read, Write as _},
  path::{Path, PathBuf},
  process::{Command, ExitStatus, Stdio},
  sync::mpsc,
  thread,
  time::Instant,
};

use serde_json::{json, Value};
use workflows_domain::cargo_mutants::{filter_fault, mutant_timeout, raise_wait, BaselineFault, Filter, TestWait};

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
  }
}

/// `cargo test` of the actor-kernel library, narrowed to `filter`, with `libtest` arguments.
fn kernel_test(cargo: &[&str], filter: Option<&str>, libtest: &[&str]) -> Command {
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
  command.args(cargo);
  if let Some(filter) = filter {
    command.arg(filter);
  }
  if !libtest.is_empty() {
    command.arg("--").args(libtest);
  }
  command
}

fn listed_tests(filter: Option<&str>, libtest: &[&str]) -> Result<BTreeSet<String>, Box<dyn Error>> {
  let listing = capture(&mut kernel_test(&[], filter, libtest))?;
  Ok(listing.lines().filter_map(|line| line.strip_suffix(": test")).map(str::to_owned).collect())
}

/// The longest `dilated(Duration::from_secs(N))` or `from_millis` wait of each source file, by the
/// names of the functions the file defines.
fn dilated_waits() -> Result<BTreeMap<String, u64>, Box<dyn Error>> {
  let mut waits = BTreeMap::new();
  let mut pending = vec![PathBuf::from("crates/fraktor-actor-kernel/src")];
  while let Some(dir) = pending.pop() {
    for entry in fs::read_dir(&dir)? {
      let path = entry?.path();
      if path.is_dir() {
        pending.push(path);
        continue;
      }
      if path.extension().is_none_or(|extension| extension != "rs") {
        continue;
      }
      let text = fs::read_to_string(&path)?;
      let wait = [("dilated(Duration::from_secs(", 1), ("dilated(Duration::from_millis(", 1_000)]
        .into_iter()
        .flat_map(|(call, per_sec)| text.split(call).skip(1).map(move |rest| (per_sec, rest)))
        .filter_map(|(per_sec, rest)| {
          let digits: String = rest.chars().take_while(|c| c.is_ascii_digit() || *c == '_').filter(|c| *c != '_').collect();
          Some(digits.parse::<u64>().ok()?.div_ceil(per_sec))
        })
        .max()
        .unwrap_or(0);
      for name in text.split("fn ").skip(1).filter_map(|rest| rest.split_once('(').map(|(name, _)| name.trim())) {
        let entry = waits.entry(name.to_owned()).or_insert(0);
        *entry = (*entry).max(wait);
      }
    }
  }
  Ok(waits)
}

/// Every kernel test with the wait its source declares and whether this run selects it, written
/// for the plan step.
fn write_tests(path: &Path, filter: Option<&str>, mbt: bool) -> Check {
  let all = listed_tests(None, &["--list", "--include-ignored"])?;
  let mut selected = listed_tests(filter, &["--list", "--include-ignored"])?;
  if !mbt {
    let ignored = listed_tests(filter, &["--list", "--ignored"])?;
    selected.retain(|name| !ignored.contains(name));
  }
  let waits = dilated_waits()?;
  let tests: Vec<Value> = all
    .iter()
    .map(|name| {
      let function = name.rsplit("::").next().unwrap_or(name);
      json!({"name": name, "selected": selected.contains(name), "wait": waits.get(function).copied().unwrap_or(0)})
    })
    .collect();
  fs::write(path, Value::Array(tests).to_string())?;
  Ok(())
}

fn baseline() -> Check {
  let mbt = mbt()?;
  let test_filter = optional_env("CARGO_MUTANTS_TEST_FILTER")?;
  if let Some(fault) = filter_fault(mbt, filter_kind(test_filter.as_deref())) {
    return Err(format!("cargo-mutants baseline: {}", baseline_fault_name(fault)).into());
  }
  let tests = PathBuf::from(env_value("CARGO_MUTANTS_TESTS")?);
  let libtest: &[&str] = if mbt { &["--include-ignored"] } else { &[] };
  let built = kernel_test(&["--no-run"], test_filter.as_deref(), &[]).status()?;
  if !built.success() {
    return Err(format!("baseline build failed: {built}").into());
  }
  write_tests(&tests, test_filter.as_deref(), mbt)?;
  let mut run = kernel_test(&[], test_filter.as_deref(), libtest);
  if mbt {
    with_node_on_path(&mut run)?;
  }
  let started = Instant::now();
  let (status, stdout) = run_streamed(&mut run, None)?;
  let elapsed = started.elapsed();
  if !status.success() {
    return Err(format!("baseline tests failed: {status}").into());
  }
  let passed = passed_tests(&stdout);
  let elapsed_secs = elapsed.as_secs() + u64::from(elapsed.subsec_nanos() > 0);
  write_outputs(&[("passed", passed), ("secs", elapsed_secs)])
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

/// The longest wait among the tests the baseline wrote as selected.
fn selected_wait(path: &Path) -> Result<u64, Box<dyn Error>> {
  let tests: Value = serde_json::from_str(&fs::read_to_string(path)?)?;
  let tests = tests.as_array().ok_or("CARGO_MUTANTS_TESTS is not a JSON array")?;
  tests.iter().try_fold(0, |longest, test| {
    let selected = test["selected"].as_bool().ok_or("a test lacks a boolean selected")?;
    let wait_secs = test["wait"].as_u64().ok_or("a test lacks an unsigned wait")?;
    Ok(raise_wait(longest, TestWait { selected, wait_secs }))
  })
}

fn plan_step() -> Check {
  let passed = number_env("CARGO_MUTANTS_BASELINE_PASSED")?;
  let secs = number_env("CARGO_MUTANTS_BASELINE_SECS")?;
  let longest_wait = selected_wait(Path::new(&env_value("CARGO_MUTANTS_TESTS")?))?;
  let timeout = mutant_timeout(passed, secs, longest_wait, time_factor())
    .map_err(|fault| format!("cargo-mutants plan: {}", baseline_fault_name(fault)))?;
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
