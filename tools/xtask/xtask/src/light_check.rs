// SPDX-License-Identifier: Apache-2.0
//! `xtask light-check`: the default local check of `scripts/check_pr.sh` (#2363).
//!
//! It checks the packages the change touches and lists every other check of the full run with
//! the CI job that runs it. `xtask_domain::light_check` holds the decisions.

use std::{
  collections::{BTreeMap, BTreeSet},
  env,
  ffi::OsString,
  fs,
  io::{self, Write},
  path::{Path, PathBuf},
  process::{Command, ExitCode, Stdio},
  thread,
  time::Instant,
};

use xtask_domain::light_check::{place, Placement};

use crate::scope_select::changed_paths;

mod changes;
mod ci_table;

use changes::{ci_skips_fast_gates, docs_only, Changes, Package, Tests};
pub(crate) use ci_table::fast_gates_job;
use ci_table::{HeavyCheck, LocalCheck, HEAVY_CHECKS};

/// The workspaces whose crates CI holds to clippy without warnings. The others get `cargo check`.
const CLIPPY_WORKSPACES: [&str; 2] = ["tools/xtask", DRAFT_READY];
/// The one workspace outside the root whose formatting CI checks.
const DRAFT_READY: &str = "tools/xtask/draft-ready";
/// Standalone loom test workspace whose integration tests require `--cfg loom` (#2622).
const KERNEL_LOOM_TESTS: &str = "tools/kernel-loom-tests";
const LANE_FAILED: &str = "a check panicked";

#[derive(Clone, Debug, Eq, PartialEq)]
struct Step {
  name: String,
  program: &'static str,
  args: Vec<String>,
  env: Option<(&'static str, &'static str)>,
  require_tests_run: bool,
}

impl Step {
  fn new(name: impl Into<String>, program: &'static str, args: impl IntoIterator<Item = impl Into<String>>) -> Self {
    Self {
      name: name.into(),
      program,
      args: args.into_iter().map(Into::into).collect(),
      env: None,
      require_tests_run: false,
    }
  }

  fn local(name: &str, check: &LocalCheck) -> Self {
    Self { env: check.env, ..Self::new(name, "cargo", check.args.iter().copied()) }
  }

  fn command_line(&self) -> String {
    let env = self.env.map(|(name, value)| format!("{name}=\"{value}\" ")).unwrap_or_default();
    format!("{env}{} {}", self.program, self.args.join(" "))
  }
}

fn root_packages(changes: &Changes) -> Vec<&Package> {
  changes.packages.iter().filter(|package| package.workspace.is_empty()).collect()
}

fn package_args(packages: &[&Package]) -> Vec<String> {
  packages.iter().flat_map(|package| ["-p".to_owned(), package.name.clone()]).collect()
}

fn test_args(tests: &Tests) -> Vec<String> {
  let units = [(tests.lib, "--lib"), (tests.bins, "--bins")];
  let mut args: Vec<_> = units.into_iter().filter(|(on, _)| *on).map(|(_, flag)| flag.to_owned()).collect();
  args.extend(tests.targets.iter().flat_map(|target| ["--test".to_owned(), target.clone()]));
  if !tests.features.is_empty() {
    let features: Vec<_> = tests.features.iter().map(String::as_str).collect();
    args.extend(["--features".to_owned(), features.join(",")]);
  }
  args
}

fn tool_steps(package: &Package) -> Vec<Step> {
  let on_package = |verb: &str| {
    ["--locked", "--manifest-path", &package.manifest].iter().fold(vec![verb.to_owned()], |mut args, arg| {
      args.push((*arg).to_owned());
      args
    })
  };
  let name = &package.name;
  let mut steps = if CLIPPY_WORKSPACES.contains(&package.workspace.as_str()) {
    let mut args = on_package("clippy");
    args.extend(["--all-targets", "--", "-D", "warnings"].map(str::to_owned));
    vec![Step::new(format!("cargo clippy {name}"), "cargo", args)]
  } else {
    let mut args = on_package("check");
    args.push("--all-targets".to_owned());
    vec![Step::new(format!("cargo check {name}"), "cargo", args)]
  };
  if !package.tests.is_empty() {
    let mut args = on_package("test");
    if package.workspace == KERNEL_LOOM_TESTS {
      args.extend(["--color=never".to_owned(), "--release".to_owned()]);
      args.extend(test_args(&package.tests));
      args.extend(["--".to_owned(), "--test-threads=1".to_owned(), "--color=never".to_owned()]);
      steps.push(Step {
        env: Some(("RUSTFLAGS", "--cfg loom")),
        require_tests_run: true,
        ..Step::new(format!("cargo test {name}"), "cargo", args)
      });
    } else {
      args.extend(test_args(&package.tests));
      steps.push(Step::new(format!("cargo test {name}"), "cargo", args));
    }
  }
  steps
}

/// The cargo steps for the changed packages and for the checks no CI job runs, in order.
fn cargo_steps(changes: &Changes, here: &[&HeavyCheck]) -> Vec<Step> {
  let mut steps = vec![];
  let packages = root_packages(changes);
  if changes.formatting || !packages.is_empty() {
    steps.push(Step::new("cargo fmt", "cargo", ["fmt", "--all", "--", "--check"]));
  }
  if changes.formatting || changes.packages.iter().any(|package| package.workspace == DRAFT_READY) {
    let args = ["fmt", "--manifest-path", "tools/xtask/draft-ready/Cargo.toml", "--check"];
    steps.push(Step::new("cargo fmt draft-ready", "cargo", args));
  }
  if !packages.is_empty() {
    let wrapper = "run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs --";
    let mut args: Vec<_> = wrapper.split(' ').map(str::to_owned).collect();
    args.push("clippy".to_owned());
    args.extend(package_args(&packages));
    args.extend(["--all-targets", "--", "-D", "warnings"].map(str::to_owned));
    steps.push(Step::new("cargo clippy (changed crates)", "cargo", args));
  }
  for package in packages.iter().filter(|package| !package.tests.is_empty()) {
    let mut args = vec!["test".to_owned(), "--locked".to_owned(), "-p".to_owned(), package.name.clone()];
    args.extend(test_args(&package.tests));
    steps.push(Step::new(format!("cargo test {}", package.name), "cargo", args));
  }
  if changes.kernel_source {
    let args = "test --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support";
    steps.push(Step::new("cargo test fraktor-actor-kernel (unit tests)", "cargo", args.split(' ')));
  }
  for check in here {
    steps.extend(check.local.iter().map(|local| Step::local(check.name, local)));
  }
  steps.extend(changes.packages.iter().filter(|package| !package.workspace.is_empty()).flat_map(tool_steps));
  steps
}

/// The fast gates and the structural checker. The fast gates leave their slow checks to the
/// fast-gates job, unless CI skips that job.
fn gate_steps(ci_skips_them: bool) -> [Step; 2] {
  let light = place(true, false, true, ci_skips_them) == Placement::LeaveToCi;
  let (name, value) = if light { ("fast gates (light)", "1") } else { ("fast gates", "0") };
  let fast_gates = Step::new(name, "bash", ["scripts/check_fast_gates.sh"]);
  [
    Step { env: Some(("FAST_GATES_LIGHT", value)), ..fast_gates },
    Step::new("syn checker", "bash", ["scripts/syn_check.sh"]),
  ]
}

/// The checks of the table that run here, and the lines that list the others.
fn placements(changes: &Changes) -> (Vec<&'static HeavyCheck>, Vec<String>) {
  let mut here = vec![];
  let mut left = vec![];
  for check in HEAVY_CHECKS {
    match place(check.inputs.touched(changes), false, !check.ci.is_empty(), changes.docs_only) {
      | Placement::Run => here.push(check),
      | Placement::LeaveToCi => left.push(format!("{}: {}", check.name, jobs_of(check))),
      | Placement::Unaffected => {},
    }
  }
  left.extend(changes.unresolved.iter().map(|file| {
    format!("tests that read {file}: no test target owns the file by its path; the workspace test jobs above run them")
  }));
  (here, left)
}

fn jobs_of(check: &HeavyCheck) -> String {
  let mut jobs: Vec<_> = check.ci.iter().map(|(job, _)| job.describe()).collect();
  jobs.dedup();
  jobs.join("; ")
}

fn search_path(root: &Path) -> OsString {
  let own = root.join("node_modules/.bin");
  let inherited = env::var_os("PATH").unwrap_or_default();
  env::join_paths([own].into_iter().chain(env::split_paths(&inherited))).unwrap_or(inherited)
}

#[derive(Clone)]
struct Outcome {
  name: String,
  passed: bool,
  seconds: f64,
}

fn tests_executed(stdout: &[u8]) -> usize {
  String::from_utf8_lossy(stdout)
    .lines()
    .filter_map(|line| line.trim().strip_prefix("running "))
    .filter_map(|rest| rest.split_whitespace().next())
    .filter_map(|count| count.parse::<usize>().ok())
    .sum()
}

fn step_command(root: &Path, step: &Step, envs: &BTreeMap<&str, OsString>) -> Command {
  let mut command = Command::new(step.program);
  command
    .args(&step.args)
    .envs(envs)
    .envs(step.env)
    .current_dir(root)
    .stdin(Stdio::null())
    .stderr(Stdio::piped())
    .stdout(Stdio::piped());
  if step.require_tests_run {
    command.env("CARGO_TERM_COLOR", "never");
  }
  command
}

/// Runs one step and prints its output in one piece, so that the two lanes do not interleave.
fn run_step(root: &Path, step: &Step, envs: &BTreeMap<&str, OsString>) -> Outcome {
  let started = Instant::now();
  let command = step_command(root, step, envs).output();
  let seconds = started.elapsed().as_secs_f64();
  let (passed, text) = match command {
    | Ok(output) => {
      let mut combined = [output.stderr, output.stdout.clone()].concat();
      if output.status.success() && step.require_tests_run && tests_executed(&output.stdout) == 0 {
        combined.extend_from_slice(b"light-check: expected at least one test to run, but 0 tests executed\n");
        (false, combined)
      } else {
        (output.status.success(), combined)
      }
    },
    | Err(error) => (false, format!("{}: {error}\n", step.program).into_bytes()),
  };
  let mut out = io::stdout().lock();
  let verdict = if passed { "PASS" } else { "FAIL" };
  let header = format!("==> [{verdict}] {} ({seconds:.1}s): {}\n", step.name, step.command_line());
  // The log keeps the output of a passing step too; a closed pipe must not stop the checks.
  drop(out.write_all(header.as_bytes()).and_then(|()| out.write_all(&text)).and_then(|()| out.flush()));
  Outcome { name: step.name.clone(), passed, seconds }
}

fn run_lane(root: &Path, steps: &[Step], envs: &BTreeMap<&str, OsString>) -> Vec<Outcome> {
  steps.iter().map(|step| run_step(root, step, envs)).collect()
}

struct Options {
  root: PathBuf,
  skipped: PathBuf,
  plan: bool,
}

fn options(args: &[String]) -> Result<Options, String> {
  let usage = "usage: xtask light-check [--plan] --skipped FILE [--root DIR]";
  let mut root = None;
  let mut skipped = None;
  let mut plan = false;
  let mut args = args.iter();
  while let Some(arg) = args.next() {
    match arg.as_str() {
      | "--plan" => plan = true,
      | "--root" => root = args.next().map(PathBuf::from),
      | "--skipped" => skipped = args.next().map(PathBuf::from),
      | _ => return Err(usage.into()),
    }
  }
  let root = root.map_or_else(|| env::current_dir().map_err(|e| e.to_string()), Ok)?;
  Ok(Options { root, skipped: skipped.ok_or(usage)?, plan })
}

fn run(args: &[String]) -> Result<bool, String> {
  let Options { root, skipped, plan } = options(args)?;
  let paths: BTreeSet<String> = changed_paths(&root)?.into_iter().collect();
  if paths.is_empty() {
    println!("light check: nothing changed since the merge-base with main");
    return Ok(true);
  }
  let changes = Changes::read(&root, &paths, docs_only(&root, &paths)?)?;
  let (here, left) = placements(&changes);
  let gates = gate_steps(ci_skips_fast_gates(&root, changes.docs_only)?);
  let cargo = cargo_steps(&changes, &here);
  let mut report = fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(&skipped)
    .map_err(|e| format!("{}: {e}", skipped.display()))?;
  report
    .write_all(left.iter().map(|line| format!("{line}\n")).collect::<String>().as_bytes())
    .map_err(|e| format!("{}: {e}", skipped.display()))?;
  if plan {
    for step in cargo.iter().chain(&gates) {
      println!("{}: {}", step.name, step.command_line());
    }
    return Ok(true);
  }
  let envs = BTreeMap::from([
    ("PATH", search_path(&root)),
    ("FAST_GATES_SKIPPED_REPORT", skipped.into_os_string()),
  ]);
  // The gates build in tools/*/target and the crates in target/. The steps of a changed tool write
  // the binaries the gates start, so the gates then wait for them.
  let outcomes = if changes.packages.iter().any(|package| package.workspace.starts_with("tools/")) {
    [run_lane(&root, &cargo, &envs), run_lane(&root, &gates, &envs)].concat()
  } else {
    thread::scope(|scope| {
      let gates = scope.spawn(|| run_lane(&root, &gates, &envs));
      let mut outcomes = run_lane(&root, &cargo, &envs);
      outcomes.extend(gates.join().map_err(|_| LANE_FAILED)?);
      Ok::<_, String>(outcomes)
    })?
  };
  println!("light check: times");
  for outcome in &outcomes {
    println!("  {:>6.1}s {} {}", outcome.seconds, if outcome.passed { "PASS" } else { "FAIL" }, outcome.name);
  }
  Ok(outcomes.iter().all(|outcome| outcome.passed))
}

pub(crate) fn execute(args: &[String]) -> ExitCode {
  match run(args) {
    | Ok(true) => ExitCode::SUCCESS,
    | Ok(false) => ExitCode::from(1),
    | Err(error) => {
      eprintln!("light-check: {error}");
      ExitCode::from(2)
    },
  }
}

#[cfg(test)]
#[path = "light_check_test.rs"]
mod tests;
