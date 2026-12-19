// SPDX-License-Identifier: Apache-2.0
//! `xtask xtask-tests [--root DIR]`: whether a required step runs every test target of every Cargo
//! workspace under `tools/xtask` (#1805).
//!
//! The command scans `tools/xtask` for `Cargo.toml` files. A manifest under a directory named
//! `tests` is an input of a test, such as a fixture, and one under `target` is a build output, so
//! `workflows_domain::counts_manifest` leaves both out; every other manifest is read with `cargo
//! metadata`, which names its workspace. Every `lib`, `bin` and `test` target of every member of
//! those workspaces counts, whatever its `test` key says.
//!
//! Only the steps of the `check-tests` job (or `check`) that read as a plain script count. Such a
//! step has only `name`, `id` and `run`, and the workflow and job set only the environment names in
//! `ENV`. Every line of its script, after joining `\` continuations, is a comment, `set -e`/`set
//! -eo pipefail`/`set -euo pipefail`, or one `cargo` command, possibly behind the MBT selection
//! wrapper of the step and the prefixes in `PREFIXES`, with no shell syntax outside quotes. Any
//! other line (`set +e`, `exit`, `if`, a heredoc, a pipe, another prefix such as `RUSTFLAGS=...`)
//! makes the whole step count as running nothing, so the check fails closed.
//!
//! Each `cargo test` line of a readable step is resolved to the set of targets it runs. A line
//! resolves only when it uses `-j`, `--locked`, `--manifest-path` with the root manifest of a found
//! workspace, `-p`, `--lib`, `--bin` and `--test`, each with a separate value, and nothing else;
//! without `-p` it runs the workspace's default members as `cargo metadata` lists them. A target
//! with `required-features` never counts, nor does a `test = false` target unless a line names it.
//! For each target the command asks `workflows_domain::xtask_test_run` and prints
//! `<package>\t<kind>\t<target>\t<code>`; it prints `read\t<step>\t<env>\t<wrapped|direct>\
//! t<command>` for each command it read and `not-read\t<step>` for each step it does not read, and
//! fails naming every target no required step runs. The `Workflow replays` step runs this command,
//! and the parity check of `check-workflows` keeps `scripts/check_pr.sh` running the same commands
//! as the steps.
use std::{
  collections::{BTreeMap, BTreeSet},
  env,
  error::Error,
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::Value;
use workflows_domain::{
  contract::XTASK_TESTS_ELSEWHERE, counts_manifest, lint_verdict, xtask_test_run, Lint, LintFacts, ManifestPlace,
  XtaskTestRun, XtaskTestTarget,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const SCAN: &str = "tools/xtask";
const ROOT_PACKAGE: &str = "workflow-verify";
const PACKAGE: &str = "xtask";
const WRAPPER: &str = "scripts/mbt_test_selection.py";
/// The environment names the workflow and the job may set; any other could change what a step runs.
const ENV: &[&str] = &[
  "FRAKTOR_TEST_TIME_FACTOR",
  "MBT_BASE_SHA",
  "CHECK_TIMEOUT_MINUTES",
  "NEXTEST_TEST_THREADS",
  "CARGO_PROFILE_TEST_DEBUG",
];
/// The environment prefixes a command line may carry, as name, value and the text written before
/// the command: the tests that run quint need the checkout's.
const PREFIXES: &[(&str, &str, &str)] =
  &[("PATH", "$PWD/node_modules/.bin:$PATH", "PATH=\"$PWD/node_modules/.bin:$PATH\" ")];
const SETS: &[&str] = &["set -e", "set -eo pipefail", "set -euo pipefail"];
const JOBS: [&str; 2] = ["check-tests", "check"];

/// One `lib`, `bin` or `test` target of a member of a found workspace, as `cargo metadata` lists
/// it.
pub(crate) struct Target {
  pub(crate) package: String,
  pub(crate) kind:    &'static str,
  pub(crate) name:    String,
  /// The root manifest of the target's workspace, relative to the repository.
  manifest:           String,
  /// Whether the target's package is a default member of that workspace, which a `cargo test`
  /// without `-p` runs.
  default_member:     bool,
  file:               PathBuf,
  /// The target's `test` key: whether a `cargo test` that names no target runs it.
  default_run:        bool,
  /// The target has `required-features`, which no resolved line enables.
  gated:              bool,
}

fn place(relative: &Path) -> ManifestPlace {
  let named = |name: &str| relative.components().any(|part| part.as_os_str() == name);
  ManifestPlace { in_tests: named("tests"), in_target: named("target") }
}

/// Every `Cargo.toml` under `tools/xtask` whose place counts, relative to the repository, in path
/// order.
fn manifests(root: &Path) -> Result<Vec<PathBuf>> {
  let mut found = vec![];
  let mut dirs = vec![PathBuf::from(SCAN)];
  while let Some(dir) = dirs.pop() {
    if !counts_manifest(&place(&dir)) {
      continue;
    }
    for entry in fs::read_dir(root.join(&dir)).map_err(|e| format!("{}: {e}", dir.display()))? {
      let entry = entry?;
      let path = dir.join(entry.file_name());
      if root.join(&path).is_dir() {
        dirs.push(path);
      } else if entry.file_name() == "Cargo.toml" {
        found.push(path);
      }
    }
  }
  found.sort();
  Ok(found)
}

fn metadata(root: &Path, manifest: &Path) -> Result<Value> {
  let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".into());
  let output = Command::new(cargo)
    .args(["metadata", "--no-deps", "--offline", "--format-version", "1", "--manifest-path"])
    .arg(root.join(manifest))
    .output()?;
  if !output.status.success() {
    return Err(format!("cargo metadata {}: {}", manifest.display(), String::from_utf8_lossy(&output.stderr)).into());
  }
  Ok(serde_json::from_slice(&output.stdout)?)
}

fn kind(target: &Value) -> Option<&'static str> {
  let kinds = target["kind"].as_array()?;
  let has = |names: &[&str]| kinds.iter().any(|kind| kind.as_str().is_some_and(|kind| names.contains(&kind)));
  if has(&["test"]) {
    Some("test")
  } else if has(&["bin"]) {
    Some("bin")
  } else if has(&["lib", "rlib", "proc-macro"]) {
    Some("lib")
  } else {
    None
  }
}

fn targets(root: &Path) -> Result<Vec<Target>> {
  let found = manifests(root)?;
  // A workspace is named by its root manifest as the scan found it, so `tools/xtask` may be a link.
  let mut names = BTreeMap::new();
  for manifest in &found {
    names.insert(fs::canonicalize(root.join(manifest))?, manifest.display().to_string());
  }
  let mut seen = BTreeSet::new();
  let mut targets = vec![];
  for manifest in &found {
    if seen.contains(&fs::canonicalize(root.join(manifest))?) {
      continue;
    }
    let metadata = metadata(root, manifest)?;
    let workspace_root = metadata["workspace_root"].as_str().ok_or("cargo metadata: no workspace root")?;
    let workspace = fs::canonicalize(Path::new(workspace_root).join("Cargo.toml"))?;
    let workspace_name = names.get(&workspace).cloned().unwrap_or_else(|| workspace.display().to_string());
    let defaults = metadata["workspace_default_members"].as_array().cloned().unwrap_or_default();
    for package in metadata["packages"].as_array().ok_or("cargo metadata: no packages")? {
      let package_manifest =
        fs::canonicalize(package["manifest_path"].as_str().ok_or("cargo metadata: package without a manifest")?)?;
      let default_member = defaults.contains(&package["id"]);
      seen.insert(package_manifest);
      let package_name = package["name"].as_str().ok_or("cargo metadata: package without a name")?;
      for target in package["targets"].as_array().into_iter().flatten() {
        let Some(kind) = kind(target) else { continue };
        targets.push(Target {
          package: package_name.to_owned(),
          kind,
          name: target["name"].as_str().ok_or("cargo metadata: target without a name")?.to_owned(),
          manifest: workspace_name.clone(),
          default_member,
          file: PathBuf::from(target["src_path"].as_str().ok_or("cargo metadata: target without a file")?),
          default_run: target["test"].as_bool().unwrap_or(false),
          gated: target["required-features"].as_array().is_some_and(|features| !features.is_empty()),
        });
      }
    }
  }
  Ok(targets)
}

/// The targets one resolved `cargo test` line runs.
#[derive(Default)]
struct Run {
  manifest: String,
  packages: Vec<String>,
  lib:      bool,
  bins:     Vec<String>,
  tests:    Vec<String>,
}

impl Run {
  fn runs(&self, target: &Target) -> bool {
    let package =
      if self.packages.is_empty() { target.default_member } else { self.packages.contains(&target.package) };
    if self.manifest != target.manifest || !package || target.gated {
      return false;
    }
    if !self.lib && self.bins.is_empty() && self.tests.is_empty() {
      return target.default_run;
    }
    match target.kind {
      | "lib" => self.lib,
      | "bin" => self.bins.contains(&target.name),
      | _ => self.tests.contains(&target.name),
    }
  }
}

/// Whether the text has shell syntax outside quotes, an expansion inside double quotes, or an open
/// quote.
fn has_shell_syntax(text: &str) -> bool {
  let mut quote = None;
  for c in text.chars() {
    match (quote, c) {
      | (Some('\''), '\'') | (Some('"'), '"') => quote = None,
      | (Some('\''), _) => (),
      | (Some(_), '$' | '`' | '\\') => return true,
      | (Some(_), _) => (),
      | (None, '\'' | '"') => quote = Some(c),
      | (None, c) if ";|&<>(){}$`\\*?[]~!#=".contains(c) => return true,
      | (None, _) => (),
    }
  }
  quote.is_some()
}

/// One command of a step script that reads as a plain sequence, as other checks may ask about it
/// (#1805).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScriptCommand {
  /// The environment prefix written before the command, as name and unexpanded value, from
  /// `PREFIXES`.
  pub(crate) env:     Vec<(&'static str, &'static str)>,
  /// The command runs behind the step's own MBT selection wrapper, which runs it unchanged.
  pub(crate) wrapped: bool,
  /// The words of the `cargo` command, starting with `cargo`.
  pub(crate) words:   Vec<String>,
}

/// Reads one command line of a script, or `None` when the line is not a plain `cargo` command.
fn command(line: &str, step: &str) -> Option<ScriptCommand> {
  let mut env = vec![];
  let mut line = line;
  if let Some((name, value, rest)) =
    PREFIXES.iter().find_map(|(name, value, text)| line.strip_prefix(text).map(|rest| (*name, *value, rest)))
  {
    env.push((name, value));
    line = rest;
  }
  if has_shell_syntax(line) {
    return None;
  }
  let words = shlex::split(line)?;
  let start = match words.as_slice() {
    | [cargo, ..] if cargo == "cargo" => 0,
    | [python, script, job, _, run, flag, name, separator, cargo, ..]
      if python == "python3"
        && script == WRAPPER
        && job == "--job"
        && run == "run"
        && flag == "--step"
        && name == step
        && separator == "--"
        && cargo == "cargo" =>
    {
      8
    },
    | _ => return None,
  };
  Some(ScriptCommand { env, wrapped: start > 0, words: words[start..].to_vec() })
}

/// Reads the script of one step as a plain sequence of commands, or `None` for any other step
/// (#1805).
///
/// Such a step has only `name`, `id` and `run`. Every line of its script, after joining `\`
/// continuations, is a comment, one of `SETS`, or one `cargo` command, possibly behind the step's
/// own MBT selection wrapper and a prefix from `PREFIXES`, with no shell syntax outside quotes. Any
/// other line, such as `set +e`, `exit`, an `if` block, a heredoc or another prefix, makes the
/// whole step unreadable, so a caller fails closed. A caller must also check the job with
/// `plain_job`.
pub(crate) fn read_step(step: &Value) -> Option<Vec<ScriptCommand>> {
  if step.as_object()?.keys().any(|key| !matches!(key.as_str(), "name" | "id" | "run")) {
    return None;
  }
  let name = step["name"].as_str()?;
  let mut commands = vec![];
  for line in step["run"].as_str()?.replace("\\\n", " ").lines().map(str::trim) {
    if line.is_empty() || line.starts_with('#') || SETS.contains(&line) {
      continue;
    }
    commands.push(command(line, name)?);
  }
  Some(commands)
}

/// Whether the workflow and the job set only the environment names in `ENV` and no defaults, so
/// that the steps `read_step` reads run as written (#1805).
pub(crate) fn plain_job(ci: &Value, job: &Value) -> bool {
  let plain = |scope: &Value| {
    scope.get("defaults").is_none()
      && scope["env"].as_object().into_iter().flatten().all(|(name, _)| ENV.contains(&name.as_str()))
  };
  plain(ci) && plain(job)
}

/// Resolves one `cargo` command to the targets it runs, or `None` for anything but a `cargo test`
/// in a form this reader knows.
fn resolve(words: &[String]) -> Option<Run> {
  if words.get(1).map(String::as_str) != Some("test") {
    return None;
  }
  let mut run = Run::default();
  let mut manifest = None;
  let mut args = words[2..].iter();
  let value = |next: Option<&String>| next.filter(|value| !value.starts_with('-')).cloned();
  while let Some(arg) = args.next() {
    match arg.as_str() {
      | "--locked" => (),
      | "-j" => {
        value(args.next())?.parse::<usize>().ok()?;
      },
      | jobs if jobs.strip_prefix("-j").is_some_and(|count| count.parse::<usize>().is_ok()) => (),
      | "--manifest-path" => manifest = Some(value(args.next())?),
      | "-p" | "--package" => run.packages.push(value(args.next())?),
      | "--lib" => run.lib = true,
      | "--bin" => run.bins.push(value(args.next())?),
      | "--test" => run.tests.push(value(args.next())?),
      | _ => return None,
    }
  }
  run.manifest = manifest?;
  Some(run)
}

fn job(ci: &Value) -> Result<&Value> {
  JOBS.iter().map(|name| &ci["jobs"][*name]).find(|job| job["steps"].is_array()).ok_or("ci.yml: no check job".into())
}

/// The runs of the readable steps of the job that gates the pull request; none unless `plain_job`
/// holds.
fn resolved(ci: &Value) -> Result<Vec<Run>> {
  let job = job(ci)?;
  if !plain_job(ci, job) {
    return Ok(vec![]);
  }
  let steps = job["steps"].as_array().into_iter().flatten();
  Ok(steps.filter_map(read_step).flatten().filter_map(|command| resolve(&command.words)).collect())
}

/// One row per `run` step of the job: `read` with each command `read_step` accepted, as its
/// environment prefix, whether it is wrapped and its words, or `not-read` for a step whose script
/// does not read as a plain sequence.
fn step_rows(ci: &Value) -> Result<Vec<String>> {
  let mut rows = vec![];
  for step in job(ci)?["steps"].as_array().into_iter().flatten().filter(|step| step.get("run").is_some()) {
    let name = step["name"].as_str().unwrap_or("(unnamed)");
    match read_step(step) {
      | None => rows.push(format!("not-read\t{name}")),
      | Some(commands) => {
        for command in commands {
          let env: Vec<_> = command.env.iter().map(|(key, value)| format!("{key}={value}")).collect();
          let wrapped = if command.wrapped { "wrapped" } else { "direct" };
          rows.push(format!("read\t{name}\t{}\t{wrapped}\t{}", env.join(" "), command.words.join(" ")));
        }
      },
    }
  }
  Ok(rows)
}

fn elsewhere(root: &Path, target: &Target) -> Result<bool> {
  if target.package != PACKAGE || target.kind != "test" {
    return Ok(false);
  }
  for (name, file, command) in XTASK_TESTS_ELSEWHERE {
    if *name != target.name {
      continue;
    }
    let text = fs::read_to_string(root.join(file)).map_err(|e| format!("{file}: {e}"))?;
    if text.lines().map(str::trim).any(|line| !line.starts_with('#') && line.contains(command)) {
      return Ok(true);
    }
  }
  Ok(false)
}

/// How a required step runs each target of each found workspace, in Cargo's order.
pub(crate) fn runs(root: &Path, ci: &Value) -> Result<Vec<(Target, XtaskTestRun)>> {
  let targets = targets(root)?;
  let runs = resolved(ci)?;
  let ran = |target: &Target| runs.iter().any(|run| run.runs(target));
  let mut rows = vec![];
  for target in &targets {
    let named = ran(target);
    let root_run = target.package != ROOT_PACKAGE
      && targets.iter().any(|other| other.package == ROOT_PACKAGE && other.file == target.file && ran(other));
    let facts = XtaskTestTarget { root: root_run, named, elsewhere: elsewhere(root, target)? };
    rows.push(xtask_test_run(&facts));
  }
  Ok(targets.into_iter().zip(rows).collect())
}

/// Fails naming every target no required step runs.
pub(crate) fn enforce(rows: &[(Target, XtaskTestRun)]) -> Result<()> {
  let unrun: Vec<_> = rows
    .iter()
    .filter(|(_, run)| *run == XtaskTestRun::Unrun)
    .map(|(target, _)| {
      format!(
        "{} {} target {} runs in no required step: run it with --manifest-path {} in a plain step of the check-tests \
         job and in scripts/check_pr.sh (#1805)",
        target.package, target.kind, target.name, target.manifest
      )
    })
    .collect();
  if unrun.is_empty() {
    return Ok(());
  }
  Err(unrun.join("\n").into())
}

fn execute_in(args: &[String]) -> Result<()> {
  let root = match args {
    | [] => PathBuf::from("."),
    | [flag, dir] if flag == "--root" => PathBuf::from(dir),
    | _ => return Err("expected xtask-tests [--root DIR]".into()),
  };
  let ci: Value = pr_signal_yaml::parse(&fs::read(root.join(".github/workflows/ci.yml"))?)?;
  let rows = runs(&root, &ci)?;
  for (target, run) in &rows {
    println!("{}\t{}\t{}\t{}", target.package, target.kind, target.name, run.code());
  }
  for row in step_rows(&ci)? {
    println!("{row}");
  }
  enforce(&rows)
}

/// Runs the command; a failure prints its reason and returns 1.
pub fn execute(args: &[String]) -> u8 {
  match execute_in(args) {
    | Ok(()) => 0,
    | Err(error) => {
      eprintln!("{error}");
      1
    },
  }
}

/// The packages one resolved `cargo clippy` line lints, and how (#1810).
struct LintRun {
  manifest:    String,
  packages:    Vec<String>,
  workspace:   bool,
  all_targets: bool,
  denies:      bool,
}

impl LintRun {
  fn selects(&self, target: &Target) -> bool {
    self.manifest == target.manifest
      && (self.workspace
        || self.packages.contains(&target.package)
        || (self.packages.is_empty() && target.default_member))
  }
}

/// Resolves one `cargo` command to the packages it lints, or `None` for anything but a `cargo
/// clippy` in a form this reader knows: `-j`, `--locked`, `--manifest-path`, `-p`, `--workspace`
/// and `--all-targets`, then nothing or exactly `-- -D warnings`.
fn resolve_lint(words: &[String]) -> Option<LintRun> {
  if words.get(1).map(String::as_str) != Some("clippy") {
    return None;
  }
  let mut run = LintRun {
    manifest:    String::new(),
    packages:    vec![],
    workspace:   false,
    all_targets: false,
    denies:      false,
  };
  let mut manifest = None;
  let mut args = words[2..].iter();
  let value = |next: Option<&String>| next.filter(|value| !value.starts_with('-')).cloned();
  while let Some(arg) = args.next() {
    match arg.as_str() {
      | "--locked" => (),
      | "-j" => {
        value(args.next())?.parse::<usize>().ok()?;
      },
      | jobs if jobs.strip_prefix("-j").is_some_and(|count| count.parse::<usize>().is_ok()) => (),
      | "--manifest-path" => manifest = Some(value(args.next())?),
      | "-p" | "--package" => run.packages.push(value(args.next())?),
      | "--workspace" => run.workspace = true,
      | "--all-targets" => run.all_targets = true,
      | "--" => {
        let rest: Vec<_> = args.by_ref().map(String::as_str).collect();
        if rest != ["-D", "warnings"] {
          return None;
        }
        run.denies = true;
      },
      | _ => return None,
    }
  }
  run.manifest = manifest?;
  Some(run)
}

/// How a required step lints each package of each found workspace, in Cargo's order (#1810).
pub(crate) fn lints(root: &Path, ci: &Value) -> Result<Vec<(String, String, Lint)>> {
  let targets = targets(root)?;
  let job = job(ci)?;
  let runs: Vec<LintRun> = if plain_job(ci, job) {
    let steps = job["steps"].as_array().into_iter().flatten();
    steps.filter_map(read_step).flatten().filter_map(|command| resolve_lint(&command.words)).collect()
  } else {
    vec![]
  };
  let mut rows: Vec<(String, String, Lint)> = vec![];
  for target in &targets {
    if rows.iter().any(|(package, manifest, _)| *package == target.package && *manifest == target.manifest) {
      continue;
    }
    let selecting: Vec<_> = runs.iter().filter(|run| run.selects(target)).collect();
    let facts = LintFacts {
      selected: !selecting.is_empty(),
      full:     selecting.iter().any(|run| run.all_targets && run.denies),
    };
    rows.push((target.package.clone(), target.manifest.clone(), lint_verdict(&facts)));
  }
  Ok(rows)
}

fn execute_lints_in(args: &[String]) -> Result<()> {
  let root = match args {
    | [] => PathBuf::from("."),
    | [flag, dir] if flag == "--root" => PathBuf::from(dir),
    | _ => return Err("expected xtask-lints [--root DIR]".into()),
  };
  let ci: Value = pr_signal_yaml::parse(&fs::read(root.join(".github/workflows/ci.yml"))?)?;
  let rows = lints(&root, &ci)?;
  let mut errors = vec![];
  for (package, manifest, lint) in &rows {
    println!("{package}\t{}", lint.code());
    if *lint != Lint::Linted {
      errors.push(format!(
        "{package} package is {} by the required steps: lint it with cargo clippy --manifest-path {manifest} -p \
         {package} --all-targets -- -D warnings in a plain step of the check-tests job and in scripts/check_pr.sh \
         (#1810)",
        lint.code()
      ));
    }
  }
  if errors.is_empty() {
    return Ok(());
  }
  Err(errors.join("\n").into())
}

/// Runs `xtask xtask-lints [--root DIR]`: every package of every workspace `xtask-tests` scans must
/// be linted by a `cargo clippy --all-targets -- -D warnings` line of a plain step; a failure names
/// each other package and returns 1 (#1810).
pub fn execute_lints(args: &[String]) -> u8 {
  match execute_lints_in(args) {
    | Ok(()) => 0,
    | Err(error) => {
      eprintln!("{error}");
      1
    },
  }
}
