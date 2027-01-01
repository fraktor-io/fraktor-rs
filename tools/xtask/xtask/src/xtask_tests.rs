// SPDX-License-Identifier: Apache-2.0
//! `xtask xtask-tests [--root DIR]`: whether a required step runs every test target of every Cargo
//! workspace under `tools/` (#1805, #1920).
//!
//! The command scans `tools/` for `Cargo.toml` files. A manifest under a directory named `tests` is
//! an input of a test, such as a fixture, and one under `target` is a build output, so
//! `workflows_domain::counts_manifest` leaves both out; every other manifest is read with `cargo
//! metadata`, which names its workspace. Manifests whose `workspace_root` is the repository root
//! `Cargo.toml` belong to the root workspace (covered by the root workspace test step) and are
//! skipped so they do not pull root-workspace crates into the `tools/` scan. Every `lib`, `bin`
//! and `test` target of every member of the remaining workspaces counts (except `[lib] test =
//! false`, which Cargo cannot run as a unit test target).
//!
//! Only the steps of required jobs (`check-tests`/`check`, `check-loom`, `check-lints`,
//! `check-lints-build`, `check-tools`, `no-std-reentry`, `kernel-no-std`) that read as a plain script count. Such a
//! step has only `name`, `id` and `run`,
//! (and `if` in the forms of `allowed_ifs`), and the workflow and job set only the environment
//! names in `ENV`. Every line of its script,
//! after joining `\` continuations, is a comment, `set -e`/`set -eo pipefail`/`set -euo pipefail`,
//! or one `cargo` command, possibly behind the MBT selection wrapper of the step and the prefixes
//! in `PREFIXES`, with no shell syntax outside quotes. Any other line (`set +e`, `exit`, `if`, a
//! heredoc, a pipe, another prefix such as `RUSTFLAGS=--cfg=skip`) makes the whole step count as
//! running nothing, so the check fails closed.
//!
//! Each `cargo test` line of a readable step is resolved to the set of targets it runs. A line
//! resolves only when it uses `-j`, `--locked`, `--release`, `--no-default-features`, `--features`,
//! `--workspace`, `--manifest-path` with the root manifest of a found workspace, `-p`, `--lib`,
//! `--bin`, `--test`, and optionally trailing `-- --test-threads=1`, each with a separate value, and
//! nothing else; without `-p` or `--workspace` it runs the workspace's default members as `cargo
//! metadata` lists them. A target with `required-features` never counts under `cargo test`, nor
//! does a `test = false` target unless a line names it. Link-check fixture workspaces under
//! `tools/embedded-link-check` and `tools/execution-host-link-check` have their `lib` and `bin`
//! targets credited as `elsewhere` only when the required `embedded-link-check` and
//! `execution-host-link-check` jobs run their reviewed `check.py` scripts; any `test` target added
//! to them still fails by name.
//!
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
  contract::{TOOLS_STEP_IF, XTASK_TESTS_ELSEWHERE},
  counts_manifest, xtask_test_run, ManifestPlace, XtaskTestRun, XtaskTestTarget,
};

use crate::{
  check_workflows::planned_matrix,
  tool_replays::{CI_LINE, WHOLE_LINE},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const SCAN: &str = "tools";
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
/// the command: quint tests need the checkout's `quint`, and loom tests run under `--cfg loom`.
const PREFIXES: &[(&str, &str, &str)] = &[
  ("PATH", "$PWD/node_modules/.bin:$PATH", "PATH=\"$PWD/node_modules/.bin:$PATH\" "),
  ("RUSTFLAGS", "--cfg loom", "RUSTFLAGS=\"--cfg loom\" "),
];
const SETS: &[&str] = &["set -e", "set -eo pipefail", "set -euo pipefail"];
const CHECK_JOBS: [&str; 2] = ["check-tests", "check"];
const EXTRA_CARGO_JOBS: [&str; 6] =
  ["check-loom", "check-lints", "check-lints-build", "check-tools", "no-std-reentry", "kernel-no-std"];
const EMBEDDED_LINK_TARGETS: &[(&str, &str, &str, &str)] =
  &[("tools/embedded-link-check/Cargo.toml", "embedded-link-check", "bin", "embedded-link-check")];
const EXECUTION_HOST_LINK_TARGETS: &[(&str, &str, &str, &str)] = &[
  ("tools/execution-host-link-check/Cargo.toml", "fraktor-actor-kernel", "lib", "fraktor_actor_kernel"),
  ("tools/execution-host-link-check/Cargo.toml", "fraktor-actor-adaptor-std", "lib", "fraktor_actor_adaptor_std"),
  ("tools/execution-host-link-check/Cargo.toml", "fraktor-actor-port", "lib", "fraktor_actor_port"),
  ("tools/execution-host-link-check/Cargo.toml", "fraktor-actor", "lib", "fraktor_actor"),
  ("tools/execution-host-link-check/Cargo.toml", "link-check-user", "bin", "example1"),
  ("tools/execution-host-link-check/Cargo.toml", "link-check-user", "bin", "example2"),
  ("tools/execution-host-link-check/Cargo.toml", "link-check-user", "bin", "own_host"),
  ("tools/execution-host-link-check/Cargo.toml", "link-check-user", "bin", "embedded"),
  ("tools/execution-host-link-check/single-definer/Cargo.toml", "fraktor-actor", "lib", "fraktor_actor"),
  ("tools/execution-host-link-check/single-definer/Cargo.toml", "link-check-middle", "lib", "link_check_middle"),
  ("tools/execution-host-link-check/single-definer/Cargo.toml", "link-check-single-user", "bin", "example1"),
  ("tools/execution-host-link-check/single-definer/Cargo.toml", "link-check-single-user", "bin", "example2"),
  ("tools/execution-host-link-check/single-definer/Cargo.toml", "link-check-single-user", "bin", "own_host"),
  ("tools/execution-host-link-check/single-definer/Cargo.toml", "link-check-single-user", "bin", "embedded"),
  ("tools/execution-host-link-check/single-definer/Cargo.toml", "link-check-indirect-user", "bin", "example1"),
  ("tools/execution-host-link-check/single-definer/Cargo.toml", "link-check-unified-user", "bin", "example1"),
  ("tools/execution-host-link-check/real-kernel/Cargo.toml", "real-kernel-user", "bin", "start"),
];
const ALSO_LINK_MACOS: &str = "aarch64-apple-darwin";
const EXECUTION_HOST_CHECK_CMD: &str =
  "python3 tools/execution-host-link-check/check.py ${ALSO_LINK:+--also-link-target \"$ALSO_LINK\"}";
const KERNEL_NO_STD_STEP_IF: &str = "${{ !cancelled() && needs.pr-ci-jobs.outputs.kernel-no-std != 'false' }}";
const EMBEDDED_LINK_STEP_IF: &str = "${{ !cancelled() && needs.pr-ci-jobs.outputs.embedded-link-check != 'false' }}";
const EXECUTION_HOST_LINK_STEP_IF: &str =
  "${{ !cancelled() && needs.pr-ci-jobs.outputs.execution-host-link-check != 'false' }}";

/// One `lib`, `bin` or `test` target of a member of a found workspace, as `cargo metadata` lists
/// it.
pub(crate) struct Target {
  pub(crate) package: String,
  pub(crate) kind: &'static str,
  pub(crate) name: String,
  /// The root manifest of the target's workspace, relative to the repository.
  manifest: String,
  /// Whether the target's package is a default member of that workspace, which a `cargo test`
  /// without `-p` runs.
  default_member: bool,
  file: PathBuf,
  /// The target's `test` key: whether a `cargo test` that names no target runs it.
  default_run: bool,
  /// The target has `required-features`, which no resolved line enables.
  gated: bool,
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
  let root_manifest = fs::canonicalize(root.join("Cargo.toml")).ok();
  let mut seen = BTreeSet::new();
  let mut targets = vec![];
  for manifest in &found {
    if seen.contains(&fs::canonicalize(root.join(manifest))?) {
      continue;
    }
    let metadata = metadata(root, manifest)?;
    let workspace_root = metadata["workspace_root"].as_str().ok_or("cargo metadata: no workspace root")?;
    let workspace = fs::canonicalize(Path::new(workspace_root).join("Cargo.toml"))?;
    if root_manifest.as_ref() == Some(&workspace) {
      for package in metadata["packages"].as_array().ok_or("cargo metadata: no packages")? {
        let package_manifest =
          fs::canonicalize(package["manifest_path"].as_str().ok_or("cargo metadata: package without a manifest")?)?;
        seen.insert(package_manifest);
      }
      continue;
    }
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
        let default_run = target["test"].as_bool().unwrap_or(false);
        if kind == "lib" && !default_run {
          continue;
        }
        targets.push(Target {
          package: package_name.to_owned(),
          kind,
          name: target["name"].as_str().ok_or("cargo metadata: target without a name")?.to_owned(),
          manifest: workspace_name.clone(),
          default_member,
          file: PathBuf::from(target["src_path"].as_str().ok_or("cargo metadata: target without a file")?),
          default_run,
          gated: target["required-features"].as_array().is_some_and(|features| !features.is_empty()),
        });
      }
    }
  }
  Ok(targets)
}

/// The `test` targets that `cargo test` runs of `package` without a selection.
#[cfg(test)]
pub(crate) fn default_tests(root: &Path, manifest: &str, package: &str) -> Result<Vec<String>> {
  let own = |target: &Target| target.manifest == manifest && target.package == package && target.kind == "test";
  let targets = targets(root)?.into_iter().filter(|target| own(target) && target.default_run && !target.gated);
  Ok(targets.map(|target| target.name).collect())
}

/// The targets one resolved `cargo test` line runs.
#[derive(Default)]
struct Run {
  manifest: String,
  workspace: bool,
  packages: Vec<String>,
  lib: bool,
  bins: Vec<String>,
  tests: Vec<String>,
}

impl Run {
  fn runs(&self, target: &Target) -> bool {
    let package = if self.workspace {
      true
    } else if self.packages.is_empty() {
      target.default_member
    } else {
      self.packages.contains(&target.package)
    };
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
  pub(crate) env: Vec<(&'static str, &'static str)>,
  /// The command runs behind the step's own MBT selection wrapper, which runs it unchanged.
  pub(crate) wrapped: bool,
  /// The words of the `cargo` command, starting with `cargo`.
  pub(crate) words: Vec<String>,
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
  let (line, single_thread) = match line.strip_suffix(" -- --test-threads=1") {
    | Some(prefix) => (prefix, true),
    | None => (line, false),
  };
  if has_shell_syntax(line) {
    return None;
  }
  let mut words = shlex::split(line)?;
  if single_thread {
    words.push("--".into());
    words.push("--test-threads=1".into());
  }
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
///
/// With `sharded`, the line of `tool-replays` reads as the command that its shards run together.
fn read_step_with_if(step: &Value, allowed_ifs: &[&str], sharded: bool) -> Option<Vec<ScriptCommand>> {
  let obj = step.as_object()?;
  if obj.keys().any(|key| !matches!(key.as_str(), "name" | "id" | "run" | "if" | "timeout-minutes")) {
    return None;
  }
  if obj.get("timeout-minutes").is_some_and(|v| v.as_u64().is_none_or(|t| t == 0)) {
    return None;
  }
  if let Some(cond) = obj.get("if") {
    if !cond.as_str().is_some_and(|cond| allowed_ifs.contains(&cond)) {
      return None;
    }
  }
  let name = step["name"].as_str()?;
  let mut commands = vec![];
  for line in step["run"].as_str()?.replace("\\\n", " ").lines().map(str::trim) {
    if line.is_empty() || line.starts_with('#') || SETS.contains(&line) {
      continue;
    }
    commands.push(command(if sharded && line == CI_LINE { WHOLE_LINE } else { line }, name)?);
  }
  Some(commands)
}

/// The conditions under which a step of the job still counts. The plan gives each step of
/// `check-tools` one shard of exactly this matrix, so the step runs once; under any other matrix it
/// counts as unread.
fn allowed_ifs(job_name: &str, job: &Value) -> &'static [&'static str] {
  match job_name {
    | "kernel-no-std" => &[KERNEL_NO_STD_STEP_IF],
    | "check-tools" if is_planned(job_name, job) => &TOOLS_STEP_IF,
    | _ => &[],
  }
}

/// Whether `job` is `check-tools` with a job for each shard of its plan. Only then do the shards of
/// `tool-replays` run every part.
fn is_planned(job_name: &str, job: &Value) -> bool {
  job_name == "check-tools" && job["strategy"]["matrix"] == planned_matrix(job_name)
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
      | "--locked" | "--release" | "--no-default-features" => (),
      | "--workspace" => run.workspace = true,
      | "--features" => {
        value(args.next())?;
      },
      | "-j" => {
        value(args.next())?.parse::<usize>().ok()?;
      },
      | jobs if jobs.strip_prefix("-j").is_some_and(|count| count.parse::<usize>().is_ok()) => (),
      | "--manifest-path" => manifest = Some(value(args.next())?),
      | "-p" | "--package" => run.packages.push(value(args.next())?),
      | "--lib" => run.lib = true,
      | "--bin" => run.bins.push(value(args.next())?),
      | "--test" => run.tests.push(value(args.next())?),
      | "--" => {
        let rest: Vec<&str> = args.map(String::as_str).collect();
        if rest != ["--test-threads=1"] {
          return None;
        }
        break;
      },
      | _ => return None,
    }
  }
  run.manifest = manifest?;
  Some(run)
}

fn cargo_jobs(ci: &Value) -> Result<Vec<(&str, &Value)>> {
  let primary = CHECK_JOBS
    .iter()
    .find_map(|name| ci["jobs"][*name]["steps"].is_array().then_some((*name, &ci["jobs"][*name])))
    .ok_or("ci.yml: no check job")?;
  let mut jobs = vec![primary];
  for name in EXTRA_CARGO_JOBS {
    let job = &ci["jobs"][name];
    if job["steps"].is_array() {
      jobs.push((name, job));
    }
  }
  Ok(jobs)
}

/// The runs of the readable steps of the required jobs that run Cargo workspaces; a job where
/// `plain_job` does not hold contributes nothing.
fn resolved(ci: &Value) -> Result<Vec<Run>> {
  let mut runs = vec![];
  for (job_name, job) in cargo_jobs(ci)? {
    if !plain_job(ci, job) {
      continue;
    }
    let (allowed, sharded) = (allowed_ifs(job_name, job), is_planned(job_name, job));
    let steps = job["steps"].as_array().into_iter().flatten();
    runs.extend(
      steps
        .filter_map(|step| read_step_with_if(step, allowed, sharded))
        .flatten()
        .filter_map(|command| resolve(&command.words)),
    );
  }
  Ok(runs)
}

/// Whether `kernel-no-std` has a reviewed step running `python3 tools/embedded-link-check/check.py`.
fn embedded_link_check_runs(ci: &Value) -> bool {
  let job = &ci["jobs"]["kernel-no-std"];
  if !job["steps"].is_array() || !plain_job(ci, job) {
    return false;
  }
  job["steps"].as_array().into_iter().flatten().any(|step| {
    let Some(obj) = step.as_object() else { return false };
    if obj.keys().any(|key| !matches!(key.as_str(), "name" | "id" | "if" | "timeout-minutes" | "run")) {
      return false;
    }
    if let Some(cond) = obj.get("if") {
      if cond.as_str() != Some(EMBEDDED_LINK_STEP_IF) {
        return false;
      }
    }
    let Some(run) = step["run"].as_str() else { return false };
    let mut ran_check = false;
    for line in run.replace("\\\n", " ").lines().map(str::trim) {
      if line.is_empty() || line.starts_with('#') || SETS.contains(&line) {
        continue;
      }
      match line {
        | "python3 tools/embedded-link-check/check_test.py" => (),
        | "python3 tools/embedded-link-check/check.py" => ran_check = true,
        | _ => return false,
      }
    }
    ran_check
  })
}

/// Whether both `kernel-no-std` (Linux) and `execution-host-link-check` (macOS) have a reviewed
/// step running `tools/execution-host-link-check/check.py`.
fn execution_host_link_check_runs(ci: &Value) -> bool {
  let step_ok = |step: &Value, allowed_if: Option<&str>| -> bool {
    let Some(obj) = step.as_object() else { return false };
    if obj
      .keys()
      .any(|key| !matches!(key.as_str(), "name" | "id" | "if" | "timeout-minutes" | "shell" | "env" | "run"))
    {
      return false;
    }
    if let Some(cond) = obj.get("if") {
      if allowed_if.is_none_or(|expected| cond.as_str() != Some(expected)) {
        return false;
      }
    }
    if step.get("shell").is_some_and(|shell| shell.as_str() != Some("bash")) {
      return false;
    }
    if let Some(env_map) = step.get("env") {
      let Some(env_obj) = env_map.as_object() else { return false };
      if env_obj.iter().any(|(k, v)| k != "ALSO_LINK" || v.as_str() != Some(ALSO_LINK_MACOS)) {
        return false;
      }
    }
    let Some(run) = step["run"].as_str() else { return false };
    let mut ran_check = false;
    for line in run.replace("\\\n", " ").lines().map(str::trim) {
      if line.is_empty() || line.starts_with('#') || SETS.contains(&line) {
        continue;
      }
      match line {
        | "python3 tools/execution-host-link-check/check_test.py" => (),
        | "python3 tools/execution-host-link-check/check.py" | EXECUTION_HOST_CHECK_CMD => ran_check = true,
        | _ => return false,
      }
    }
    ran_check
  };
  let check_job = |name: &str, allowed_if: Option<&str>| {
    let job = &ci["jobs"][name];
    job["steps"].is_array()
      && plain_job(ci, job)
      && job["steps"].as_array().into_iter().flatten().any(|step| step_ok(step, allowed_if))
  };
  check_job("kernel-no-std", Some(EXECUTION_HOST_LINK_STEP_IF)) && check_job("execution-host-link-check", None)
}

/// One row per `run` step of each Cargo job: `read` with each command `read_step` accepted, as its
/// environment prefix, whether it is wrapped and its words, or `not-read` for a step whose script
/// does not read as a plain sequence.
fn step_rows(ci: &Value) -> Result<Vec<String>> {
  let mut rows = vec![];
  for (job_name, job) in cargo_jobs(ci)? {
    let (allowed, sharded) = (allowed_ifs(job_name, job), is_planned(job_name, job));
    for step in job["steps"].as_array().into_iter().flatten().filter(|step| step.get("run").is_some()) {
      let name = step["name"].as_str().unwrap_or("(unnamed)");
      match read_step_with_if(step, allowed, sharded) {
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
  }
  Ok(rows)
}

fn elsewhere(root: &Path, target: &Target, embedded_link: bool, host_link: bool) -> Result<bool> {
  let key = (target.manifest.as_str(), target.package.as_str(), target.kind, target.name.as_str());
  if embedded_link && EMBEDDED_LINK_TARGETS.contains(&key) {
    return Ok(true);
  }
  if host_link && EXECUTION_HOST_LINK_TARGETS.contains(&key) {
    return Ok(true);
  }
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
  let embedded_link = embedded_link_check_runs(ci);
  let host_link = execution_host_link_check_runs(ci);
  let ran = |target: &Target| runs.iter().any(|run| run.runs(target));
  let mut rows = vec![];
  for target in &targets {
    let named = ran(target);
    let root_run = target.package != ROOT_PACKAGE
      && targets.iter().any(|other| other.package == ROOT_PACKAGE && other.file == target.file && ran(other));
    let facts =
      XtaskTestTarget { root: root_run, named, elsewhere: elsewhere(root, target, embedded_link, host_link)? };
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
