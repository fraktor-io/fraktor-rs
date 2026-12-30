// SPDX-License-Identifier: Apache-2.0
//! The two shards of `merge-group-tests` and of `check-tests-workspace` each build half of the test
//! executables and run all they built (#2177). `xtask merge-group-split` asks Cargo whether both
//! halves together are exactly what `cargo test --workspace` builds, and a shard asks the same
//! before it builds. The decisions are `check_domain::merge_group_split`. The shards of a pull
//! request (`check/inventory.rs`) also report what they built and ran.
use std::{
  collections::{BTreeMap, BTreeSet},
  path::Path,
  process::{Command, Stdio},
};

use check_domain::merge_group_split::{
  place, split_verdict, Build, Placement, Shard, SplitBuild, SplitVerdict, SuiteKind,
};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

#[cfg(test)]
#[path = "merge_group_split_test.rs"]
mod tests;

const TODAY: &[&str] = &["test", "--workspace", "--no-run"];
const EVERY_LIB: &[&str] = &["test", "--workspace", "--lib", "--no-run"];
/// Not `cargo test --examples`, which builds the examples as test executables instead. `--lib` adds
/// the libraries without their unit tests: today's build has them, and no other target may use one.
const EXAMPLES: &[&str] = &["build", "--workspace", "--lib", "--examples", "--profile", "test"];
/// Seven packages use the name, and its tests take about two thirds of the test time.
const PINNED_NAME: &str = "integration";
/// Shard 1 takes a name when the first byte of its SHA-256 is below this. It balances time only.
const FIRST_SHARD_BYTES: u8 = 192;
const LISTED_FAULTS: usize = 20;

const PORT_CONTRACT: &[&str] =
  &["test", "--locked", "-p", "fraktor-actor", "--features", "tokio", "--test", "port_contract"];
const TRACING: &[&str] = &[
  "test",
  "--locked",
  "-p",
  "fraktor-actor",
  "-p",
  "fraktor-actor-adaptor-std",
  "--features",
  "tracing",
  "--lib",
  "--test",
  "slf4j_logger_spec",
  "--test",
  "tracing_logger_callsite_limit_test",
  "--test",
  "tracing_logger_marker_replay_test",
  "--test",
  "tracing_logger_message_mbt_test",
  "--test",
  "tracing_logger_test",
];

type Result<T> = std::result::Result<T, String>;
type Key = [u8; 32];
/// Package, kind and target name of a test executable.
pub(super) type Suite = (String, &'static str, String);

/// `kind` is Cargo's or nextest's name of the kind of the target.
pub(super) fn suite(package: &str, kind: &str, name: &str) -> Suite {
  (package.to_owned(), kind_label(suite_kind(kind)), name.to_owned())
}

pub(super) fn describe_suite((package, kind, name): &Suite) -> String {
  format!("{package} {name} ({kind})")
}

fn suite_kind(kind: &str) -> SuiteKind {
  match kind {
    | "test" => SuiteKind::Test,
    | "lib" | "rlib" | "dylib" | "cdylib" | "staticlib" | "proc-macro" => SuiteKind::Lib,
    | _ => SuiteKind::Other,
  }
}

#[derive(Deserialize)]
struct RawTarget {
  name: String,
  kind: Vec<String>,
}

#[derive(Deserialize)]
struct RawDependency {
  index: usize,
}

#[derive(Deserialize)]
struct RawUnit {
  pkg_id:       String,
  target:       RawTarget,
  mode:         String,
  platform:     Option<String>,
  profile:      Value,
  features:     Vec<String>,
  dependencies: Vec<RawDependency>,
}

impl RawUnit {
  /// A package id ends in `#name@version`, or in `/name#version` when the directory has the name.
  fn package(&self) -> &str {
    let (source, version) = self.pkg_id.rsplit_once('#').unwrap_or((&self.pkg_id, ""));
    match version.split_once('@') {
      | Some((name, _)) => name,
      | None => source.rsplit('/').next().unwrap_or(source),
    }
  }

  fn suite_kind(&self) -> SuiteKind {
    self.target.kind.first().map_or(SuiteKind::Other, |kind| suite_kind(kind))
  }

  fn suite(&self) -> Suite {
    (self.package().to_owned(), kind_label(self.suite_kind()), self.target.name.clone())
  }

  fn describe(&self) -> String {
    let kind = self.target.kind.join(",");
    let features = self.features.join(",");
    format!("{} {} ({kind}, {}) features [{features}]", self.package(), self.target.name, self.mode)
  }
}

fn kind_label(kind: SuiteKind) -> &'static str {
  match kind {
    | SuiteKind::Lib => "lib",
    | SuiteKind::Test => "test",
    | SuiteKind::Other => "other",
  }
}

/// The units one Cargo call would build, without doctests.
struct Graph {
  units:  BTreeMap<Key, RawUnit>,
  keys:   Vec<Key>,
  suites: Vec<Key>,
}

/// The key of a unit covers its dependencies, so a feature lost in a deep crate changes it.
fn unit_key(units: &[RawUnit], keys: &mut [Option<Key>], index: usize) -> Result<Key> {
  let unit = units.get(index).ok_or_else(|| format!("unit graph: no unit {index}"))?;
  if let Some(key) = keys[index] {
    return Ok(key);
  }
  let mut dependencies = Vec::new();
  for dependency in &unit.dependencies {
    dependencies.push(unit_key(units, keys, dependency.index)?);
  }
  dependencies.sort_unstable();
  let RawUnit { pkg_id, target, mode, platform, profile, features, .. } = unit;
  let identity = (pkg_id, &target.name, &target.kind, mode, platform, profile, features, dependencies);
  let text = serde_json::to_vec(&identity).map_err(|e| format!("unit graph: {e}"))?;
  let key = Sha256::digest(text).into();
  keys[index] = Some(key);
  Ok(key)
}

impl Graph {
  fn parse(text: &str) -> Result<Self> {
    let mut document: Value = serde_json::from_str(text).map_err(|e| format!("unit graph: {e}"))?;
    if document["version"] != 1 {
      return Err(format!("unit graph: version {} is not 1, the one form this check reads", document["version"]));
    }
    let raw: Vec<RawUnit> =
      serde_json::from_value(document["units"].take()).map_err(|e| format!("unit graph: units: {e}"))?;
    let mut keys = vec![None; raw.len()];
    let mut units = BTreeMap::new();
    for index in 0..raw.len() {
      unit_key(&raw, &mut keys, index)?;
    }
    for (key, unit) in keys.into_iter().flatten().zip(raw) {
      if unit.mode != "doctest" {
        units.insert(key, unit);
      }
    }
    let suites = units.iter().filter(|(_, unit)| unit.mode == "test").map(|(key, _)| *key).collect();
    Ok(Self { keys: units.keys().copied().collect(), suites, units })
  }

  fn suites(&self) -> impl Iterator<Item = &RawUnit> {
    self.suites.iter().map(|key| &self.units[key])
  }

  fn build(&self) -> Build<'_, Key> {
    Build { units: &self.keys, suites: &self.suites }
  }
}

fn owned(args: &[&str]) -> Vec<String> {
  args.iter().map(|arg| (*arg).to_owned()).collect()
}

/// Asks Cargo what `args` would build. `--unit-graph` is unstable, and `RUSTC_BOOTSTRAP` allows it
/// on the pinned toolchain for this one process, which compiles nothing. The target directory is a
/// throwaway one because Cargo caches what the compiler answers under that variable there.
fn graph_command(args: &[String], target_dir: &Path) -> Command {
  let mut command = Command::new("cargo");
  command
    .args(args)
    .args(["--locked", "-Z", "unstable-options", "--unit-graph"])
    .env("RUSTC_BOOTSTRAP", "1")
    .env("CARGO_TARGET_DIR", target_dir);
  command
}

/// The standard output. A failure also shows the standard error, unless the caller let it through.
fn output(mut command: Command, name: &str) -> Result<String> {
  let result = command.output().map_err(|e| format!("{name}: {e}"))?;
  if !result.status.success() {
    return Err(format!("{name} exited {}\n{}", result.status, String::from_utf8_lossy(&result.stderr)));
  }
  String::from_utf8(result.stdout).map_err(|e| format!("{name}: {e}"))
}

/// Cargo's unstable mode adds pages of manifest lints to the standard error of every call.
fn graph(args: &[String]) -> Result<Graph> {
  let target_dir = tempfile::tempdir().map_err(|e| format!("temporary target directory: {e}"))?;
  Graph::parse(&output(graph_command(args, target_dir.path()), "cargo --unit-graph")?)
}

/// The targets each shard selects, as arguments that `cargo test` and `cargo nextest` both take.
struct Selections {
  first:       Vec<String>,
  second:      Vec<String>,
  unsupported: Vec<String>,
}

fn packages<'a>(units: impl Iterator<Item = &'a RawUnit>, kind: SuiteKind) -> BTreeSet<&'a str> {
  units.filter(|unit| unit.suite_kind() == kind).map(RawUnit::package).collect()
}

/// Cargo's `--lib` also builds the unit tests of a library that turns them off with `test = false`.
/// `every_lib` is that build, and shard 1 leaves out the packages that only it tests.
fn select(today: &Graph, every_lib: &Graph) -> Selections {
  let tested = packages(today.suites(), SuiteKind::Lib);
  let every_lib = packages(every_lib.suites(), SuiteKind::Lib);
  let left_out: BTreeSet<_> = every_lib.difference(&tested).copied().collect();
  let left_out_names: BTreeSet<_> =
    today.suites().filter(|unit| left_out.contains(unit.package())).map(|unit| unit.target.name.as_str()).collect();

  let mut names = [BTreeSet::new(), BTreeSet::new()];
  let mut unsupported = Vec::new();
  for unit in today.suites() {
    let name = unit.target.name.as_str();
    let pinned_second = name == PINNED_NAME || left_out_names.contains(name);
    let low_bucket = Sha256::digest(name)[0] < FIRST_SHARD_BYTES;
    match place(unit.suite_kind(), pinned_second, low_bucket) {
      | Placement::Run(Shard::First) if unit.suite_kind() == SuiteKind::Test => {
        names[0].insert(name);
      },
      // `--lib` selects it.
      | Placement::Run(Shard::First) => {},
      | Placement::Run(Shard::Second) => {
        names[1].insert(name);
      },
      | Placement::Unsupported => unsupported.push(unit.describe()),
    }
  }
  let tests = |names: &BTreeSet<&str>| -> Vec<String> {
    names.iter().flat_map(|name| ["--test".to_owned(), (*name).to_owned()]).collect()
  };
  let mut first = owned(&["--workspace"]);
  first.extend(left_out.iter().flat_map(|package| ["--exclude".to_owned(), (*package).to_owned()]));
  first.push("--lib".to_owned());
  first.extend(tests(&names[0]));
  let mut second = owned(&["--workspace"]);
  second.extend(tests(&names[1]));
  Selections { first, second, unsupported }
}

/// What the arguments of both shards and of the examples would build.
struct Parts {
  first:    Graph,
  second:   Graph,
  examples: Graph,
}

fn shard_args(selection: &[String]) -> Vec<String> {
  let mut args = owned(&["test", "--no-run"]);
  args.extend_from_slice(selection);
  args
}

impl Parts {
  fn read(selections: &Selections) -> Result<Self> {
    Ok(Self {
      first:    graph(&shard_args(&selections.first))?,
      second:   graph(&shard_args(&selections.second))?,
      examples: graph(&owned(EXAMPLES))?,
    })
  }

  fn describe(&self, today: &Graph, key: &Key) -> String {
    let graphs = [today, &self.first, &self.second, &self.examples];
    graphs.iter().find_map(|graph| graph.units.get(key)).map(RawUnit::describe).unwrap_or_default()
  }
}

pub(super) fn fault_lines(label: &str, mut units: Vec<String>) -> String {
  units.sort();
  let more = units.len().saturating_sub(LISTED_FAULTS);
  let mut lines: String = units.iter().take(LISTED_FAULTS).map(|unit| format!("\n  {label}: {unit}")).collect();
  if more > 0 {
    lines.push_str(&format!("\n  {label}: and {more} more"));
  }
  lines
}

/// Compares the split with today's build and returns one line about it.
fn judge(today: &Graph, parts: &Parts, unsupported: &[String]) -> Result<String> {
  let split = SplitBuild {
    today:    today.build(),
    first:    parts.first.build(),
    second:   parts.second.build(),
    examples: &parts.examples.keys,
  };
  let facts = split.facts(unsupported.len() as u32);
  let verdict = split_verdict(facts);
  let line = format!(
    "merge-group-split: {verdict:?}: {} units today, {} test executables ({} and {}), {} missing, {} extra, {} built \
     twice, {} unsupported",
    today.keys.len(),
    facts.suites,
    parts.first.suites.len(),
    parts.second.suites.len(),
    facts.missing,
    facts.extra,
    facts.built_twice,
    facts.unsupported,
  );
  if verdict == SplitVerdict::Complete {
    return Ok(line);
  }
  let describe = |keys: Vec<&Key>| keys.into_iter().map(|key| parts.describe(today, key)).collect::<Vec<_>>();
  Err(
    [
      line,
      fault_lines("unsupported", unsupported.to_vec()),
      fault_lines("missing", describe(split.missing().collect())),
      fault_lines("extra", describe(split.extra().collect())),
      fault_lines("built twice", describe(split.built_twice().collect())),
    ]
    .concat(),
  )
}

/// Selects the targets of both shards and stops unless together they are today's build.
fn checked_split() -> Result<(Selections, Parts)> {
  let today = graph(&owned(TODAY))?;
  let selections = select(&today, &graph(&owned(EVERY_LIB))?);
  let parts = Parts::read(&selections)?;
  println!("{}", judge(&today, &parts, &selections.unsupported)?);
  Ok((selections, parts))
}

pub(super) fn run() -> Result<()> {
  checked_split().map(|_| ())
}

pub(super) fn parse_shard(part: &str) -> Result<Shard> {
  match part {
    | "1/2" => Ok(Shard::First),
    | "2/2" => Ok(Shard::Second),
    | _ => Err(format!("shard {part:?} is neither 1/2 nor 2/2")),
  }
}

fn scope_packages(packages: &str) -> Vec<&str> {
  packages.split(',').map(str::trim).filter(|package| !package.is_empty()).collect()
}

/// `cargo nextest list` and `run` take the same selection, so the run finds every executable built.
pub(super) fn nextest_list_args(selection: &[String]) -> Vec<String> {
  let mut args = owned(&["nextest", "list", "--locked"]);
  args.extend_from_slice(selection);
  args.extend(owned(&["--message-format", "json"]));
  args
}

/// `--workspace` keeps the features of the whole workspace, so a selected scope narrows what runs
/// with `-E` and not what is built. `--no-tests=pass` accepts a scope without a test in this shard.
fn nextest_run_args(selection: &[String], scope_mode: &str, packages: &str) -> Vec<String> {
  let mut args = owned(&["nextest", "run", "--locked"]);
  args.extend_from_slice(selection);
  args.extend(owned(&["--fail-fast", "--retries", "0", "--no-tests=pass"]));
  let packages = scope_packages(packages);
  if scope_mode == "selected" && !packages.is_empty() {
    args.push("-E".to_owned());
    args.push(packages.iter().map(|package| format!("package({package})")).collect::<Vec<_>>().join(" | "));
  }
  args
}

/// Whether the shard also runs the feature-gated `fraktor-actor` suites (`tokio` port contracts and
/// the `tracing` logger tests), which the workspace build does not have (#2070).
fn needs_feature_tests(shard: Shard, scope_mode: &str, packages: &str) -> bool {
  let packages = scope_packages(packages);
  shard == Shard::First && (scope_mode != "selected" || packages.is_empty() || packages.contains(&"fraktor-actor"))
}

/// The test executables nextest found, and the number of their tests.
fn listed_suites(text: &str) -> Result<(BTreeSet<Suite>, u64)> {
  let list: Value = serde_json::from_str(text).map_err(|e| format!("nextest list: {e}"))?;
  let count = list["test-count"].as_u64().ok_or("nextest list: no test-count")?;
  let mut suites = BTreeSet::new();
  for (id, listed) in list["rust-suites"].as_object().ok_or("nextest list: no rust-suites")? {
    let field = |name: &str| listed[name].as_str().ok_or_else(|| format!("nextest list: {id}: no {name}"));
    if field("status")? != "listed" {
      return Err(format!("nextest list: {id} is {}, not listed", listed["status"]));
    }
    suites.insert(suite(field("package-name")?, field("kind")?, field("binary-name")?));
  }
  Ok((suites, count))
}

/// Compares the executables nextest will run with the ones the unit graph names.
pub(super) fn check_listed(planned: &BTreeSet<Suite>, listed: &BTreeSet<Suite>) -> Result<()> {
  if planned == listed {
    return Ok(());
  }
  let not_listed = fault_lines("not listed by nextest", planned.difference(listed).map(describe_suite).collect());
  let not_planned = fault_lines("not in the unit graph", listed.difference(planned).map(describe_suite).collect());
  Err(format!("nextest lists other test executables than the unit graph{not_listed}{not_planned}"))
}

fn cargo<S: AsRef<str>>(args: &[S]) -> Command {
  let mut command = Command::new("cargo");
  command.args(args.iter().map(AsRef::as_ref));
  command
}

fn succeed(mut command: Command, name: &str) -> Result<()> {
  let status = command.status().map_err(|e| format!("{name}: {e}"))?;
  if status.success() {
    Ok(())
  } else {
    Err(format!("{name} exited {status}"))
  }
}

/// One half of a split that was checked.
pub(super) struct ShardPlan {
  /// The arguments that select it, for `cargo test` and `cargo nextest` alike.
  pub(super) selection: Vec<String>,
  pub(super) suites:    BTreeSet<Suite>,
}

/// Both halves, first shard 1. Compiles nothing.
pub(super) fn plans() -> Result<[ShardPlan; 2]> {
  let (Selections { first, second, .. }, parts) = checked_split()?;
  let plan = |selection, graph: &Graph| ShardPlan { selection, suites: graph.suites().map(RawUnit::suite).collect() };
  Ok([plan(first, &parts.first), plan(second, &parts.second)])
}

/// Checks the split and builds what the shard has to build and does not run.
pub(super) fn prepare(shard: Shard) -> Result<ShardPlan> {
  let [first, second] = plans()?;
  if shard == Shard::Second {
    return Ok(second);
  }
  let mut examples = owned(EXAMPLES);
  examples.push("--locked".to_owned());
  succeed(cargo(&examples), "cargo build --lib --examples")?;
  Ok(first)
}

/// Builds and runs one shard. A split that does not match today's build fails the job. It never
/// falls back to running half of all tests: the other shard would not do the same, and the tests
/// between both plans would not run.
pub(super) fn run_shard(part: &str, scope_mode: &str, packages: &str) -> Result<()> {
  let shard = parse_shard(part)?;
  let ShardPlan { selection, suites } = prepare(shard)?;
  let mut list = cargo(&nextest_list_args(&selection));
  list.stderr(Stdio::inherit());
  let (listed, tests) = listed_suites(&output(list, "cargo nextest list")?)?;
  check_listed(&suites, &listed)?;
  println!("merge-group shard {part}: {} test executables, {tests} tests", listed.len());
  succeed(cargo(&nextest_run_args(&selection, scope_mode, packages)), &format!("merge-group shard {part}"))?;
  if needs_feature_tests(shard, scope_mode, packages) {
    succeed(cargo(PORT_CONTRACT), "merge-group tokio tests")?;
    succeed(cargo(TRACING), "merge-group tracing tests")?;
  }
  Ok(())
}
