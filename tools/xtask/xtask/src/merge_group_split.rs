// SPDX-License-Identifier: Apache-2.0
//! Each shard of `merge-group-tests` and of `check-tests-workspace` builds its part of the test
//! executables and runs all it built (#2177). `xtask merge-group-split` asks Cargo, for every
//! number of shards that `MERGE_GROUP_TEST_SHARDS` may name, whether all parts together are exactly
//! what `cargo test --workspace` builds, and a shard asks the same for its own number before it
//! builds. The decisions are `check_domain::merge_group_split`. The shards of a pull request
//! (`check/inventory.rs`) also report what they built and ran.
use std::{
  collections::{BTreeMap, BTreeSet},
  path::Path,
  process::{Command, Stdio},
  thread,
};

use check_domain::{
  matrix_plan::MatrixSize,
  merge_group_split::{
    place, split_verdict, Build, Placement, Shard, ShardCount, SplitBuild, SplitVerdict, Suite as Target,
  },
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
const INTEGRATION: &str = "integration";
/// The slot of `integration` in each package that has it. A package that is not here takes the
/// first byte of the SHA-256 of its name, so a new one needs no row. The slots balance time, but
/// `fraktor-examples` must stay with `fraktor-stream`: it turns on features of the crate, and Cargo
/// builds other units where one of both is left out.
const INTEGRATION_SLOTS: [(&str, u8); 7] = [
  ("fraktor-examples", 0),
  ("fraktor-stream", 0),
  ("fraktor-actor", 1),
  ("fraktor-actor-adaptor-tokio", 1),
  ("fraktor-testkit", 1),
  ("fraktor-testkit-typed", 2),
  ("fraktor-stream-testkit", 3),
];
const LISTED_FAULTS: usize = 20;
/// Cargo takes about half a second for a unit graph.
const GRAPHS_AT_ONCE: usize = 4;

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
/// What selects the targets of one shard, as arguments that `cargo test` and `cargo nextest` both
/// take. It is empty for a shard without a target, because Cargo without arguments takes them all.
type Selection = Vec<String>;
/// Package, kind and target name of a test executable.
pub(super) type Suite = (String, &'static str, String);

/// `kind` is Cargo's or nextest's name of the kind of the target.
pub(super) fn suite(package: &str, kind: &str, name: &str) -> Suite {
  (package.to_owned(), kind_label(kind), name.to_owned())
}

pub(super) fn describe_suite((package, kind, name): &Suite) -> String {
  format!("{package} {name} ({kind})")
}

const LIB: &str = "lib";
const TEST: &str = "test";

fn kind_label(kind: &str) -> &'static str {
  match kind {
    | "test" => TEST,
    | "lib" | "rlib" | "dylib" | "cdylib" | "staticlib" | "proc-macro" => LIB,
    | _ => "other",
  }
}

fn first_byte(name: &str) -> u8 {
  Sha256::digest(name)[0]
}

fn integration_slot(package: &str) -> u8 {
  let row = INTEGRATION_SLOTS.iter().find(|(name, _)| *name == package);
  row.map_or_else(|| first_byte(package), |(_, slot)| *slot)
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

  fn suite(&self) -> Suite {
    suite(self.package(), self.target.kind.first().map_or("", String::as_str), &self.target.name)
  }

  fn describe(&self) -> String {
    let kind = self.target.kind.join(",");
    let features = self.features.join(",");
    format!("{} {} ({kind}, {}) features [{features}]", self.package(), self.target.name, self.mode)
  }
}

/// The units one Cargo call would build, without doctests.
#[derive(Default)]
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

  fn suites(&self) -> BTreeSet<Suite> {
    self.suites.iter().map(|key| self.units[key].suite()).collect()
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

/// Reads the graphs of all calls, in their order. A call without arguments builds nothing.
fn graphs(calls: &[Vec<String>]) -> Result<Vec<Graph>> {
  let read = |args: &Vec<String>| if args.is_empty() { Ok(Graph::default()) } else { graph(args) };
  let mut graphs = Vec::new();
  for batch in calls.chunks(GRAPHS_AT_ONCE) {
    let answers: Vec<_> = thread::scope(|scope| {
      let readers: Vec<_> = batch.iter().map(|args| scope.spawn(move || read(args))).collect();
      readers.into_iter().map(|reader| reader.join().map_err(|_| "a unit graph reader panicked".to_owned())).collect()
    });
    for answer in answers {
      graphs.push(answer??);
    }
  }
  Ok(graphs)
}

/// What does not depend on the number of shards.
struct Workspace {
  today:     Graph,
  every_lib: Graph,
  examples:  Graph,
}

impl Workspace {
  fn read() -> Result<Self> {
    let graphs = graphs(&[owned(TODAY), owned(EVERY_LIB), owned(EXAMPLES)])?;
    let [today, every_lib, examples] = <[Graph; 3]>::try_from(graphs).map_err(|_| "a unit graph is not there")?;
    Ok(Self { today, every_lib, examples })
  }
}

/// What each shard selects, first shard 1, and the test executables that no shard can select.
struct Selections {
  shards:      Vec<Selection>,
  unsupported: Vec<Suite>,
}

/// The arguments that select `chosen` and leave out each package in which they would select
/// another test executable as well.
fn selection(chosen: &BTreeSet<&Suite>, buildable: &BTreeSet<&Suite>) -> Selection {
  let selectors: BTreeSet<_> = chosen.iter().map(|suite| selector(suite)).collect();
  let more = buildable.iter().filter(|suite| !chosen.contains(*suite) && selectors.contains(&selector(suite)));
  let left_out: BTreeSet<_> = more.map(|(package, ..)| package.as_str()).collect();
  if selectors.is_empty() {
    return Selection::new();
  }
  let mut args = owned(&["--workspace"]);
  args.extend(left_out.iter().flat_map(|package| owned(&["--exclude", package])));
  for (kind, name) in selectors {
    args.extend(if kind == LIB { owned(&["--lib"]) } else { owned(&["--test", name]) });
  }
  args
}

/// `--lib` selects the library of each package, whatever its name is.
fn selector((_, kind, name): &Suite) -> (&'static str, &str) {
  (kind, if *kind == LIB { "" } else { name })
}

/// Cargo's `--lib` also builds the unit tests of a library that turns them off with `test = false`.
/// `every_lib` has them, and shard 1 leaves out the packages that only it tests. Shard 2 takes all
/// tests with the name of a test in such a package.
fn select(today: &Graph, every_lib: &Graph, count: ShardCount) -> Selections {
  let (today, every_lib) = (today.suites(), every_lib.suites());
  let buildable: BTreeSet<_> = today.union(&every_lib).collect();
  let left_out: BTreeSet<_> = every_lib.difference(&today).map(|(package, ..)| package).collect();
  let held: BTreeSet<_> =
    today.iter().filter(|(package, ..)| left_out.contains(package)).map(|(.., name)| name).collect();
  let target = |(package, kind, name): &Suite| match *kind {
    | LIB => Target::Lib,
    | TEST if name == INTEGRATION => Target::Integration { slot: integration_slot(package) },
    | TEST if held.contains(name) => Target::Held,
    | TEST => Target::Named { bucket: first_byte(name) },
    | _ => Target::Other,
  };

  let mut chosen: BTreeMap<Shard, BTreeSet<&Suite>> = BTreeMap::new();
  let mut unsupported = Vec::new();
  for suite in &today {
    match place(target(suite), count) {
      | Placement::Run(shard) => {
        chosen.entry(shard).or_default().insert(suite);
      },
      | Placement::Unsupported => unsupported.push(suite.clone()),
    }
  }
  let shards = shards(count).map(|shard| selection(&chosen.remove(&shard).unwrap_or_default(), &buildable)).collect();
  Selections { shards, unsupported }
}

fn shards(count: ShardCount) -> impl Iterator<Item = Shard> {
  (1..=count.number()).filter_map(move |number| Shard::of(number, count))
}

/// The call that builds a selection.
fn shard_args(selection: &Selection) -> Vec<String> {
  let mut args = Vec::new();
  if !selection.is_empty() {
    args.extend(owned(&["test", "--no-run"]));
    args.extend_from_slice(selection);
  }
  args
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

fn numbers(numbers: impl Iterator<Item = usize>) -> String {
  numbers.map(|number| number.to_string()).collect::<Vec<_>>().join(" + ")
}

/// Compares the builds of all shards with today's build and returns one line about them.
fn judge(workspace: &Workspace, shards: &[Graph], unsupported: &[Suite]) -> Result<String> {
  let Workspace { today, examples, .. } = workspace;
  let builds: Vec<_> = shards.iter().map(Graph::build).collect();
  let split = SplitBuild { today: today.build(), shards: &builds, examples: &examples.keys };
  let facts = split.facts(unsupported.len() as u32);
  let verdict = split_verdict(facts);
  let line = format!(
    "merge-group-split: {verdict:?}: {} shards, {} units today, {} test executables ({}), {} missing, {} extra, {} \
     built twice, {} unsupported",
    shards.len(),
    today.keys.len(),
    facts.suites,
    numbers(shards.iter().map(|shard| shard.suites.len())),
    facts.missing,
    facts.extra,
    facts.built_twice,
    facts.unsupported,
  );
  if verdict == SplitVerdict::Complete {
    return Ok(line);
  }
  let describe = |key: &Key| {
    let mut graphs = [today, examples].into_iter().chain(shards);
    graphs.find_map(|graph| graph.units.get(key)).map(RawUnit::describe).unwrap_or_default()
  };
  Err(
    [
      line,
      fault_lines("unsupported", unsupported.iter().map(describe_suite).collect()),
      fault_lines("missing", split.missing().map(describe).collect()),
      fault_lines("extra", split.extra().map(describe).collect()),
      fault_lines("built twice", split.built_twice().map(describe).collect()),
    ]
    .concat(),
  )
}

/// One part of a split that was checked.
pub(super) struct ShardPlan {
  /// The arguments that select it, for `cargo test` and `cargo nextest` alike. Empty when it has no
  /// test executable.
  pub(super) selection: Selection,
  pub(super) suites:    BTreeSet<Suite>,
}

/// Selects the targets of every shard and stops unless together they are today's build. Compiles
/// nothing.
fn checked_split(workspace: &Workspace, count: ShardCount) -> Result<Vec<ShardPlan>> {
  let Selections { shards, unsupported } = select(&workspace.today, &workspace.every_lib, count);
  let builds = graphs(&shards.iter().map(shard_args).collect::<Vec<_>>())?;
  println!("{}", judge(workspace, &builds, &unsupported)?);
  Ok(shards.into_iter().zip(builds).map(|(selection, build)| ShardPlan { selection, suites: build.suites() }).collect())
}

/// Checks every number of shards, because the variable changes without a pull request.
pub(super) fn run() -> Result<()> {
  let workspace = Workspace::read()?;
  for count in ShardCount::ALL {
    checked_split(&workspace, count)?;
  }
  Ok(())
}

/// Reads `K/N`: shard K of N.
pub(super) fn parse_shard(part: &str) -> Result<(Shard, ShardCount)> {
  let parsed = part.split_once('/').and_then(|(shard, count)| {
    let count = ShardCount::of(count.parse().ok()?)?;
    Some((Shard::of(shard.parse().ok()?, count)?, count))
  });
  // A number has one form: `parse` also takes `+1` and `01`.
  parsed.filter(|(shard, count)| part == format!("{}/{}", shard.number(), count.number())).ok_or_else(|| {
    let counts = ShardCount::ALL.map(|count| count.number().to_string()).join(", ");
    format!("shard {part:?} is not K/N with N one of {counts} and K from 1 to N")
  })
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
  shard == Shard::FIRST && (scope_mode != "selected" || packages.is_empty() || packages.contains(&"fraktor-actor"))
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

/// The parts of a split with `count` shards, first shard 1. Compiles nothing.
pub(super) fn plans(count: ShardCount) -> Result<Vec<ShardPlan>> {
  checked_split(&Workspace::read()?, count)
}

/// Checks the split and builds what the shard has to build and does not run.
pub(super) fn prepare(shard: Shard, count: ShardCount) -> Result<ShardPlan> {
  let plan = plans(count)?.into_iter().zip(shards(count)).find(|(_, of)| *of == shard);
  if shard == Shard::FIRST {
    let mut examples = owned(EXAMPLES);
    examples.push("--locked".to_owned());
    succeed(cargo(&examples), "cargo build --lib --examples")?;
  }
  plan.map(|(plan, _)| plan).ok_or_else(|| format!("no plan of shard {}", shard.number()))
}

/// The parts of `check-tests-workspace` with `size` shards, first shard 1. Compiles nothing.
pub(super) fn workspace_plans(size: MatrixSize) -> Result<Vec<ShardPlan>> {
  match ShardCount::of(size.number()) {
    | Some(count) => plans(count),
    | None => Ok(vec![whole_workspace()?]),
  }
}

/// The only part when nothing is split: exactly today's build.
fn whole_workspace() -> Result<ShardPlan> {
  Ok(ShardPlan { selection: owned(&["--workspace"]), suites: graph(&owned(TODAY))?.suites() })
}

/// `prepare` for a shard of `check-tests-workspace`, which may be the only one. `cargo test
/// --workspace` then builds the examples itself.
pub(super) fn prepare_workspace(number: u32, size: MatrixSize) -> Result<ShardPlan> {
  let Some(count) = ShardCount::of(size.number()) else { return whole_workspace() };
  let shard = Shard::of(number, count).ok_or_else(|| format!("no shard {number} of {}", count.number()))?;
  prepare(shard, count)
}

/// Builds and runs one shard. A split that does not match today's build fails the job. It never
/// falls back to another part of all tests: the other shards would not do the same, and the tests
/// between the plans would not run.
pub(super) fn run_shard(part: &str, scope_mode: &str, packages: &str) -> Result<()> {
  let (shard, count) = parse_shard(part)?;
  let ShardPlan { selection, suites } = prepare(shard, count)?;
  if selection.is_empty() {
    println!("merge-group shard {part}: no test executable");
  } else {
    let mut list = cargo(&nextest_list_args(&selection));
    list.stderr(Stdio::inherit());
    let (listed, tests) = listed_suites(&output(list, "cargo nextest list")?)?;
    check_listed(&suites, &listed)?;
    println!("merge-group shard {part}: {} test executables, {tests} tests", listed.len());
    succeed(cargo(&nextest_run_args(&selection, scope_mode, packages)), &format!("merge-group shard {part}"))?;
  }
  if needs_feature_tests(shard, scope_mode, packages) {
    succeed(cargo(PORT_CONTRACT), "merge-group tokio tests")?;
    succeed(cargo(TRACING), "merge-group tracing tests")?;
  }
  Ok(())
}
