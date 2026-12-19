// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm32-check [--plan]`: gives every workspace package and feature mode one verdict and
//! compiles each package that must check for `wasm32-unknown-unknown` (#1711). The packages are
//! the `workspace_members` of `cargo metadata`, so a new member gets a verdict without a list to
//! edit, and what each mode brings in is read from `cargo tree` on wasm32. The decision is
//! `wasm32_check_domain::verdict`; `--plan` prints the verdicts and compiles nothing.
use std::{
  collections::BTreeMap,
  env,
  process::{self, Command},
};

use serde_json::Value;
use wasm32_check_domain::{cause, role, verdict, Cause, Mode, Package, Role, Verdict};

const TARGET: &str = "wasm32-unknown-unknown";
const MODES: [Mode; 2] = [Mode::NoDefault, Mode::Default];

struct Pair {
  name:    String,
  mode:    Mode,
  verdict: Verdict,
  cause:   Option<Cause>,
}

/// What the normal dependency graph of one package and mode holds on wasm32.
struct Graph {
  host:      bool,
  getrandom: bool,
  mio:       bool,
}

fn cargo() -> Command {
  Command::new(env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
}

fn mode_args(mode: Mode) -> &'static [&'static str] {
  match mode {
    | Mode::NoDefault => &["--no-default-features"],
    | Mode::Default => &[],
  }
}

fn output(command: &mut Command, what: &str) -> Result<String, String> {
  let output = command.output().map_err(|e| format!("{what}: {e}"))?;
  if !output.status.success() {
    return Err(format!("{what}: {}", String::from_utf8_lossy(&output.stderr)));
  }
  String::from_utf8(output.stdout).map_err(|e| format!("{what}: {e}"))
}

/// The names of the workspace members. Missing keys, a member that no package matches, or an empty
/// workspace fail instead of checking nothing.
fn members() -> Result<Vec<String>, String> {
  let raw = output(cargo().args(["metadata", "--format-version", "1", "--no-deps", "--locked"]), "cargo metadata")?;
  let doc: Value = serde_json::from_str(&raw).map_err(|e| format!("cargo metadata: {e}"))?;
  let ids = doc["workspace_members"].as_array().ok_or("cargo metadata: no workspace_members")?;
  let packages = doc["packages"].as_array().ok_or("cargo metadata: no packages")?;
  let mut names = BTreeMap::new();
  for package in packages {
    let id = package["id"].as_str().ok_or("cargo metadata: a package without an id")?;
    let name = package["name"].as_str().ok_or("cargo metadata: a package without a name")?;
    names.insert(id, name);
  }
  let mut members = vec![];
  for id in ids {
    let id = id.as_str().ok_or("cargo metadata: a workspace member that is not a string")?;
    let name = names.get(id).ok_or_else(|| format!("cargo metadata: no package for member {id}"))?;
    members.push(name.to_string());
  }
  if members.is_empty() {
    return Err("cargo metadata: the workspace has no members".into());
  }
  members.sort();
  Ok(members)
}

/// Reads the dependency graph of one package and mode on wasm32 from `cargo tree`.
fn graph(name: &str, mode: Mode) -> Result<Graph, String> {
  let mut tree = cargo();
  tree.args(["tree", "--locked", "-p", name, "--target", TARGET, "-e", "normal", "--prefix", "none", "-f", "{p}"]);
  let raw = output(tree.args(mode_args(mode)), &format!("cargo tree -p {name}"))?;
  let mut graph = Graph { host: false, getrandom: false, mio: false };
  for package in raw.lines().filter_map(|line| line.split_whitespace().next()) {
    graph.host |= package != name && role(package) == Some(Role::HostAdaptor);
    graph.getrandom |= package == "getrandom";
    graph.mio |= package == "mio";
  }
  Ok(graph)
}

/// Every workspace member and mode with its verdict, sorted by name.
fn plan() -> Result<Vec<Pair>, String> {
  let mut pairs = vec![];
  for name in members()? {
    for mode in MODES {
      let graph = graph(&name, mode)?;
      let verdict = verdict(Package { role: role(&name), mode, reaches_host: graph.host });
      pairs.push(Pair { name: name.clone(), mode, verdict, cause: cause(graph.getrandom, graph.mio) });
    }
  }
  Ok(pairs)
}

fn report(pair: &Pair) {
  let head = format!("{} {}", pair.name, pair.mode.code());
  match (pair.verdict, pair.cause) {
    | (Verdict::Check, _) => println!("{head}: check"),
    | (Verdict::Exclude(reason), Some(cause)) => println!("{head}: excluded {} ({})", reason.code(), cause.text()),
    | (Verdict::Exclude(reason), None) => println!("{head}: excluded {}", reason.code()),
    | (Verdict::Unclassified, _) => eprintln!("{head}: unclassified"),
  }
}

fn compiles(pair: &Pair) -> Result<bool, String> {
  let mut check = cargo();
  check.args(["check", "--locked", "-j2", "-p", &pair.name, "--target", TARGET]).args(mode_args(pair.mode));
  let status = check.status().map_err(|e| format!("cargo check -p {}: {e}", pair.name))?;
  Ok(status.success())
}

fn run(compile: bool) -> Result<(), String> {
  let pairs = plan()?;
  pairs.iter().for_each(report);
  if pairs.iter().any(|pair| pair.verdict == Verdict::Unclassified) {
    return Err("wasm32-check: name each unclassified package after its role (#1711)".into());
  }
  if !compile {
    return Ok(());
  }
  let mut failed = vec![];
  for pair in pairs.iter().filter(|pair| pair.verdict == Verdict::Check) {
    if !compiles(pair)? {
      failed.push(pair);
    }
  }
  for pair in &failed {
    eprintln!("{} {}: does not compile for {TARGET}", pair.name, pair.mode.code());
  }
  if !failed.is_empty() {
    return Err(format!("wasm32-check: {} package modes no longer compile for {TARGET} (#1711)", failed.len()));
  }
  Ok(())
}

pub(super) fn execute(args: &[String]) {
  let result = match args {
    | [] => run(true),
    | [flag] if flag == "--plan" => run(false),
    | _ => Err("expected wasm32-check [--plan]".into()),
  };
  if let Err(e) = result {
    eprintln!("{e}");
    process::exit(1);
  }
}
