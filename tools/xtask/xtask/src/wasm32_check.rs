// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm32-check [--plan] [-p <package>...]`: gives every workspace package (or the
//! selected packages) and feature mode one verdict for `wasm32-unknown-unknown`, prints it, and
//! unless `--plan` is given runs `cargo check` for each pair that must check (#1711). The packages
//! are the `workspace_members` of `cargo metadata`, so a new member gets a verdict without a list
//! to edit, and what each mode brings in is read from `cargo tree` on wasm32. The decision is
//! `wasm32_check_domain::verdict`.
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
  hosts:   Vec<String>,
  cause:   Option<Cause>,
}

/// What the normal dependency graph of one package and mode holds on wasm32.
struct Graph {
  /// The packages other than the root whose role is a host adaptor.
  hosts:     Vec<String>,
  getrandom: bool,
  mio:       bool,
  zstd_sys:  bool,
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
  tree.args(["tree", "--color", "never"]);
  tree.args(["--locked", "-p", name, "--target", TARGET, "-e", "normal", "--prefix", "none", "-f", "{p}"]);
  let raw = output(tree.args(mode_args(mode)), &format!("cargo tree -p {name}"))?;
  let mut graph = Graph { hosts: vec![], getrandom: false, mio: false, zstd_sys: false };
  for package in raw.lines().filter_map(|line| line.split_whitespace().next()) {
    if package != name && role(package) == Some(Role::HostAdaptor) && !graph.hosts.iter().any(|h| h == package) {
      graph.hosts.push(package.to_string());
    }
    graph.getrandom |= package == "getrandom";
    graph.mio |= package == "mio";
    graph.zstd_sys |= package == "zstd-sys";
  }
  graph.hosts.sort();
  Ok(graph)
}

fn selected_members(filter: &[String]) -> Result<Vec<String>, String> {
  let all = members()?;
  if filter.is_empty() {
    return Ok(all);
  }
  for name in filter {
    if !all.iter().any(|member| member == name) {
      return Err(format!("wasm32-check: unknown workspace package {name}"));
    }
  }
  Ok(all.into_iter().filter(|member| filter.iter().any(|name| name == member)).collect())
}

/// Every selected workspace member and mode with its verdict, sorted by name.
fn plan(filter: &[String]) -> Result<Vec<Pair>, String> {
  let mut pairs = vec![];
  for name in selected_members(filter)? {
    for mode in MODES {
      let graph = graph(&name, mode)?;
      let verdict = verdict(Package {
        role: role(&name),
        mode,
        reaches_host: !graph.hosts.is_empty(),
        reaches_native_c: graph.zstd_sys,
      });
      let cause = cause(graph.getrandom, graph.mio, graph.zstd_sys);
      pairs.push(Pair { name: name.clone(), mode, verdict, hosts: graph.hosts, cause });
    }
  }
  Ok(pairs)
}

/// What the graph of an excluded pair holds: the host adaptors it reaches and the package that
/// fails on wasm32, if any.
fn details(pair: &Pair) -> String {
  let mut parts = vec![];
  if !pair.hosts.is_empty() {
    parts.push(format!("reaches {}", pair.hosts.join(", ")));
  }
  parts.extend(pair.cause.map(|cause| cause.text().to_string()));
  if parts.is_empty() {
    String::new()
  } else {
    format!(" ({})", parts.join("; "))
  }
}

fn report(pair: &Pair) {
  let head = format!("{} {}", pair.name, pair.mode.code());
  match pair.verdict {
    | Verdict::Check => println!("{head}: check"),
    | Verdict::Exclude(reason) => println!("{head}: excluded {}{}", reason.code(), details(pair)),
    | Verdict::Unclassified => eprintln!("{head}: unclassified"),
  }
}

fn check(pair: &Pair) -> Result<(), String> {
  let mut command = cargo();
  command.args(["check", "-j2", "--locked", "-p", &pair.name, "--target", TARGET]);
  command.args(mode_args(pair.mode));
  let what = format!("wasm32-check: {} {} failed cargo check for {TARGET}", pair.name, pair.mode.code());
  output(&mut command, &what)?;
  Ok(())
}

fn parse_args(args: &[String]) -> Result<(bool, Vec<String>), String> {
  const USAGE: &str = "expected wasm32-check [--plan] [-p <package>...]";
  let mut plan_only = false;
  let mut packages = vec![];
  let mut it = args.iter();
  while let Some(arg) = it.next() {
    match arg.as_str() {
      | "--plan" => plan_only = true,
      | "-p" | "--package" => {
        let Some(pkg) = it.next().filter(|s| !s.is_empty() && !s.starts_with('-')) else {
          return Err(USAGE.into());
        };
        packages.push(pkg.clone());
      },
      | flag => {
        if let Some(pkg) = flag.strip_prefix("--package=").filter(|s| !s.is_empty() && !s.starts_with('-')) {
          packages.push(pkg.to_string());
        } else {
          return Err(USAGE.into());
        }
      },
    }
  }
  Ok((plan_only, packages))
}

fn run(plan_only: bool, filter: &[String]) -> Result<(), String> {
  let pairs = plan(filter)?;
  pairs.iter().for_each(report);
  if pairs.iter().any(|pair| pair.verdict == Verdict::Unclassified) {
    return Err("wasm32-check: name each unclassified package after its role (#1711)".into());
  }
  if plan_only {
    return Ok(());
  }
  for pair in pairs.iter().filter(|pair| pair.verdict == Verdict::Check) {
    check(pair)?;
  }
  Ok(())
}

pub(super) fn execute(args: &[String]) {
  let result = parse_args(args).and_then(|(plan_only, filter)| run(plan_only, &filter));
  if let Err(e) = result {
    eprintln!("{e}");
    process::exit(1);
  }
}
