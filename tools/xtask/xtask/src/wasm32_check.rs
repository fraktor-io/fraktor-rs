// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm32-check [--plan]`: gives every workspace package and feature mode one verdict and
//! compiles each package that must check for `wasm32-unknown-unknown` (#1711). The packages are
//! the `workspace_members` of `cargo metadata`, so a new member gets a verdict without a list to
//! edit. The decision is `wasm32_check_domain::verdict`; `--plan` prints the verdicts and compiles
//! nothing.
use std::{
  collections::{BTreeMap, BTreeSet},
  env,
  process::{self, Command},
};

use serde_json::Value;
use wasm32_check_domain::{cause, role, verdict, Mode, Package, Verdict};

const TARGET: &str = "wasm32-unknown-unknown";
const MODES: [Mode; 2] = [Mode::NoDefault, Mode::Default];

struct Pair {
  name: String,
  mode: Mode,
  verdict: Verdict,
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

/// The default features turn on `std`, following the features they turn on in turn.
fn std_default(features: &Value) -> bool {
  let mut seen = BTreeSet::new();
  let mut pending = vec!["default"];
  while let Some(feature) = pending.pop() {
    if !seen.insert(feature) {
      continue;
    }
    for entry in features[feature].as_array().into_iter().flatten().filter_map(Value::as_str) {
      if features.get(entry).is_some() {
        pending.push(entry);
      }
    }
  }
  seen.contains("std")
}

/// Every workspace member and mode with its verdict, sorted by name.
fn plan() -> Result<Vec<Pair>, String> {
  let raw = output(cargo().args(["metadata", "--format-version", "1", "--no-deps", "--locked"]), "cargo metadata")?;
  let doc: Value = serde_json::from_str(&raw).map_err(|e| format!("cargo metadata: {e}"))?;
  let members: BTreeSet<&str> =
    doc["workspace_members"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
  let mut packages = BTreeMap::new();
  for package in doc["packages"].as_array().into_iter().flatten() {
    if members.contains(package["id"].as_str().unwrap_or_default()) {
      let name = package["name"].as_str().ok_or("cargo metadata: a package without a name")?;
      packages.insert(name.to_string(), std_default(&package["features"]));
    }
  }
  let mut pairs = vec![];
  for (name, std_default) in packages {
    for mode in MODES {
      let verdict = verdict(Package { role: role(&name), mode, std_default });
      pairs.push(Pair { name: name.clone(), mode, verdict });
    }
  }
  Ok(pairs)
}

/// What the dependency graph of an excluded pair on wasm32 says fails it, for the report.
fn cause_text(pair: &Pair) -> Result<Option<&'static str>, String> {
  let mut tree = cargo();
  tree.args(["tree", "--locked", "-p", &pair.name, "--target", TARGET, "-e", "normal", "--prefix", "none"]);
  tree.args(["-f", "{p}|{f}"]).args(mode_args(pair.mode));
  let raw = output(&mut tree, &format!("cargo tree -p {}", pair.name))?;
  let (mut adaptor_std, mut tokio_net) = (false, false);
  for line in raw.lines() {
    let Some((package, features)) = line.split_once('|') else { continue };
    match package.split_whitespace().next() {
      | Some("fraktor-actor-adaptor-std") => adaptor_std = true,
      | Some("tokio") => tokio_net |= features.split([',', ' ']).any(|feature| feature == "net"),
      | _ => {},
    }
  }
  Ok(cause(adaptor_std, tokio_net).map(|cause| cause.text()))
}

fn report(pair: &Pair) -> Result<(), String> {
  let head = format!("{} {}", pair.name, pair.mode.code());
  match pair.verdict {
    | Verdict::Check => println!("{head}: check"),
    | Verdict::Exclude(reason) => match cause_text(pair)? {
      | Some(cause) => println!("{head}: excluded {} ({cause})", reason.code()),
      | None => println!("{head}: excluded {}", reason.code()),
    },
    | Verdict::Unclassified => eprintln!("{head}: unclassified"),
  }
  Ok(())
}

fn compiles(pair: &Pair) -> Result<bool, String> {
  let mut check = cargo();
  check.args(["check", "--locked", "-j2", "-p", &pair.name, "--target", TARGET]).args(mode_args(pair.mode));
  let status = check.status().map_err(|e| format!("cargo check -p {}: {e}", pair.name))?;
  Ok(status.success())
}

fn run(compile: bool) -> Result<(), String> {
  let pairs = plan()?;
  for pair in &pairs {
    report(pair)?;
  }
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
