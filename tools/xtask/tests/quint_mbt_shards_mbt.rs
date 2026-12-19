// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/quint_mbt_shards.qnt` states through the real `quint-mbt-shards` binary, each in
//! a fresh directory with its `mbt-replays/`, a `cargo` that prints the package targets and a
//! `python3` that records each command and fails the one the state names.
use std::{
  collections::BTreeSet,
  fs,
  os::unix::fs::PermissionsExt,
  path::Path,
  process::{Command, Output},
};

use quint_mbt_shards_domain::{place, runs_on, Package, Registration, Target};
use serde_json::{json, Value};

const BIN: &str = env!("CARGO_BIN_EXE_quint-mbt-shards");

/// One target that one command names: step, package, library or integration test, target.
type Pick = (String, String, bool, String);

fn package_of(unit: &str) -> &'static str {
  match unit {
    | "testkit" => "fraktor-testkit",
    | "actor" => "fraktor-actor",
    | "other" => "fraktor-testkit-typed",
    | other => panic!("unknown unit {other}"),
  }
}

fn unit_of(package: &str) -> &'static str {
  match package {
    | "fraktor-testkit" => "testkit",
    | "fraktor-actor" => "actor",
    | other => panic!("a command names package {other}"),
  }
}

fn script(path: &Path, text: &str) {
  fs::write(path, format!("#!/bin/sh\n{text}")).unwrap();
  fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

/// The registrations, the targets `cargo metadata` reports for them and the two fake tools.
fn workspace(dir: &Path, regs: &[Value], failing: i64) {
  fs::create_dir_all(dir.join("mbt-replays")).unwrap();
  fs::create_dir_all(dir.join("bin")).unwrap();
  let mut packages: Vec<Value> = ["testkit", "actor", "other"]
    .iter()
    .map(|unit| json!({ "name": package_of(unit), "targets": [{ "name": "tool", "kind": ["bin"] }] }))
    .collect();
  for reg in regs {
    let id = reg["id"].as_i64().unwrap();
    let unit = reg["unit"].as_str().unwrap();
    let name = reg["name"].as_str().unwrap();
    let mut row = json!({ "job": "quint", "step": reg["step"], "target": name, "test": format!("t{id}") });
    if reg["manifest"].as_bool().unwrap() {
      row["manifest"] = json!("tools/kernel-source-tests/Cargo.toml");
    } else {
      row["package"] = json!(package_of(unit));
      let kind = reg["kind"].as_str().unwrap();
      if kind != "absent" {
        let index = ["testkit", "actor", "other"].iter().position(|u| *u == unit).unwrap();
        packages[index]["targets"].as_array_mut().unwrap().push(json!({ "name": name, "kind": [kind] }));
      }
    }
    fs::write(dir.join(format!("mbt-replays/r{id}.json")), row.to_string()).unwrap();
  }
  let other_job = json!({ "job": "check", "step": "x", "target": "gone", "test": "t", "package": "fraktor-actor" });
  fs::write(dir.join("mbt-replays/other-job.json"), other_job.to_string()).unwrap();
  fs::write(dir.join("metadata.json"), json!({ "packages": packages }).to_string()).unwrap();
  script(
    &dir.join("bin/cargo"),
    &format!("[ \"$1\" = metadata ] || exit 99\ncat '{}'\n", dir.join("metadata.json").display()),
  );
  script(
    &dir.join("bin/python3"),
    &format!(
      "printf '%s\\t' \"$@\" >> '{log}'\nprintf '\\n' >> '{log}'\n[ \"$(wc -l < '{log}')\" -eq {fail} ] && exit 1\nexit 0\n",
      log = dir.join("calls.log").display(),
      fail = failing + 1,
    ),
  );
}

fn binary(dir: &Path, mode: &str, shard: i64, shards: i64) -> Output {
  Command::new(BIN)
    .current_dir(dir)
    .env("PATH", format!("{}:/usr/bin:/bin", dir.join("bin").display()))
    .env("QUINT_SHARD", shard.to_string())
    .env("QUINT_SHARDS", shards.to_string())
    .arg(mode)
    .output()
    .unwrap()
}

/// The targets of one command line, `None` for the kernel command.
fn picks_of(args: &[&str], libs: &[(String, String)]) -> Option<Vec<Pick>> {
  if args.contains(&"--manifest-path") {
    return None;
  }
  let after = |flag: &str| args.iter().position(|a| *a == flag).map(|i| args[i + 1].to_string());
  let step = after("--step").unwrap();
  let package = after("-p").unwrap();
  let unit = unit_of(&package).to_string();
  if args.contains(&"--lib") {
    let name = libs.iter().find(|(p, _)| *p == package).unwrap().1.clone();
    return Some(vec![(step, unit, true, name)]);
  }
  let names = args.windows(2).filter(|w| w[0] == "--test").map(|w| w[1].to_string());
  Some(names.map(|name| (step.clone(), unit.clone(), false, name)).collect())
}

fn expected_picks(state: &Value) -> Vec<Pick> {
  let pick = |p: &Value| {
    let text = |key: &str| p[key].as_str().unwrap().to_string();
    (text("step"), text("unit"), p["lib"].as_bool().unwrap(), text("name"))
  };
  let mut picks: Vec<Pick> = state["picks"].as_array().unwrap().iter().map(pick).collect();
  picks.sort();
  picks
}

fn domain_agrees(state: &Value, regs: &[Value], shard: i64, want: &[Pick]) -> bool {
  if state["exit"] == 1 && state["ran"] == 0 {
    return true;
  }
  regs.iter().all(|reg| {
    let unit = match reg["unit"].as_str().unwrap() {
      | "testkit" => Some(Package::Testkit),
      | "actor" => Some(Package::Actor),
      | _ => None,
    };
    let target = match reg["kind"].as_str().unwrap() {
      | "lib" => Target::Lib,
      | "test" => Target::Test,
      | _ => Target::Absent,
    };
    let manifest = reg["manifest"].as_bool().unwrap();
    let placement = place(Registration { by_manifest: manifest, unit, target });
    let picked = want.iter().any(|p| p.3 == reg["name"].as_str().unwrap() && p.0 == reg["step"].as_str().unwrap());
    manifest || runs_on(placement, u32::try_from(shard).unwrap()) == picked
  })
}

/// Mutates the input of state `at` the way `name` says.
fn mutate(state: &mut Value, regs: &mut [Value], name: &str) {
  match name {
    | "accepts_shard_four" => state["shard"] = json!(3),
    | "accepts_missing_target" => {
      for reg in regs.iter_mut().filter(|r| r["kind"] == "absent") {
        reg["kind"] = json!("test");
      }
    },
    | "runs_after_failure" => state["failing"] = json!(-1),
    | "suite_in_two_shards" => {
      for reg in regs.iter_mut().filter(|r| r["name"] == "ask") {
        reg["unit"] = json!("testkit");
      }
    },
    | other => panic!("unknown mutant {other}"),
  }
}

/// The first state whose observation differs, with the differing fields.
fn replay(mutation: Option<(usize, &str)>) -> Result<(), (usize, Vec<&'static str>)> {
  let states: Vec<Value> = serde_json::from_str(include_str!("quint_mbt_shards.json")).unwrap();
  assert_eq!(states.len(), 12);
  for (step, expected) in states.iter().enumerate() {
    let mut input = expected.clone();
    let mut regs: Vec<Value> = expected["regs"].as_array().unwrap().clone();
    if let Some((at, name)) = mutation.filter(|(at, _)| *at == step) {
      mutate(&mut input, &mut regs, name);
      assert_eq!(at, step);
    }
    let (shard, shards) = (input["shard"].as_i64().unwrap(), input["shards"].as_i64().unwrap());
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path(), &regs, input["failing"].as_i64().unwrap());
    let libs: Vec<(String, String)> = regs
      .iter()
      .filter(|r| r["kind"] == "lib" && !r["manifest"].as_bool().unwrap())
      .map(|r| (package_of(r["unit"].as_str().unwrap()).to_string(), r["name"].as_str().unwrap().to_string()))
      .collect();
    let plan = binary(dir.path(), "plan", shard, shards);
    let lines: Vec<String> = String::from_utf8(plan.stdout).unwrap().lines().map(str::to_string).collect();
    let run = binary(dir.path(), "run", shard, shards);
    let calls = fs::read_to_string(dir.path().join("calls.log")).unwrap_or_default();
    let mut picks = Vec::new();
    let mut commands = 0;
    for line in &lines {
      commands += 1;
      let args: Vec<&str> = line.split(' ').collect();
      if let Some(found) = picks_of(&args, &libs) {
        picks.extend(found);
      }
    }
    let unique: BTreeSet<Pick> = picks.iter().cloned().collect();
    let mut diverged = Vec::new();
    if i64::from(run.status.code().unwrap()) != expected["exit"].as_i64().unwrap() {
      diverged.push("exit");
    }
    if i64::try_from(calls.lines().count()).unwrap() != expected["ran"].as_i64().unwrap() {
      diverged.push("ran");
    }
    if commands != expected["commands"].as_i64().unwrap() {
      diverged.push("commands");
    }
    // `run` runs a prefix of the commands `plan` prints, in the same order.
    if calls.lines().zip(&lines).any(|(call, line)| call.trim_end_matches('\t').replace('\t', " ") != *line) {
      diverged.push("order");
    }
    let want = expected_picks(expected);
    if unique.iter().cloned().collect::<Vec<_>>() != want {
      diverged.push("picks");
    }
    if unique.len() != picks.len() {
      diverged.push("duplicate");
    }
    if !domain_agrees(expected, &regs, shard, &want) {
      diverged.push("domain");
    }
    if !diverged.is_empty() {
      return Err((step, diverged));
    }
  }
  Ok(())
}

#[test]
fn quint_mbt_shards_replays() {
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_quint_mbt_shards_mutants() {
  for (mutant, expected) in [
    ((7, "accepts_shard_four"), (7, vec!["exit", "ran", "commands", "picks"])),
    ((5, "accepts_missing_target"), (5, vec!["exit", "ran", "commands", "picks"])),
    ((10, "runs_after_failure"), (10, vec!["exit", "ran"])),
    ((2, "suite_in_two_shards"), (2, vec!["ran", "commands", "picks", "domain"])),
  ] {
    assert_eq!(replay(Some(mutant)), Err(expected), "mutant {mutant:?}");
  }
}

#[test]
fn rejects_usage_errors_without_running_anything() {
  let dir = tempfile::tempdir().unwrap();
  workspace(dir.path(), &[], -1);
  for args in [&[][..], &["build"][..], &["run", "extra"][..]] {
    let output = Command::new(BIN)
      .current_dir(dir.path())
      .env("PATH", format!("{}:/usr/bin:/bin", dir.path().join("bin").display()))
      .env("QUINT_SHARD", "1")
      .env("QUINT_SHARDS", "3")
      .args(args)
      .output()
      .unwrap();
    assert_eq!(output.status.code(), Some(2), "{args:?}");
    assert_eq!(
      String::from_utf8_lossy(&output.stderr),
      "quint-mbt-shards: usage: quint-mbt-shards plan | run | check-selection\n"
    );
    assert!(!dir.path().join("calls.log").exists(), "{args:?}");
  }
}

#[test]
fn check_selection_runs_the_selection_check_of_the_shard() {
  let dir = tempfile::tempdir().unwrap();
  workspace(dir.path(), &[], -1);
  let output = binary(dir.path(), "check-selection", 2, 3);
  assert_eq!(output.status.code(), Some(0));
  assert_eq!(
    fs::read_to_string(dir.path().join("calls.log")).unwrap(),
    "scripts/mbt_test_selection.py\t--job\tquint\tcheck\t--shard\t2/3\t--unit-owner\tfraktor-actor=3\t--unit-owner\tfraktor-testkit=1\t\n"
  );
}

#[test]
fn rejects_a_shard_written_otherwise() {
  let dir = tempfile::tempdir().unwrap();
  workspace(dir.path(), &[], -1);
  for (shard, shards) in [("01", "3"), ("1", "03"), ("", "3"), ("1", "")] {
    let output = Command::new(BIN)
      .current_dir(dir.path())
      .env("PATH", format!("{}:/usr/bin:/bin", dir.path().join("bin").display()))
      .env("QUINT_SHARD", shard)
      .env("QUINT_SHARDS", shards)
      .arg("run")
      .output()
      .unwrap();
    assert_eq!(output.status.code(), Some(1), "{shard}/{shards}");
    assert_eq!(
      String::from_utf8_lossy(&output.stderr),
      format!("QUINT_SHARD and QUINT_SHARDS must name one of the 3 shards (got '{shard}' and '{shards}')\n")
    );
    assert!(!dir.path().join("calls.log").exists());
  }
}
