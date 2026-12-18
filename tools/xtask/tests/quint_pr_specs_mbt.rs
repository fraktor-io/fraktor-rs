// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/quint_pr_specs.qnt` states through the real `quint-pr-specs` binary, each in a
//! fresh git repository whose `scripts/quint-check-specs.sh` records the specs it is given.
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use quint_pr_specs_domain::{verdict, Change, Verdict};
use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_quint-pr-specs");

/// The file a Quint `place` stands for.
fn path_of(place: &str, id: i64) -> String {
  match place {
    | "spec" => format!("crates/c{id}/specs/s{id}.qnt"),
    | "nested" => format!("crates/c{id}/specs/sub/s{id}.qnt"),
    | "tools" => format!("tools/t{id}/specs/s{id}.qnt"),
    | "hidden" => format!("crates/c{id}/specs/.s{id}.qnt"),
    | "other" => format!("crates/c{id}/specs/s{id}.json"),
    | other => panic!("unknown place {other}"),
  }
}

/// git with no user, system or global configuration, so hooks and signing never apply.
fn git(dir: &Path, args: &[&str]) {
  let status = Command::new("git")
    .current_dir(dir)
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .args(["-c", "user.name=replay", "-c", "user.email=replay@example.invalid", "-c", "commit.gpgsign=false"])
    .args(args)
    .status()
    .unwrap();
  assert!(status.success(), "git {args:?}");
}

fn write(dir: &Path, path: &str, text: &str) {
  let file = dir.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

/// A base commit and a head commit holding the pull request's `changes`: a present file is
/// modified (even `id`) or added (odd `id`), and an absent one is deleted.
fn repository(dir: &Path, changes: &[(String, i64, bool)], script_ok: bool) {
  git(dir, &["init", "-q"]);
  write(
    dir,
    "scripts/quint-check-specs.sh",
    &format!("printf '%s\\n' \"$@\" > ran.txt\nexit {}\n", if script_ok { 0 } else { 1 }),
  );
  for (path, id, present) in changes {
    if !present || id % 2 == 0 {
      write(dir, path, "base\n");
    }
  }
  git(dir, &["add", "-A"]);
  git(dir, &["commit", "-q", "-m", "base"]);
  for (path, id, present) in changes {
    if *present {
      write(dir, path, &format!("head {id}\n"));
    } else {
      fs::remove_file(dir.join(path)).unwrap();
    }
  }
  git(dir, &["add", "-A"]);
  git(dir, &["commit", "-q", "--allow-empty", "-m", "head"]);
}

fn run(dir: &Path, base: &str) -> Output {
  Command::new(BIN)
    .current_dir(dir)
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .args(["--base", base])
    .output()
    .unwrap()
}

/// The first state whose observation differs, with the differing fields.
fn replay(mutation: Option<(usize, &str)>) -> Result<(), (usize, Vec<&'static str>)> {
  let states: Vec<Value> = serde_json::from_str(include_str!("quint_pr_specs.json")).unwrap();
  assert_eq!(states.len(), 11);
  for (step, expected) in states.iter().enumerate() {
    let mut base = expected["base"].as_bool().unwrap();
    let mut script_ok = expected["script_ok"].as_bool().unwrap();
    let mut changes: Vec<(String, i64, bool)> = expected["changes"]
      .as_array()
      .unwrap()
      .iter()
      .map(|c| (c["place"].as_str().unwrap().to_string(), c["id"].as_i64().unwrap(), c["present"].as_bool().unwrap()))
      .collect();
    match mutation {
      | Some((at, "delete")) if at == step => changes[0].2 = false,
      | Some((at, "flatten" | "unhide" | "into_crates")) if at == step => changes[0].0 = "spec".into(),
      | Some((at, "drop_last_spec")) if at == step => changes[4].0 = "other".into(),
      | Some((at, "pass")) if at == step => script_ok = true,
      | Some((at, "readable")) if at == step => base = true,
      | _ => {},
    }
    let files: Vec<(String, i64, bool)> =
      changes.iter().map(|(place, id, present)| (path_of(place, *id), *id, *present)).collect();
    let dir = tempfile::tempdir().unwrap();
    repository(dir.path(), &files, script_ok);
    let output = run(dir.path(), if base { "HEAD^1" } else { "refs/heads/no-such-base" });
    let exit = i64::from(output.status.code().unwrap());
    let given = fs::read_to_string(dir.path().join("ran.txt")).ok();
    let mut checked: Vec<i64> = given
      .iter()
      .flat_map(|text| text.lines())
      .map(|line| files.iter().find(|(path, ..)| path == line).unwrap_or_else(|| panic!("step {step}: {line}")).1)
      .collect();
    checked.sort_unstable();
    let want: Vec<i64> = expected["checked"].as_array().unwrap().iter().map(|id| id.as_i64().unwrap()).collect();
    let mut diverged = Vec::new();
    if exit != expected["exit"].as_i64().unwrap() {
      diverged.push("exit");
    }
    if given.is_some() != expected["ran"].as_bool().unwrap() {
      diverged.push("ran");
    }
    if checked != want {
      diverged.push("checked");
    }
    // The domain decision alone must agree with the spec for every change of a readable diff.
    if expected["base"].as_bool().unwrap()
      && changes.iter().any(|(place, id, present)| {
        (verdict(Change { crate_spec: place == "spec", present: *present }) == Verdict::Check) != want.contains(id)
      })
    {
      diverged.push("domain");
    }
    if !diverged.is_empty() {
      return Err((step, diverged));
    }
  }
  Ok(())
}

#[test]
fn quint_pr_specs_replays() {
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_quint_pr_specs_mutants() {
  let selection = vec!["ran", "checked", "domain"];
  for (mutant, expected) in [
    ((2, "delete"), (2, selection.clone())),
    ((4, "flatten"), (4, selection.clone())),
    ((5, "into_crates"), (5, selection.clone())),
    ((6, "unhide"), (6, selection)),
    ((7, "drop_last_spec"), (7, vec!["checked", "domain"])),
    ((8, "pass"), (8, vec!["exit"])),
    ((9, "readable"), (9, vec!["exit", "ran", "checked"])),
  ] {
    assert_eq!(replay(Some(mutant)), Err(expected), "mutant {mutant:?}");
  }
}

#[test]
fn rejects_usage_errors_without_running_the_script() {
  let dir = tempfile::tempdir().unwrap();
  repository(dir.path(), &[(path_of("spec", 0), 0, true)], true);
  for args in [&[][..], &["--base"][..], &["--from", "HEAD^1"][..], &["--base", "HEAD^1", "extra"][..]] {
    let output = Command::new(BIN).current_dir(dir.path()).args(args).output().unwrap();
    assert_eq!(output.status.code(), Some(2), "{args:?}");
    assert_eq!(String::from_utf8_lossy(&output.stderr), "quint-pr-specs: usage: quint-pr-specs --base <rev>\n");
    assert!(!dir.path().join("ran.txt").exists(), "{args:?}");
  }
}
