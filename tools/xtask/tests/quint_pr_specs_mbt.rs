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
  let mut crate_dirs = std::collections::BTreeSet::new();
  for (path, _, _) in changes {
    if let Some((crate_dir, _)) = path.rsplit_once("/specs/") {
      if crate_dir.starts_with("crates/") {
        crate_dirs.insert(crate_dir.to_owned());
      }
    }
  }
  if crate_dirs.is_empty() {
    crate_dirs.insert("crates/c0".to_owned());
  }
  for (idx, crate_dir) in crate_dirs.iter().enumerate() {
    write(
      dir,
      &format!("{crate_dir}/Cargo.toml"),
      &format!("[package]\nname = \"c{idx}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
    );
    write(dir, &format!("{crate_dir}/src/lib.rs"), "");
  }
  let members: Vec<String> = crate_dirs.iter().map(|d| format!("\"{d}\"")).collect();
  write(dir, "Cargo.toml", &format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", members.join(", ")));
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

#[test]
fn checks_grouped_layout_and_flat_to_grouped_migration() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "scripts/quint-check-specs.sh", "printf '%s\\n' \"$@\" > ran.txt\nexit 0\n");
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/fraktor-actor-kernel\"]\nresolver = \"2\"\n");
  write(
    root,
    "crates/fraktor-actor-kernel/Cargo.toml",
    "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/fraktor-actor-kernel/src/lib.rs", "");
  write(root, "crates/fraktor-actor-kernel/specs/actor.qnt", "base\n");
  git(root, &["add", "-A"]);
  git(root, &["commit", "-q", "-m", "base flat"]);

  // Move crate from flat layout in base to 2-level layout in HEAD.
  fs::remove_dir_all(root.join("crates/fraktor-actor-kernel")).unwrap();
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/actor/kernel\"]\nresolver = \"2\"\n");
  write(
    root,
    "crates/actor/kernel/Cargo.toml",
    "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/actor/kernel/src/lib.rs", "");
  write(root, "crates/actor/kernel/specs/actor.qnt", "head\n");
  git(root, &["add", "-A"]);
  git(root, &["commit", "-q", "-m", "head grouped"]);

  let output = run(root, "HEAD^1");
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(0), "stdout:\n{stdout}\nstderr:\n{stderr}");
  assert!(stdout.contains("quint-pr-specs: crates/fraktor-actor-kernel/specs/actor.qnt is deleted"), "{stdout}");
  assert_eq!(fs::read_to_string(root.join("ran.txt")).unwrap(), "crates/actor/kernel/specs/actor.qnt\n");
}

#[test]
fn reports_deleted_spec_when_nested_crate_removed_under_remaining_parent_crate() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "scripts/quint-check-specs.sh", "printf '%s\\n' \"$@\" > ran.txt\nexit 0\n");
  write(
    root,
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/actor\", \"crates/actor/child\"]\nresolver = \"2\"\n",
  );
  write(
    root,
    "crates/actor/Cargo.toml",
    "[package]\nname = \"fraktor-actor\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/actor/src/lib.rs", "");
  write(
    root,
    "crates/actor/child/Cargo.toml",
    "[package]\nname = \"fraktor-actor-child\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/actor/child/src/lib.rs", "");
  write(root, "crates/actor/child/specs/child.qnt", "base\n");
  git(root, &["add", "-A"]);
  git(root, &["commit", "-q", "-m", "base with parent and nested crate"]);

  // Remove nested crate and its spec while parent crate remains.
  fs::remove_dir_all(root.join("crates/actor/child")).unwrap();
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/actor\"]\nresolver = \"2\"\n");
  git(root, &["add", "-A"]);
  git(root, &["commit", "-q", "-m", "remove nested crate"]);

  let output = run(root, "HEAD^1");
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(0), "stdout:\n{stdout}\nstderr:\n{stderr}");
  assert!(stdout.contains("quint-pr-specs: crates/actor/child/specs/child.qnt is deleted"), "{stdout}");
  assert!(!root.join("ran.txt").exists(), "deleted spec must not run quint-check-specs.sh");
}

#[test]
fn fails_closed_on_hidden_crate_and_zero_crates() {
  // Hidden (unregistered) crate under crates/
  let hidden = tempfile::tempdir().unwrap();
  let root = hidden.path();
  repository(root, &[("crates/actor/kernel/specs/s.qnt".into(), 0, true)], true);
  write(
    root,
    "crates/actor/rogue/Cargo.toml",
    "[package]\nname = \"fraktor-actor-rogue\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/actor/rogue/src/lib.rs", "");
  let out = run(root, "HEAD^1");
  assert_eq!(out.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("crates/actor/rogue/Cargo.toml"), "{stderr}");

  // Zero workspace crates under crates/
  let empty = tempfile::tempdir().unwrap();
  let root = empty.path();
  git(root, &["init", "-q"]);
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"examples\"]\nresolver = \"2\"\n");
  write(root, "examples/Cargo.toml", "[package]\nname = \"ex\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  write(root, "examples/src/lib.rs", "");
  git(root, &["add", "-A"]);
  git(root, &["commit", "-q", "-m", "base"]);
  write(root, "examples/src/lib.rs", "// change\n");
  git(root, &["add", "-A"]);
  git(root, &["commit", "-q", "-m", "head"]);
  let out = run(root, "HEAD^1");
  assert_eq!(out.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("no workspace crates found under crates/"), "{stderr}");
}

#[test]
fn skips_identical_crate_move_and_checks_modified_or_relocated_specs() {
  let setup_base = |root: &Path| {
    git(root, &["init", "-q"]);
    write(root, "scripts/quint-check-specs.sh", "printf '%s\\n' \"$@\" > ran.txt\nexit 0\n");
    write(
      root,
      "Cargo.toml",
      "[workspace]\nmembers = [\"crates/fraktor-actor-kernel\", \"crates/fraktor-actor-port\"]\nresolver = \"2\"\n",
    );
    write(
      root,
      "crates/fraktor-actor-kernel/Cargo.toml",
      "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    );
    write(root, "crates/fraktor-actor-kernel/src/lib.rs", "");
    write(root, "crates/fraktor-actor-kernel/specs/actor.qnt", "module actor {}\n");
    write(
      root,
      "crates/fraktor-actor-port/Cargo.toml",
      "[package]\nname = \"fraktor-actor-port\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    );
    write(root, "crates/fraktor-actor-port/src/lib.rs", "");
    git(root, &["add", "-A"]);
    git(root, &["commit", "-q", "-m", "base"]);
  };

  // 1. Crate move with identical bytes -> skipped.
  let dir = tempfile::tempdir().unwrap();
  setup_base(dir.path());
  fs::remove_dir_all(dir.path().join("crates/fraktor-actor-kernel")).unwrap();
  fs::remove_dir_all(dir.path().join("crates/fraktor-actor-port")).unwrap();
  write(
    dir.path(),
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/actor/kernel\", \"crates/actor/port\"]\nresolver = \"2\"\n",
  );
  write(
    dir.path(),
    "crates/actor/kernel/Cargo.toml",
    "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(dir.path(), "crates/actor/kernel/src/lib.rs", "");
  write(dir.path(), "crates/actor/kernel/specs/actor.qnt", "module actor {}\n");
  write(
    dir.path(),
    "crates/actor/port/Cargo.toml",
    "[package]\nname = \"fraktor-actor-port\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(dir.path(), "crates/actor/port/src/lib.rs", "");
  git(dir.path(), &["add", "-A"]);
  git(dir.path(), &["commit", "-q", "-m", "move crates unchanged"]);

  let out = run(dir.path(), "HEAD^1");
  let stdout = String::from_utf8_lossy(&out.stdout);
  assert_eq!(out.status.code(), Some(0), "stdout:\n{stdout}\nstderr:\n{}", String::from_utf8_lossy(&out.stderr));
  assert!(stdout.contains("quint-pr-specs: skipped 1 spec(s) moved with their crate"), "{stdout}");
  assert!(!dir.path().join("ran.txt").exists(), "identical crate-moved spec must be skipped");

  // 2. Same crate move with 1 changed byte -> checked.
  let dir = tempfile::tempdir().unwrap();
  setup_base(dir.path());
  fs::remove_dir_all(dir.path().join("crates/fraktor-actor-kernel")).unwrap();
  write(
    dir.path(),
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/actor/kernel\", \"crates/fraktor-actor-port\"]\nresolver = \"2\"\n",
  );
  write(
    dir.path(),
    "crates/actor/kernel/Cargo.toml",
    "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(dir.path(), "crates/actor/kernel/src/lib.rs", "");
  write(dir.path(), "crates/actor/kernel/specs/actor.qnt", "module actor { }\n");
  git(dir.path(), &["add", "-A"]);
  git(dir.path(), &["commit", "-q", "-m", "move crate with 1 byte change"]);

  let out = run(dir.path(), "HEAD^1");
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(fs::read_to_string(dir.path().join("ran.txt")).unwrap(), "crates/actor/kernel/specs/actor.qnt\n");

  // 3. Identical bytes at another path inside the same package -> checked.
  let dir = tempfile::tempdir().unwrap();
  setup_base(dir.path());
  fs::remove_dir_all(dir.path().join("crates/fraktor-actor-kernel")).unwrap();
  write(
    dir.path(),
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/actor/kernel\", \"crates/fraktor-actor-port\"]\nresolver = \"2\"\n",
  );
  write(
    dir.path(),
    "crates/actor/kernel/Cargo.toml",
    "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(dir.path(), "crates/actor/kernel/src/lib.rs", "");
  write(dir.path(), "crates/actor/kernel/specs/renamed.qnt", "module actor {}\n");
  git(dir.path(), &["add", "-A"]);
  git(dir.path(), &["commit", "-q", "-m", "rename spec inside moved crate"]);

  let out = run(dir.path(), "HEAD^1");
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(fs::read_to_string(dir.path().join("ran.txt")).unwrap(), "crates/actor/kernel/specs/renamed.qnt\n");

  // 4. Identical bytes moved to another package -> checked.
  let dir = tempfile::tempdir().unwrap();
  setup_base(dir.path());
  fs::remove_file(dir.path().join("crates/fraktor-actor-kernel/specs/actor.qnt")).unwrap();
  fs::remove_dir_all(dir.path().join("crates/fraktor-actor-port")).unwrap();
  write(
    dir.path(),
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/fraktor-actor-kernel\", \"crates/actor/port\"]\nresolver = \"2\"\n",
  );
  write(
    dir.path(),
    "crates/actor/port/Cargo.toml",
    "[package]\nname = \"fraktor-actor-port\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(dir.path(), "crates/actor/port/src/lib.rs", "");
  write(dir.path(), "crates/actor/port/specs/actor.qnt", "module actor {}\n");
  git(dir.path(), &["add", "-A"]);
  git(dir.path(), &["commit", "-q", "-m", "move spec to another crate"]);

  let out = run(dir.path(), "HEAD^1");
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(fs::read_to_string(dir.path().join("ran.txt")).unwrap(), "crates/actor/port/specs/actor.qnt\n");
}
