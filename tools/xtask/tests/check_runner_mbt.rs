// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::PathBuf,
  process::{id, Command, Output},
};

use serde_json::{json, Value};
use workflow_verify::xtask_cli;

/// The committed stand-ins for `cargo`, `curl` and a test binary.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
#[cfg(unix)]
const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/check-runner-stubs");

fn cli() -> Command {
  xtask_cli()
}

fn replay(mutation: Option<(usize, &str)>) -> Result<(), usize> {
  let states: Vec<(String, String)> = serde_json::from_str(include_str!("check_runner.json")).unwrap();
  assert_eq!(states.len(), 44);
  let mut events = vec![];
  for (i, (event, expected)) in states.iter().enumerate() {
    if event == "plan" {
      events.clear()
    } else if let Some((_, replacement)) = mutation.filter(|(index, _)| *index == i) {
      if !replacement.is_empty() {
        events.push(replacement)
      }
    } else {
      events.push(event.as_str())
    }
    let output = cli().args(["check-verify", "--progress"]).args(&events).output().unwrap();
    if !output.status.success() || String::from_utf8(output.stdout).unwrap().trim() != expected {
      return Err(i);
    }
  }
  Ok(())
}
#[test]
fn check_runner_replays() {
  assert_eq!(replay(None), Ok(()))
}
#[test]
fn rejects_notification_mutants() {
  for (index, event) in
    [(1, "mismatch"), (2, "verify"), (3, "lost"), (4, "lints"), (5, "stale"), (9, ""), (40, "crash")]
  {
    assert_eq!(replay(Some((index, event))), Err(index));
  }
}

fn scratch(name: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("check-runner-{}-{name}", id()));
  fs::create_dir(&dir).unwrap();
  dir
}

#[test]
fn rejects_inventory_mutations_and_incomplete_results() {
  let dir = scratch("parity");
  let cargo = json!({"job":"check","step":"cargo test","error":null,"command":["cargo","test","--locked","--workspace"],
 "binaries":[{"manifest":"Cargo.toml","package":"p","target":"t","kinds":["test"],"mode":"normal","listed":true,"compiled":["a"],"selected":["a"],"ignored":[]}]});
  let test = json!({"ignored":false,"kind":"test","filter-match":{"status":"matches"}});
  let next = json!({"test-count":1,"rust-suites":{"p::t":{"package-name":"p","binary-name":"t","kind":"test","status":"listed","testcases":{"a":test}}}});
  fs::write(dir.join("cargo"), cargo.to_string()).unwrap();
  let compare = |data: String| {
    fs::write(dir.join("next"), data).unwrap();
    cli().current_dir(&dir).args(["check-inventory", "cargo", "next"]).output().unwrap().status.success()
  };
  assert!(compare(next.to_string()));
  for (key, bad) in [
    ("testcases", json!({})),
    ("binary-name", json!("other")),
    ("testcases", json!({"a":test,"b":test})),
    ("testcases", json!({"a":{"kind":"test","ignored":true,"filter-match":{"status":"mismatch","reason":"ignored"}}})),
    (
      "testcases",
      json!({"a":{"kind":"test","ignored":false,"filter-match":{"status":"mismatch","reason":"expression"}}}),
    ),
  ] {
    let mut v = next.clone();
    v["rust-suites"]["p::t"][key] = bad;
    assert!(!compare(v.to_string()));
  }
  assert!(!compare(next.to_string().replace("\"a\":", &format!("\"a\":{test},\"a\":"))));
  let started = json!({"type":"test","event":"started","name":"p::t$a"});
  let pass = json!({"type":"test","event":"ok","name":"p::t$a"});
  let report = format!("{started}\n{pass}");
  let audit = |data: &str| {
    fs::write(dir.join("report"), data).unwrap();
    cli().current_dir(&dir).args(["check-verify", "--report", "cargo", "report"]).output().unwrap().status.success()
  };
  assert!(audit(&report));
  for bad in [
    String::new(),
    started.to_string(),
    report.replace("ok", "failed"),
    report.replace("ok", "ignored"),
    format!("{report}\n{pass}"),
    report.replace("t$a", "other$a"),
  ] {
    assert!(!audit(&bad));
  }
  fs::remove_dir_all(dir).unwrap();
}

#[test]
fn requires_current_complete_uncancelled_receipts() {
  let dir = scratch("verify");
  let tests = json!({"event":"merge_group","attempt":1,"run":2,"sha":"a".repeat(40),"status":"pass","lane":"tests",
 "notifications":["inventory","start","tests"],
 "steps":["Inventory","Nextest","Replays"]});
  let publish = |steps: &Value| {
    cli()
      .env("GITHUB_EVENT_NAME", "merge_group")
      .env("GITHUB_RUN_ID", "2")
      .env("GITHUB_RUN_ATTEMPT", "1")
      .env("GITHUB_SHA", "a".repeat(40))
      .env("CHECK_STEPS", steps.to_string())
      .args(["check-run", "--receipt", "tests"])
      .output()
      .unwrap()
  };
  let mut outcomes = json!({});
  for name in tests["steps"].as_array().unwrap() {
    outcomes[name.as_str().unwrap()] = json!({"outcome":"success","conclusion":"success"})
  }
  let pass = publish(&outcomes);
  assert!(pass.status.success());
  assert_eq!(serde_json::from_slice::<Value>(&pass.stdout).unwrap(), tests);
  outcomes["Replays"]["outcome"] = json!("failure");
  assert!(!publish(&outcomes).status.success());
  let mut lints = tests.clone();
  lints["lane"] = json!("lints");
  lints["notifications"] = json!(["lints"]);
  lints["steps"] = json!([
    "Docs",
    "Clippy",
    "KernelClippy",
    "Fmt",
    "Thumb",
    "Blocking",
    "Support",
    "Lock",
    "Dependencies",
    "Architecture",
    "Hosts",
    "Manifest",
    "Suppression",
    "BaseSyn",
    "Syn"
  ]);
  fs::write(dir.join("lints"), lints.to_string()).unwrap();
  let gate = |record: &Value| -> Output {
    fs::write(dir.join("tests"), record.to_string()).unwrap();
    cli()
      .current_dir(&dir)
      .env("GITHUB_EVENT_NAME", "merge_group")
      .env("GITHUB_RUN_ID", "2")
      .env("GITHUB_RUN_ATTEMPT", "1")
      .env("GITHUB_SHA", "a".repeat(40))
      .args(["check-verify", "tests", "lints"])
      .output()
      .unwrap()
  };
  let ok = gate(&tests);
  assert!(ok.status.success());
  assert_eq!(String::from_utf8(ok.stdout).unwrap(), "check-result=success\nfull-check=true\ncache-write=false\n");
  for (key, val) in [
    ("attempt", json!(2)),
    ("run", json!(1)),
    ("sha", json!("b".repeat(40))),
    ("event", json!("push")),
    ("steps", json!([])),
    ("lane", json!("lints")),
    ("status", json!("fail")),
    ("status", json!("cancelled")),
    ("notifications", json!(["inventory", "start", "cancel", "tests"])),
    ("notifications", json!(["inventory", "start", "tests", "tests"])),
  ] {
    let mut bad = tests.clone();
    bad[key] = val;
    let rejected = gate(&bad);
    assert!(!rejected.status.success());
    assert!(rejected.stdout.is_empty());
  }
  fs::remove_file(dir.join("lints")).unwrap();
  assert!(!gate(&tests).status.success());
  fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rejects_unverified_archive_and_failed_build() {
  let dir = scratch("archive");
  fs::write(dir.join("archive"), b"tampered").unwrap();
  let install = cli().current_dir(&dir).args(["install-nextest", "archive", "."]).output().unwrap();
  assert!(!install.status.success());
  assert!(!dir.join("cargo-nextest").exists());
  fs::write(dir.join("Cargo.toml"), "invalid").unwrap();
  let run = cli().current_dir(&dir).args(["check-run", "evidence.json"]).output().unwrap();
  assert!(!run.status.success());
  assert!(!dir.join("evidence.json").exists());
  fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn workflow_adapters_propagate_failures_and_stage_only_the_archive() {
  let dir = scratch("adapters");
  let stubs = PathBuf::from(STUBS).join("adapters");
  let run = |mode: &str, program: &str| {
    cli()
      .args(["check-workflows", mode])
      .env("PATH", &stubs)
      .env("RUNNER_TEMP", &dir)
      .env("GITHUB_PATH", dir.join("path"))
      .env("FAKE_TOOL", program)
      .current_dir(&dir)
      .output()
      .unwrap()
  };
  fs::write(dir.join("path"), "").unwrap();
  assert!(!run("--doctests", "").status.success());
  assert!(run("--doctests", stubs.join("cargo").to_str().unwrap()).status.success());
  assert_eq!(fs::read_to_string(dir.join("args")).unwrap(), "test\n--locked\n--workspace\n--doc\n");
  assert!(!run("--download", "").status.success());
  assert_eq!(fs::read_to_string(dir.join("path")).unwrap(), "");
  assert!(run("--download", stubs.join("curl").to_str().unwrap()).status.success());
  assert_eq!(fs::read(dir.join("nextest.tar.gz")).unwrap(), b"archive");
  assert!(fs::read_to_string(dir.join("args"))
    .unwrap()
    .contains("nextest-rs/nextest/releases/download/cargo-nextest-0.9.154/"));
  assert!(!dir.join("nextest-bin/cargo-nextest").exists());
  assert!(!run("--download", stubs.join("curl").to_str().unwrap()).status.success());
  fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
fn git_in(dir: &std::path::Path, args: &[&str]) -> String {
  let out = Command::new("git")
    .current_dir(dir)
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .args(["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
    .args(args)
    .output()
    .unwrap();
  assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

#[cfg(unix)]
fn find_git_binary() -> PathBuf {
  let path = env::var_os("PATH").expect("PATH must be set");
  env::split_paths(&path).map(|dir| dir.join("git")).find(|candidate| candidate.is_file()).expect("git on PATH")
}

/// A repository with one commit, a PATH with git and without cargo, and the inventory that
/// `check-inventory --merge-shards` wrote for that commit.
#[cfg(unix)]
fn setup_inventory(dir: &std::path::Path) -> (PathBuf, Value, String) {
  let git_only_bin = dir.join("git-only-bin");
  fs::create_dir(&git_only_bin).unwrap();
  std::os::unix::fs::symlink(find_git_binary(), git_only_bin.join("git")).unwrap();
  fs::write(dir.join("Cargo.toml"), "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n").unwrap();
  git_in(dir, &["init", "-q"]);
  git_in(dir, &["add", "Cargo.toml"]);
  git_in(dir, &["commit", "-q", "-m", "commit A"]);
  let rev_a = git_in(dir, &["rev-parse", "--verify", "HEAD^{commit}"]);
  let artifact = inventory_of(&rev_a);
  let inv = dir.join("cargo-inventory.json");
  fs::write(&inv, artifact.to_string()).unwrap();
  (inv, artifact, rev_a)
}

#[cfg(unix)]
fn inventory_of(revision: &str) -> Value {
  json!({
    "revision": revision,
    "record": {
      "job": "check", "step": "cargo test", "command": ["cargo", "test", "--locked", "--workspace"], "error": null,
      "binaries": [{
        "package": "demo", "manifest": "Cargo.toml", "target": "demo", "kinds": ["test"], "listed": true,
        "mode": "normal", "compiled": ["a", "b", "ign"], "ignored": ["ign"], "selected": ["a", "b"]
      }]
    }
  })
}

/// Writes the report of one shard into its artifact, as `check-tests` downloads it.
#[cfg(unix)]
fn leave_report(artifacts: &std::path::Path, revision: &str, (shard, total): (u32, u32), passed: &[&str]) {
  let artifact = artifacts.join(format!("check-tests-shard-{shard}"));
  fs::create_dir_all(&artifact).unwrap();
  let ignored: &[&str] = if shard == 1 { &["demo::demo$ign"] } else { &[] };
  let report = json!({"revision": revision, "shard": shard, "total": total, "passed": passed, "ignored": ignored});
  fs::write(artifact.join(format!("shard-{shard}.json")), report.to_string()).unwrap();
}

/// `check-run --merge-shards` for the artifacts in `dir`, with git and without cargo.
#[cfg(unix)]
fn merge_reports(dir: &std::path::Path, inventory: &std::path::Path, dest: &std::path::Path, shards: &str) -> Output {
  let args = ["check-run", "--merge-shards", "--inventory"];
  let mut command = cli();
  command.current_dir(dir).env("PATH", dir.join("git-only-bin")).args(args).args([inventory, dest, dir]).arg(shards);
  command.output().unwrap()
}

#[cfg(unix)]
#[test]
fn merging_shard_reports_reuses_the_inventory_without_cargo() {
  let dir = scratch("inventory-reuse");
  let (inv, written, rev_a) = setup_inventory(&dir);
  leave_report(&dir, &rev_a, (1, 2), &["demo::demo$a"]);
  leave_report(&dir, &rev_a, (2, 2), &["demo::demo$b"]);

  let dest = dir.join("mbt-test-lists/workspace.json");
  let merge_ok = merge_reports(&dir, &inv, &dest, "2");
  assert!(merge_ok.status.success(), "merge-shards failed: {}", String::from_utf8_lossy(&merge_ok.stderr));
  let workspace_record: Value = serde_json::from_slice(&fs::read(&dest).unwrap()).unwrap();
  assert_eq!(workspace_record, written["record"]);
  assert!(workspace_record.get("revision").is_none());

  let rejected = |out_name: &str, shards: &str, expected_err: &str| {
    let out_path = dir.join(out_name);
    let out = merge_reports(&dir, &inv, &out_path, shards);
    assert_eq!(out.status.code(), Some(1));
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(error.contains(expected_err), "{out_name}: {error}");
    assert!(!out_path.exists());
  };
  // The reports name the number of shards that ran, so another number never fits them.
  rejected("out-one.json", "1", "invalid or duplicate shard report");
  rejected("out-four.json", "4", "invalid or duplicate shard report");
  leave_report(&dir, &rev_a, (2, 2), &[]);
  rejected("out-incomplete.json", "2", "incomplete shard merge: 1 missing passes");
  fs::copy(dir.join("check-tests-shard-1/shard-1.json"), dir.join("check-tests-shard-2/shard-2.json")).unwrap();
  rejected("out-dup.json", "2", "invalid or duplicate shard report");
  fs::remove_file(dir.join("check-tests-shard-2/shard-2.json")).unwrap();
  rejected("out-absent.json", "2", "No such file or directory");

  // One shard alone passes every test, and four are complete with two empty ones.
  leave_report(&dir, &rev_a, (1, 1), &["demo::demo$a", "demo::demo$b"]);
  assert!(merge_reports(&dir, &inv, &dir.join("one.json"), "1").status.success());
  for (shard, passed) in (1..).zip([&["demo::demo$a"][..], &[], &["demo::demo$b"], &[]]) {
    leave_report(&dir, &rev_a, (shard, 4), passed);
  }
  assert!(merge_reports(&dir, &inv, &dir.join("four.json"), "4").status.success());

  fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn inventory_reuse_rejects_stale_and_unpinned_revisions() {
  let dir = scratch("inventory-revision-binding");
  let (inv, written, rev_a) = setup_inventory(&dir);
  leave_report(&dir, &rev_a, (1, 2), &["demo::demo$a"]);
  leave_report(&dir, &rev_a, (2, 2), &["demo::demo$b"]);
  let rejected = |inventory: &std::path::Path, out_name: &str, expected_err: &str| {
    let out_path = dir.join(out_name);
    let out = merge_reports(&dir, inventory, &out_path, "2");
    assert_eq!(out.status.code(), Some(1));
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(error.contains(expected_err), "{out_name}: {error}");
    assert!(!out_path.exists());
  };

  // Missing and empty revisions fail closed.
  let mut missing_rev = written.clone();
  missing_rev.as_object_mut().unwrap().remove("revision");
  let missing_inv = dir.join("missing-rev.json");
  fs::write(&missing_inv, missing_rev.to_string()).unwrap();
  rejected(&missing_inv, "out-missing-rev.json", "missing field `revision`");

  let mut empty_rev = written.clone();
  empty_rev["revision"] = json!("");
  let empty_inv = dir.join("empty-rev.json");
  fs::write(&empty_inv, empty_rev.to_string()).unwrap();
  rejected(&empty_inv, "out-empty-rev.json", "invalid inventory record revision");

  // Advance checkout to commit B: commit A's inventory and shard reports must be rejected.
  fs::write(dir.join("added.txt"), "commit B\n").unwrap();
  git_in(&dir, &["add", "added.txt"]);
  git_in(&dir, &["commit", "-q", "-m", "commit B"]);
  let rev_b = git_in(&dir, &["rev-parse", "--verify", "HEAD^{commit}"]);
  assert_ne!(rev_a, rev_b);
  rejected(&inv, "out-stale-commit.json", "inventory record revision mismatch");

  // Inventory at commit B paired with a stale shard report from commit A is also rejected.
  let inv_b = dir.join("cargo-inventory-b.json");
  fs::write(&inv_b, inventory_of(&rev_b).to_string()).unwrap();
  leave_report(&dir, &rev_b, (1, 2), &["demo::demo$a"]);
  rejected(&inv_b, "out-mixed-shard.json", "shard report revision mismatch");

  fs::remove_dir_all(dir).unwrap();
}
