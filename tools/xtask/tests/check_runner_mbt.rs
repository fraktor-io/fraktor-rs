// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::PathBuf,
  process::{id, Command, Output},
};

use serde_json::{json, Value};
use workflow_verify::xtask_cli;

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
 "steps":["Inventory","Nextest","Port","Tracing","Replays"]});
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
  outcomes["Tracing"]["outcome"] = json!("failure");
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
  let run = |mode: &str, program: &str| {
    cli()
      .args(["check-workflows", mode])
      .env("PATH", &dir)
      .env("RUNNER_TEMP", &dir)
      .env("GITHUB_PATH", dir.join("path"))
      .env("FAKE_TOOL", program)
      .current_dir(&dir)
      .output()
      .unwrap()
  };
  for tool in ["cargo", "curl"] {
    let path = dir.join(tool);
    fs::write(
      &path,
      "#!/bin/sh\nprintf '%s\\n' \"$@\" > args\n[ \"$FAKE_TOOL\" = \"$0\" ] || exit 1\nprintf archive\n",
    )
    .unwrap();
    assert!(Command::new("chmod").args(["755"]).arg(path).status().unwrap().success());
  }
  fs::write(dir.join("path"), "").unwrap();
  assert!(!run("--doctests", "").status.success());
  assert!(run("--doctests", dir.join("cargo").to_str().unwrap()).status.success());
  assert_eq!(fs::read_to_string(dir.join("args")).unwrap(), "test\n--locked\n--workspace\n--doc\n");
  assert!(!run("--download", "").status.success());
  assert_eq!(fs::read_to_string(dir.join("path")).unwrap(), "");
  assert!(run("--download", dir.join("curl").to_str().unwrap()).status.success());
  assert_eq!(fs::read(dir.join("nextest.tar.gz")).unwrap(), b"archive");
  assert!(fs::read_to_string(dir.join("args"))
    .unwrap()
    .contains("nextest-rs/nextest/releases/download/cargo-nextest-0.9.154/"));
  assert!(!dir.join("nextest-bin/cargo-nextest").exists());
  assert!(!run("--download", dir.join("curl").to_str().unwrap()).status.success());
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

#[cfg(unix)]
fn setup_fake_inventory_workspace(dir: &std::path::Path) -> (PathBuf, PathBuf, String) {
  let bin_dir = dir.join("bin");
  let git_only_bin = dir.join("git-only-bin");
  fs::create_dir(&bin_dir).unwrap();
  fs::create_dir(&git_only_bin).unwrap();
  std::os::unix::fs::symlink(find_git_binary(), git_only_bin.join("git")).unwrap();
  fs::write(dir.join("Cargo.toml"), "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n").unwrap();
  git_in(dir, &["init", "-q"]);
  git_in(dir, &["add", "Cargo.toml"]);
  git_in(dir, &["commit", "-q", "-m", "commit A"]);
  let rev_a = git_in(dir, &["rev-parse", "--verify", "HEAD^{commit}"]);

  let test_bin = dir.join("demo-test-bin");
  fs::write(
    &test_bin,
    "#!/bin/sh\nif [ \"$1\" = --ignored ]; then\n  printf 'ign: test\\n'\nelse\n  printf 'a: test\\nb: test\\nign: \
     test\\n'\nfi\n",
  )
  .unwrap();
  assert!(Command::new("chmod").args(["755"]).arg(&test_bin).status().unwrap().success());

  let manifest_path = dir.canonicalize().unwrap().join("Cargo.toml");
  let compiler_msg = json!({
    "reason": "compiler-artifact",
    "manifest_path": manifest_path,
    "target": {"name": "demo", "kind": ["test"]},
    "profile": {"test": true},
    "executable": test_bin.canonicalize().unwrap(),
  });
  let nextest_list = json!({
    "test-count": 3,
    "rust-suites": {
      "demo::demo": {
        "package-name": "demo",
        "binary-name": "demo",
        "kind": "test",
        "status": "listed",
        "testcases": {
          "a": {"kind": "test", "ignored": false, "filter-match": {"status": "matches"}},
          "b": {"kind": "test", "ignored": false, "filter-match": {"status": "matches"}},
          "ign": {"kind": "test", "ignored": true, "filter-match": {"status": "mismatch", "reason": "ignored"}}
        }
      }
    }
  });
  fs::write(dir.join("cargo-build.jsonl"), format!("{compiler_msg}\n")).unwrap();
  fs::write(dir.join("nextest-list.json"), nextest_list.to_string()).unwrap();

  let cargo_shim = bin_dir.join("cargo");
  fs::write(
    &cargo_shim,
    "#!/bin/sh\nif [ \"$1\" = test ]; then\n  cat cargo-build.jsonl\nelif [ \"$1\" = nextest ] && [ \"$2\" = list ]; \
     then\n  cat nextest-list.json\nelse\n  exit 1\nfi\n",
  )
  .unwrap();
  assert!(Command::new("chmod").args(["755"]).arg(&cargo_shim).status().unwrap().success());
  (bin_dir, git_only_bin, rev_a)
}

#[cfg(unix)]
#[test]
fn inventory_record_round_trip_reuses_record_without_rebuilding() {
  let dir = scratch("inventory-reuse");
  let (bin_dir, git_only_bin, rev_a) = setup_fake_inventory_workspace(&dir);

  let inv = dir.join("cargo-inventory.json");
  let write_out = cli()
    .current_dir(&dir)
    .env("PATH", format!("{}:{}:/usr/bin:/bin", bin_dir.display(), git_only_bin.display()))
    .args(["check-inventory", "--write-record", inv.to_str().unwrap()])
    .output()
    .unwrap();
  assert!(write_out.status.success(), "write-record failed: {}", String::from_utf8_lossy(&write_out.stderr));
  assert!(inv.is_file());
  let written: Value = serde_json::from_slice(&fs::read(&inv).unwrap()).unwrap();
  assert_eq!(written["revision"], json!(rev_a));

  let overwrite = cli()
    .current_dir(&dir)
    .env("PATH", format!("{}:{}:/usr/bin:/bin", bin_dir.display(), git_only_bin.display()))
    .args(["check-inventory", "--write-record", inv.to_str().unwrap()])
    .output()
    .unwrap();
  assert_eq!(overwrite.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&overwrite.stderr).contains("evidence path already exists"));

  // Verify and merge with git-only PATH (no cargo) so any Cargo invocation fails immediately.
  let verify_ok = cli()
    .current_dir(&dir)
    .env("PATH", &git_only_bin)
    .args(["check-inventory", "--verify-record", inv.to_str().unwrap()])
    .output()
    .unwrap();
  assert!(verify_ok.status.success(), "verify-record failed: {}", String::from_utf8_lossy(&verify_ok.stderr));

  let s1 = dir.join("shard-1.json");
  let s2 = dir.join("shard-2.json");
  fs::write(
    &s1,
    json!({"revision": rev_a, "shard": 1, "total": 2, "passed": ["demo::demo$a"], "ignored": ["demo::demo$ign"]})
      .to_string(),
  )
  .unwrap();
  fs::write(
    &s2,
    json!({"revision": rev_a, "shard": 2, "total": 2, "passed": ["demo::demo$b"], "ignored": []}).to_string(),
  )
  .unwrap();

  let dest = dir.join("mbt-test-lists/workspace.json");
  let merge_ok = cli()
    .current_dir(&dir)
    .env("PATH", &git_only_bin)
    .args([
      "check-run",
      "--merge-shards",
      "--inventory",
      inv.to_str().unwrap(),
      dest.to_str().unwrap(),
      s1.to_str().unwrap(),
      s2.to_str().unwrap(),
    ])
    .output()
    .unwrap();
  assert!(merge_ok.status.success(), "merge-shards failed: {}", String::from_utf8_lossy(&merge_ok.stderr));
  let workspace_record: Value = serde_json::from_slice(&fs::read(&dest).unwrap()).unwrap();
  assert_eq!(workspace_record, written["record"]);
  assert!(workspace_record.get("revision").is_none());

  let tampered = dir.join("tampered.json");
  let mut bad_inv = written.clone();
  bad_inv["record"]["step"] = json!("tampered");
  fs::write(&tampered, bad_inv.to_string()).unwrap();
  let verify_bad = cli()
    .current_dir(&dir)
    .env("PATH", &git_only_bin)
    .args(["check-inventory", "--verify-record", tampered.to_str().unwrap()])
    .output()
    .unwrap();
  assert_eq!(verify_bad.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&verify_bad.stderr).contains("wrong Cargo evidence"));

  let s2_missing = dir.join("shard-2-missing.json");
  fs::write(&s2_missing, json!({"revision": rev_a, "shard": 2, "total": 2, "passed": [], "ignored": []}).to_string())
    .unwrap();
  for (out_name, second, expected_err) in [
    ("out-incomplete.json", &s2_missing, "incomplete shard merge: 1 missing passes"),
    ("out-dup.json", &s1, "invalid or duplicate shard report"),
  ] {
    let out_path = dir.join(out_name);
    let out = cli()
      .current_dir(&dir)
      .env("PATH", &git_only_bin)
      .args([
        "check-run",
        "--merge-shards",
        "--inventory",
        inv.to_str().unwrap(),
        out_path.to_str().unwrap(),
        s1.to_str().unwrap(),
        second.to_str().unwrap(),
      ])
      .output()
      .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains(expected_err));
    assert!(!out_path.exists());
  }

  fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn inventory_reuse_rejects_stale_and_unpinned_revisions() {
  let dir = scratch("inventory-revision-binding");
  let (bin_dir, git_only_bin, rev_a) = setup_fake_inventory_workspace(&dir);

  let inv = dir.join("cargo-inventory.json");
  let write_out = cli()
    .current_dir(&dir)
    .env("PATH", format!("{}:{}:/usr/bin:/bin", bin_dir.display(), git_only_bin.display()))
    .args(["check-inventory", "--write-record", inv.to_str().unwrap()])
    .output()
    .unwrap();
  assert!(write_out.status.success(), "write-record failed: {}", String::from_utf8_lossy(&write_out.stderr));
  let written: Value = serde_json::from_slice(&fs::read(&inv).unwrap()).unwrap();

  let s1 = dir.join("shard-1.json");
  let s2 = dir.join("shard-2.json");
  fs::write(
    &s1,
    json!({"revision": rev_a, "shard": 1, "total": 2, "passed": ["demo::demo$a"], "ignored": ["demo::demo$ign"]})
      .to_string(),
  )
  .unwrap();
  fs::write(
    &s2,
    json!({"revision": rev_a, "shard": 2, "total": 2, "passed": ["demo::demo$b"], "ignored": []}).to_string(),
  )
  .unwrap();

  // Missing and empty revisions fail closed on both verify-record and merge-shards.
  let mut missing_rev = written.clone();
  missing_rev.as_object_mut().unwrap().remove("revision");
  let missing_inv = dir.join("missing-rev.json");
  fs::write(&missing_inv, missing_rev.to_string()).unwrap();

  let mut empty_rev = written.clone();
  empty_rev["revision"] = json!("");
  let empty_inv = dir.join("empty-rev.json");
  fs::write(&empty_inv, empty_rev.to_string()).unwrap();

  for (path, expected_err) in
    [(&missing_inv, "missing field `revision`"), (&empty_inv, "invalid inventory record revision")]
  {
    let v_out = cli()
      .current_dir(&dir)
      .env("PATH", &git_only_bin)
      .args(["check-inventory", "--verify-record", path.to_str().unwrap()])
      .output()
      .unwrap();
    assert_eq!(v_out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&v_out.stderr).contains(expected_err));

    let out_path = dir.join(format!("out-{}.json", path.file_stem().unwrap().to_str().unwrap()));
    let m_out = cli()
      .current_dir(&dir)
      .env("PATH", &git_only_bin)
      .args([
        "check-run",
        "--merge-shards",
        "--inventory",
        path.to_str().unwrap(),
        out_path.to_str().unwrap(),
        s1.to_str().unwrap(),
        s2.to_str().unwrap(),
      ])
      .output()
      .unwrap();
    assert_eq!(m_out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&m_out.stderr).contains(expected_err));
    assert!(!out_path.exists());
  }

  // Advance checkout to commit B: commit A's inventory and shard reports must be rejected.
  fs::write(dir.join("added.txt"), "commit B\n").unwrap();
  git_in(&dir, &["add", "added.txt"]);
  git_in(&dir, &["commit", "-q", "-m", "commit B"]);
  let rev_b = git_in(&dir, &["rev-parse", "--verify", "HEAD^{commit}"]);
  assert_ne!(rev_a, rev_b);

  let verify_stale = cli()
    .current_dir(&dir)
    .env("PATH", &git_only_bin)
    .args(["check-inventory", "--verify-record", inv.to_str().unwrap()])
    .output()
    .unwrap();
  assert_eq!(verify_stale.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&verify_stale.stderr).contains("inventory record revision mismatch"));

  let stale_out = dir.join("out-stale-commit.json");
  let merge_stale = cli()
    .current_dir(&dir)
    .env("PATH", &git_only_bin)
    .args([
      "check-run",
      "--merge-shards",
      "--inventory",
      inv.to_str().unwrap(),
      stale_out.to_str().unwrap(),
      s1.to_str().unwrap(),
      s2.to_str().unwrap(),
    ])
    .output()
    .unwrap();
  assert_eq!(merge_stale.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&merge_stale.stderr).contains("inventory record revision mismatch"));
  assert!(!stale_out.exists());

  // Inventory at commit B paired with a stale shard report from commit A is also rejected.
  let inv_b = dir.join("cargo-inventory-b.json");
  let write_b = cli()
    .current_dir(&dir)
    .env("PATH", format!("{}:{}:/usr/bin:/bin", bin_dir.display(), git_only_bin.display()))
    .args(["check-inventory", "--write-record", inv_b.to_str().unwrap()])
    .output()
    .unwrap();
  assert!(write_b.status.success(), "write-record B failed: {}", String::from_utf8_lossy(&write_b.stderr));

  let s1_b = dir.join("shard-1-b.json");
  fs::write(
    &s1_b,
    json!({"revision": rev_b, "shard": 1, "total": 2, "passed": ["demo::demo$a"], "ignored": ["demo::demo$ign"]})
      .to_string(),
  )
  .unwrap();
  let mixed_out = dir.join("out-mixed-shard.json");
  let merge_mixed = cli()
    .current_dir(&dir)
    .env("PATH", &git_only_bin)
    .args([
      "check-run",
      "--merge-shards",
      "--inventory",
      inv_b.to_str().unwrap(),
      mixed_out.to_str().unwrap(),
      s1_b.to_str().unwrap(),
      s2.to_str().unwrap(),
    ])
    .output()
    .unwrap();
  assert_eq!(merge_mixed.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&merge_mixed.stderr).contains("shard report revision mismatch"));
  assert!(!mixed_out.exists());

  fs::remove_dir_all(dir).unwrap();
}
