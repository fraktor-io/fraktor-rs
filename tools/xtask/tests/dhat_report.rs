// SPDX-License-Identifier: Apache-2.0
//! Runs `xtask dhat-report` on small heap profiles in dhat's format (#3213).
use std::{
  fs,
  path::{Path, PathBuf},
  process::Output,
};

use serde_json::Value;
use tempfile::tempdir;
use workflow_verify::xtask_cli;

fn fixtures() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/dhat_report")
}

fn dhat_report(options: &[&str], out: &Path, inputs: &[&Path]) -> Output {
  xtask_cli().arg("dhat-report").args(options).arg(out).args(inputs).output().unwrap()
}

/// The rows of the table below `title` in the section of `profile`.
fn rows<'a>(summary: &'a str, profile: &str, title: &str) -> Vec<&'a str> {
  let section = summary.split_once(&format!("### `{profile}`\n")).unwrap().1;
  let table = section.split_once(&format!("{title}:\n\n")).unwrap().1;
  table.lines().skip(2).take_while(|line| line.starts_with('|')).collect()
}

#[test]
fn ranks_the_call_stacks_of_every_profile_in_a_directory() {
  let out = tempdir().unwrap();
  let output = dhat_report(&[], &out.path().join("new/dir"), &[&fixtures()]);
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let summary = fs::read_to_string(out.path().join("new/dir/summary.md")).unwrap();
  assert_eq!(summary.as_bytes(), output.stdout, "the terminal shows the same text");
  let totals = "| `actix-ping_pong` | 1000 | 41 | 360 | 140 | 5 |\n| `empty` | 0 | 0 | 0 | 0 | 0 |\n";
  assert!(summary.contains(totals), "{summary}");
  assert_eq!(rows(&summary, "actix-ping_pong", "Most bytes allocated"), [
    "| 1 | 60.0% | 600 | 10 | 60 | 0 | `send (app/src/queue.rs:10:5)`<br>`main (app/src/main.rs:1:1)` |",
    "| 2 | 30.0% | 300 | 30 | 200 | 40 | `push (app/src/list.rs:20:7)`<br>`main (app/src/main.rs:1:1)` |",
    "| 3 | 10.0% | 100 | 1 | 100 | 100 | `main (app/src/main.rs:1:1)` |",
  ]);
  assert_eq!(rows(&summary, "actix-ping_pong", "Most bytes left at the end"), [
    "| 1 | 71.4% | 100 | 1 | 100 | 100 | `main (app/src/main.rs:1:1)` |",
    "| 2 | 28.6% | 300 | 30 | 200 | 40 | `push (app/src/list.rs:20:7)`<br>`main (app/src/main.rs:1:1)` |",
  ]);
  assert!(summary.contains("### `empty`\n\nMost bytes allocated: none.\n\nMost bytes left at the end: none.\n"));

  let again = dhat_report(&[], &out.path().join("again"), &[&fixtures()]);
  assert_eq!(again.stdout, output.stdout);
  let results = |dir: &str| fs::read(out.path().join(dir).join("results.json")).unwrap();
  assert_eq!(results("again"), results("new/dir"));
}

#[test]
fn limits_the_rankings_and_keeps_every_frame_in_the_json() {
  let out = tempdir().unwrap();
  let profile = fixtures().join("dhat-heap-actix-ping_pong.json");
  let output = dhat_report(&["--top", "1", "--frames", "1"], out.path(), &[&profile]);
  let summary = String::from_utf8(output.stdout).unwrap();
  let row = "| 1 | 60.0% | 600 | 10 | 60 | 0 | `send (app/src/queue.rs:10:5)` |";
  assert_eq!(rows(&summary, "actix-ping_pong", "Most bytes allocated"), [row]);
  let results: Value = serde_json::from_slice(&fs::read(out.path().join("results.json")).unwrap()).unwrap();
  let [profile] = results["profiles"].as_array().unwrap().as_slice() else { panic!("{results}") };
  assert_eq!((&profile["profile"], &profile["call_stacks"]), (&"actix-ping_pong".into(), &3.into()));
  for (name, value) in [("total_bytes", 1000), ("total_blocks", 41), ("peak_bytes", 360), ("end_bytes", 140)] {
    assert_eq!(profile[name], value, "{name}");
  }
  let [site] = profile["top_by_total_bytes"].as_array().unwrap().as_slice() else { panic!("{results}") };
  assert_eq!((&site["share_pct"], &site["own_peak_bytes"]), (&60.0.into(), &60.into()));
  assert_eq!(site["frames"].as_array().unwrap().len(), 4);
}

#[test]
fn one_bad_input_fails_the_command_and_writes_nothing() {
  let root = tempdir().unwrap();
  let malformed = root.path().join("dhat-heap-cut.json");
  fs::write(&malformed, "{\"dhatFileVersion\":2,\"mode\":").unwrap();
  let empty = root.path().join("empty");
  fs::create_dir(&empty).unwrap();
  fs::write(empty.join("dhat-heap-failed.json.partial"), "{}").unwrap();
  let out = root.path().join("out");
  for (input, reason) in [
    (malformed, "dhat-heap-cut.json: not a dhat heap profile: EOF"),
    (empty, "empty: no dhat-heap*.json"),
    (root.path().join("absent.json"), "absent.json: "),
  ] {
    let output = dhat_report(&[], &out, &[&fixtures(), &input]);
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains(reason), "{stderr}");
    assert!(!out.exists(), "{reason}");
  }
}
