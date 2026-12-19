// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::Path};

use super::{decide, execute, TraceRead};

fn repository() -> &'static Path {
  Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../.."))
}

#[test]
fn decide_returns_the_reason_the_cli_prints() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-decide-{}", std::process::id()));
  fs::create_dir_all(root.join("tools")).unwrap();
  fs::write(root.join("tools/replay.rs"), "fn other() {}\n").unwrap();
  fs::write(root.join("tools/trace.qnt"), "module trace {}\n").unwrap();
  let entry = r#"{"source": "tools/replay.rs", "spec": "tools/trace.qnt", "test": "replay", "mode": "quint-connect"}"#;
  fs::write(root.join("missing.json"), entry).unwrap();
  let registrations = ["missing.json".to_owned()];
  let decisions = decide(&root, &registrations);
  let cli = execute(&[root.to_str().unwrap().to_owned(), registrations[0].clone()]);
  fs::remove_dir_all(&root).unwrap();
  let reason = "Rust test `replay` not found".to_owned();
  assert_eq!(decisions.unwrap(), vec![("missing.json".to_owned(), TraceRead::NotRead(reason.clone()))]);
  assert_eq!(cli.unwrap_err(), format!("missing.json: {reason}"));
}

#[test]
fn decide_credits_a_registered_replay() {
  let registrations = ["mbt-replays/trace-read.json".to_owned()];
  assert_eq!(decide(repository(), &registrations).unwrap(), vec![(registrations[0].clone(), TraceRead::Reads)]);
}

#[test]
fn decide_fails_only_on_an_unresolved_root() {
  let root = repository().join("no-such-root");
  assert_eq!(decide(&root, &[]).unwrap_err(), root.canonicalize().unwrap_err().to_string());
}
