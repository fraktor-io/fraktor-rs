// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
};

use super::{decide, execute, TraceRead};

/// A repository root under the system temp directory, removed when the test ends, even on panic.
struct Root(PathBuf);

impl Root {
  fn new(test: &str) -> Self {
    let root = std::env::temp_dir().join(format!("xtask-trace-read-{test}-{}", std::process::id()));
    if root.exists() {
      fs::remove_dir_all(&root).unwrap();
    }
    fs::create_dir_all(root.join("tools")).unwrap();
    fs::write(root.join("tools/trace.qnt"), "module trace {}\n").unwrap();
    fs::write(root.join("tools/trace.json"), "{}\n").unwrap();
    fs::write(root.join("tools/replay.rs"), r#"#[test] fn replay() { check(include_str!("trace.json")); }"#).unwrap();
    let registration = |test: &str| {
      format!(
        r#"{{"source": "tools/replay.rs", "spec": "tools/trace.qnt", "test": "{test}", "mode": "fixture", "fixture": "tools/trace.json"}}"#
      )
    };
    fs::write(root.join("reads.json"), registration("replay")).unwrap();
    fs::write(root.join("missing.json"), registration("absent")).unwrap();
    Self(root)
  }
}

impl Drop for Root {
  fn drop(&mut self) {
    let _removed = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn decide_keeps_the_order_of_mixed_registrations() {
  let root = Root::new("mixed");
  let registrations = ["missing.json", "reads.json", "missing.json"].map(str::to_owned);
  let not_found = || TraceRead::NotRead("Rust test `absent` not found".to_owned());
  assert_eq!(decide(&root.0, &registrations).unwrap(), vec![
    (registrations[0].clone(), not_found()),
    (registrations[1].clone(), TraceRead::Reads),
    (registrations[2].clone(), not_found()),
  ]);
}

#[test]
fn decide_returns_the_reason_the_cli_prints() {
  let root = Root::new("reason");
  let cli = |registrations: &[&str]| {
    let mut args = vec![root.0.to_str().unwrap().to_owned()];
    args.extend(registrations.iter().map(|r| (*r).to_owned()));
    execute(&args)
  };
  assert_eq!(cli(&["reads.json"]), Ok(()));
  assert_eq!(cli(&["missing.json", "reads.json"]), Err("missing.json: Rust test `absent` not found".to_owned()));
  let Some((_, TraceRead::NotRead(reason))) = decide(&root.0, &["missing.json".to_owned()]).unwrap().pop() else {
    panic!("missing.json must not read its trace");
  };
  assert_eq!(cli(&["missing.json"]), Err(format!("missing.json: {reason}")));
}

#[test]
fn decide_credits_a_registered_replay() {
  let root = Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../.."));
  let registrations = ["mbt-replays/trace-read.json".to_owned()];
  assert_eq!(decide(root, &registrations).unwrap(), vec![(registrations[0].clone(), TraceRead::Reads)]);
}

#[test]
fn decide_rejects_an_empty_registration_list() {
  let root = Root::new("empty");
  assert_eq!(decide(&root.0, &[]), Err("no registration to check".to_owned()));
  assert_eq!(
    execute(&[root.0.to_str().unwrap().to_owned()]),
    Err("usage: xtask trace-read ROOT REGISTRATION".to_owned())
  );
}

#[test]
fn decide_fails_on_an_unresolved_root() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-absent-{}", std::process::id()));
  let registrations = ["reads.json".to_owned()];
  assert_eq!(decide(&root, &registrations).unwrap_err(), root.canonicalize().unwrap_err().to_string());
}
