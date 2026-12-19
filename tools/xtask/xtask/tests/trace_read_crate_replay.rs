// SPDX-License-Identifier: Apache-2.0
//! `xtask trace-read` on a replay in the shape a crate of this repository writes it: the crate
//! depends on `quint-connect`, its test support imports the runner, and the replay imports the
//! support functions it calls (#1909).
use std::{fs, path::Path, process::Command};

const SPEC: &str = "crates/demo/specs/counter.qnt";
const REPLAY: &str = "crates/demo/src/counter_mbt_test.rs";

const MANIFEST: &str = r#"[package]
name = "demo"
version = "0.1.0"
edition = "2021"

[dev-dependencies]
quint-connect = "0.1.2"
"#;

const LIB: &str = "pub fn count() -> u8 { 0 }\n#[cfg(test)]\nmod tests;\n#[cfg(test)]\nmod counter_mbt_test;\n";

const SUPPORT: &str = r#"use quint_connect::runner::{run_test, Config, TestConfig};

pub(crate) fn named_mbt_config(spec: &str, run: &str, seed: &str) -> Config<TestConfig> {
  Config { test_name: run.to_string(), gen_config: TestConfig { spec: spec.to_string(), seed: seed.to_string() } }
}

pub(crate) fn assert_rejects_mutants<D: Driver>(spec: &str, seed: &str, samples: usize, steps: usize, mutants: &[D]) {
  run_test(D::default(), named_mbt_config(spec, seed, seed));
}
"#;

/// A replay file: `head` goes before a local `run_mbt` that forwards to the runner, followed by the
/// two registered tests.
fn replay(head: &str, positive: &str, negative: &str) -> String {
  format!(
    "use quint_connect::runner;\nuse crate::count;\n{head}\
     fn run_mbt(spec: &str, other: &str) {{\n  runner::run_test(spec, other);\n  for row in [0_u8] {{ assert_eq!(row, \
     count()); }}\n}}\n#[test]\nfn replay_counter() {{ {positive} }}\n#[test]\nfn rejects_broken_counter() {{ {negative} \
     }}\n"
  )
}

/// A repository with crate `demo`, its two replay registrations and `source` as the replay file.
struct Repo(tempfile::TempDir);

impl Repo {
  fn new(source: &str) -> Self {
    let repo = Self(tempfile::tempdir().unwrap());
    repo.write("crates/demo/Cargo.toml", MANIFEST);
    repo.write("crates/demo/src/lib.rs", LIB);
    repo.write("crates/demo/src/tests.rs", SUPPORT);
    repo.write(SPEC, "module counter {\n  action step = true\n}\n");
    repo.write("crates/demo/specs/other.qnt", "module other {\n  action step = true\n}\n");
    repo.write(REPLAY, source);
    for (name, test, role) in
      [("counter", "replay_counter", "positive"), ("counter-mutant", "rejects_broken_counter", "negative")]
    {
      let entry = serde_json::json!({
        "spec": SPEC, "source": REPLAY, "mode": "quint-connect", "package": "demo", "test": test, "role": role,
      });
      repo.write(&format!("mbt-replays/{name}.json"), &entry.to_string());
    }
    repo
  }

  fn write(&self, relative: &str, text: &str) {
    let path = self.0.path().join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
  }

  fn root(&self) -> &Path {
    self.0.path()
  }

  /// The trace-read verdict for both registrations: `Ok` or the CLI's error text.
  fn trace_read(&self) -> Result<(), String> {
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
      .arg("trace-read")
      .arg(self.root())
      .args(["mbt-replays/counter.json", "mbt-replays/counter-mutant.json"])
      .output()
      .unwrap();
    if output.status.success() {
      Ok(())
    } else {
      Err(String::from_utf8_lossy(&output.stderr).into_owned())
    }
  }
}

const NOT_READ: &str = "does not read Quint trace from `crates/demo/specs/counter.qnt`";

#[test]
fn a_spec_path_relative_to_the_crate_reads_the_trace() {
  let both = r#"run_mbt("specs/counter.qnt", "");"#;
  assert_eq!(Repo::new(&replay("", both, both)).trace_read(), Ok(()));
  let other = r#"run_mbt("specs/other.qnt", "");"#;
  let rejected = Repo::new(&replay("", other, other)).trace_read().unwrap_err();
  assert!(rejected.contains(&format!("mbt-replays/counter.json: `replay_counter` {NOT_READ}")), "{rejected}");
}

#[test]
fn a_char_literal_parenthesis_does_not_end_the_replay_call() {
  let call = r#"run_mbt(&format!("case{}", ')'), "specs/counter.qnt");"#;
  assert_eq!(Repo::new(&replay("", call, call)).trace_read(), Ok(()));
}

#[test]
fn named_mbt_config_reads_a_const_spec() {
  let source = |spec: &str| {
    format!(
      "use quint_connect::runner::run_test;\nuse crate::{{count, tests::named_mbt_config}};\nconst SPEC: &str = \
       \"{spec}\";\nfn play() {{\n  let config = named_mbt_config(SPEC, \"specs/counter.qnt\", \"seed\");\n  \
       run_test(driver, config);\n  for row in [0_u8] {{ assert_eq!(row, count()); }}\n}}\n#[test]\nfn \
       replay_counter() {{ play(); }}\n#[test]\nfn rejects_broken_counter() {{ play(); }}\n"
    )
  };
  assert_eq!(Repo::new(&source("specs/counter.qnt")).trace_read(), Ok(()));
  let rejected = Repo::new(&source("specs/other.qnt")).trace_read().unwrap_err();
  assert!(rejected.contains(&format!("mbt-replays/counter.json: `replay_counter` {NOT_READ}")), "{rejected}");
}

#[test]
fn an_imported_assert_rejects_mutants_with_a_quoted_spec_reads_the_trace() {
  let head = "use crate::tests::assert_rejects_mutants;\n";
  let positive = r#"run_mbt("specs/counter.qnt", "");"#;
  let negative = |spec: &str| format!(r#"assert_rejects_mutants::<CounterDriver>("{spec}");"#);
  assert_eq!(Repo::new(&replay(head, positive, &negative("specs/counter.qnt"))).trace_read(), Ok(()));
  let rejected = Repo::new(&replay(head, positive, &negative("specs/other.qnt"))).trace_read().unwrap_err();
  assert!(
    rejected.contains(&format!("mbt-replays/counter-mutant.json: `rejects_broken_counter` {NOT_READ}")),
    "{rejected}"
  );
}

#[test]
fn a_crate_path_assert_rejects_mutants_with_a_const_spec_reads_the_trace() {
  let head = |spec: &str| format!("const SPEC: &str = \"{spec}\";\n");
  let negative = r#"crate::tests::assert_rejects_mutants::<CounterDriver<u8>>(SPEC, "0x1", 10, 5, &[]);"#;
  let source = |spec: &str| replay(&head(spec), r#"run_mbt("specs/counter.qnt", "");"#, negative);
  assert_eq!(Repo::new(&source("specs/counter.qnt")).trace_read(), Ok(()));
  let rejected = Repo::new(&source("specs/other.qnt")).trace_read().unwrap_err();
  assert!(
    rejected.contains(&format!("mbt-replays/counter-mutant.json: `rejects_broken_counter` {NOT_READ}")),
    "{rejected}"
  );
}

#[test]
fn a_nested_generic_assert_rejects_mutants_reads_the_trace() {
  let head = "use crate::tests::assert_rejects_mutants;\nconst SPEC: &str = \"specs/counter.qnt\";\n";
  for call in [
    r#"assert_rejects_mutants::<CounterDriver<Option<u8>>>(SPEC, "0x1", 10, 5, &[]);"#,
    "assert_rejects_mutants :: < 'static, CounterDriver<Option<Result<Vec<u8>, fn(u8) -> u8>>> > (SPEC);",
  ] {
    assert_eq!(Repo::new(&replay(head, "run_mbt(SPEC, \"\");", call)).trace_read(), Ok(()), "{call}");
  }
}
