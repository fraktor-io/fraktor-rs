// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;
use std::{
  collections::BTreeSet,
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};
use workflows_domain::{doc_advisory, DocAdvisory};

const ERRORS: &str = "clippy::missing_errors_doc";
const PANICS: &str = "clippy::missing_panics_doc";
const SAFETY: &str = "clippy::missing_safety_doc";

// A library whose missing documentation stays at warning level.
const ADVISORY_CRATE: &str = "fraktor-examples";
// Libraries without a public documentation warning, whose `#![deny(...)]` the wrapper must not downgrade.
const PROMOTED_CRATES: &[&str] = &[
  "fraktor-actor",
  "fraktor-actor-adaptor-std",
  "fraktor-actor-adaptor-tokio",
  "fraktor-actor-kernel",
  "fraktor-actor-kernel-domain",
  "fraktor-actor-port",
  "fraktor-actor-typed",
  "fraktor-persistence-domain",
  "fraktor-persistence-kernel",
  "fraktor-remote",
  "fraktor-remote-adaptor-std",
  "fraktor-remote-adaptor-tokio",
  "fraktor-remote-kernel",
  "fraktor-remote-kernel-domain",
  "fraktor-stream",
  "fraktor-stream-kernel",
  "fraktor-stream-kernel-domain",
  "fraktor-stream-typed",
  "fraktor-testkit",
  "fraktor-testkit-typed",
];

const PUBLIC_FUNCTIONS: &str = "
pub fn value() -> u8 { 1 }

/// Parses a number.
pub fn parse(input: &str) -> Result<u8, std::num::ParseIntError> { input.parse() }

/// Reads a value.
pub fn require(input: Option<u8>) -> u8 { input.expect(\"value\") }

/// Reads an unchecked value.
pub unsafe fn read_unchecked() -> u8 { 1 }
";
// The public documentation lints of the workspace's `[workspace.lints]`.
const WORKSPACE_LINTS: &str = "
[lints.rust]
missing_docs = \"warn\"
[lints.clippy]
missing_errors_doc = \"warn\"
missing_panics_doc = \"warn\"
missing_safety_doc = \"warn\"
";
// A test crate has no public documentation, so only its missing Safety section is reported.
const INTEGRATION_TEST: &str = "
pub unsafe fn unchecked() {}
pub fn parse(input: &str) -> Result<u8, std::num::ParseIntError> { input.parse() }
";
const DOCUMENTED_SAFETY: &str =
  "///\n/// # Safety\n/// The caller must have permission to read the value.\npub unsafe fn read_unchecked";

fn write_library(root: &Path, name: &str, source: &str) {
  fs::create_dir_all(root.join("src")).unwrap();
  fs::write(
    root.join("Cargo.toml"),
    format!("[package]\nname = {name:?}\nversion = \"0.0.0\"\nedition = \"2021\"\n{WORKSPACE_LINTS}"),
  )
  .unwrap();
  fs::write(root.join("src/lib.rs"), format!("//! Public documentation controls.\n{source}")).unwrap();
}

fn binary() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_clippy-public-docs") {
      return PathBuf::from(path);
    }
    let output = Command::new(env!("CARGO"))
      .current_dir(env!("CARGO_MANIFEST_DIR"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "clippy-public-docs", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8_lossy(&output.stdout)
      .lines()
      .map(|line| serde_json::from_str::<Value>(line).unwrap())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("built Clippy wrapper")
  })
}

fn run_clippy(root: &Path, cargo_selection: &[&str]) -> Output {
  Command::new(binary())
    .current_dir(root)
    .arg("clippy")
    .args(cargo_selection)
    .args(["--message-format=json", "--", "-D", "warnings"])
    .env("CARGO_BUILD_JOBS", "1")
    .env("CARGO_TARGET_DIR", root.join("target"))
    .env("CARGO_BUILD_BUILD_DIR", root.join("target"))
    .env_remove("RUSTC_WRAPPER")
    .env_remove("CARGO_BUILD_RUSTC_WRAPPER")
    .output()
    .unwrap()
}

fn clippy(root: &Path, packages: &[&str]) -> Output {
  let mut targets = vec!["--all-targets"];
  targets.extend_from_slice(packages);
  run_clippy(root, &targets)
}

fn diagnostics(output: &Output) -> BTreeSet<(String, String, String, u64)> {
  String::from_utf8_lossy(&output.stdout)
    .lines()
    .map(|line| serde_json::from_str::<Value>(line).unwrap())
    .filter_map(|event| {
      let code = event["message"]["code"]["code"].as_str()?;
      let level = event["message"]["level"].as_str()?;
      let span = event["message"]["spans"].as_array()?.iter().find(|span| span["is_primary"] == true)?;
      Some((code.into(), level.into(), span["file_name"].as_str()?.into(), span["line_start"].as_u64()?))
    })
    .collect()
}

#[test]
fn public_library_warnings_repeat_and_disappear_when_documented() {
  let root = tempfile::tempdir().unwrap();
  write_library(root.path(), ADVISORY_CRATE, PUBLIC_FUNCTIONS);
  let first = clippy(root.path(), &[]);
  let second = clippy(root.path(), &[]);
  assert!(first.status.success(), "{first:?}");
  assert!(second.status.success(), "{second:?}");
  let found = diagnostics(&first);
  assert_eq!(found, diagnostics(&second));
  assert_eq!(
    found.iter().map(|(code, level, _, _)| (code.as_str(), level.as_str())).collect::<BTreeSet<_>>(),
    BTreeSet::from([
      ("missing_docs", "warning"),
      ("clippy::missing_errors_doc", "warning"),
      ("clippy::missing_panics_doc", "warning"),
      ("clippy::missing_safety_doc", "warning"),
    ]),
  );

  let documented = PUBLIC_FUNCTIONS
    .replace("pub fn value", "/// Returns the value.\npub fn value")
    .replace("pub fn parse", "///\n/// # Errors\n/// Returns the parse error for invalid input.\npub fn parse")
    .replace("pub fn require", "///\n/// # Panics\n/// Panics when the value is absent.\npub fn require")
    .replace("pub unsafe fn read_unchecked", DOCUMENTED_SAFETY);
  write_library(root.path(), ADVISORY_CRATE, &documented);
  let cleaned = clippy(root.path(), &[]);
  assert!(cleaned.status.success(), "{cleaned:?}");
  assert!(diagnostics(&cleaned).is_empty(), "{cleaned:?}");

  fs::create_dir(root.path().join("tests")).unwrap();
  fs::write(root.path().join("tests/integration.rs"), INTEGRATION_TEST).unwrap();
  let failing = clippy(root.path(), &[]);
  assert_eq!(failing.status.code(), Some(101), "{failing:?}");
  assert!(diagnostics(&failing).iter().any(|(code, level, file, _)| {
    code == "clippy::missing_safety_doc" && level == "error" && Path::new(file).ends_with("tests/integration.rs")
  }));
}

#[test]
fn a_library_that_denies_missing_sections_still_errors() {
  let root = tempfile::tempdir().unwrap();
  let source = format!(
    "#![deny(clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]\n{PUBLIC_FUNCTIONS}"
  );
  write_library(root.path(), "fraktor-stream-port", &source);
  let result = clippy(root.path(), &[]);
  assert_eq!(result.status.code(), Some(101), "{result:?}");
  let found = diagnostics(&result);
  for lint in ["clippy::missing_errors_doc", "clippy::missing_panics_doc", "clippy::missing_safety_doc"] {
    assert!(found.iter().any(|(code, level, _, _)| code == lint && level == "error"), "{found:?}");
  }
}

#[test]
fn promoted_libraries_error_on_every_missing_section() {
  let root = tempfile::tempdir().unwrap();
  let manifest = format!("[workspace]\nresolver = \"2\"\nmembers = {PROMOTED_CRATES:?}\n");
  fs::write(root.path().join("Cargo.toml"), manifest).unwrap();
  let source = format!(
    "#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]\n{PUBLIC_FUNCTIONS}"
  );
  for name in PROMOTED_CRATES {
    write_library(&root.path().join(name), name, &source);
  }
  let result = run_clippy(root.path(), &["--workspace", "--lib", "--keep-going"]);
  assert_eq!(result.status.code(), Some(101), "{result:?}");
  let found = diagnostics(&result)
    .into_iter()
    .map(|(code, level, file, _)| (file.replace('\\', "/"), code, level))
    .collect::<BTreeSet<_>>();
  let expected = PROMOTED_CRATES
    .iter()
    .flat_map(|name| {
      ["missing_docs", ERRORS, PANICS, SAFETY]
        .map(|code| (format!("{name}/src/lib.rs"), code.to_string(), "error".to_string()))
    })
    .collect::<BTreeSet<_>>();
  assert_eq!(found, expected);
}

#[test]
fn a_strict_library_without_a_deny_attribute_errors_on_the_workspace_lints() {
  let root = tempfile::tempdir().unwrap();
  write_library(root.path(), "fraktor-stream-port", PUBLIC_FUNCTIONS);
  let result = clippy(root.path(), &[]);
  assert_eq!(result.status.code(), Some(101), "{result:?}");
  assert_eq!(
    diagnostics(&result).into_iter().map(|(code, level, _, _)| (code, level)).collect::<BTreeSet<_>>(),
    ["missing_docs", ERRORS, PANICS, SAFETY].map(|code| (code.to_string(), "error".to_string())).into(),
    "{result:?}"
  );
}

#[test]
fn a_scoped_check_does_not_replay_warnings_for_workspace_dependencies() {
  let root = tempfile::tempdir().unwrap();
  let library = root.path().join("library");
  write_library(&library, ADVISORY_CRATE, &PUBLIC_FUNCTIONS.replace("pub unsafe fn read_unchecked", DOCUMENTED_SAFETY));
  let consumer = root.path().join("consumer");
  write_library(
    &consumer,
    "fraktor-stream-port",
    "/// Reads the value.\npub fn read() -> u8 { fraktor_examples::value() }",
  );
  let manifest = consumer.join("Cargo.toml");
  let manifest_text = fs::read_to_string(&manifest).unwrap();
  fs::write(&manifest, format!("{manifest_text}\n[dependencies]\n{ADVISORY_CRATE} = {{ path = \"../library\" }}\n"))
    .unwrap();
  fs::write(root.path().join("Cargo.toml"), "[workspace]\nresolver = \"2\"\nmembers = [\"library\", \"consumer\"]\n")
    .unwrap();

  let all = clippy(root.path(), &["--workspace"]);
  assert!(all.status.success(), "{all:?}");
  assert!(diagnostics(&all).iter().any(|(code, level, _, _)| code == "missing_docs" && level == "warning"));

  let scoped = clippy(root.path(), &["-p", "fraktor-stream-port"]);
  assert!(scoped.status.success(), "{scoped:?}");
  assert!(diagnostics(&scoped).is_empty(), "{scoped:?}");
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

fn ordinary_documentation() -> String {
  PUBLIC_FUNCTIONS.replace("pub fn value", "/// Returns the value.\npub fn value")
}

fn documented_errors() -> String {
  ordinary_documentation().replace("pub fn parse", "///\n/// # Errors\n/// Returns the parse error.\npub fn parse")
}

fn documented_panics() -> String {
  documented_errors().replace("pub fn require", "///\n/// # Panics\n/// Panics without a value.\npub fn require")
}

fn observe(case: &str) -> Output {
  let root = tempfile::tempdir().unwrap();
  let path = root.path();
  match case {
    | "public-library" => {
      write_library(path, ADVISORY_CRATE, PUBLIC_FUNCTIONS);
      run_clippy(path, &["--lib"])
    },
    | "library-test-harness" => {
      write_library(path, ADVISORY_CRATE, PUBLIC_FUNCTIONS);
      run_clippy(path, &["--tests"])
    },
    | "integration-test" => {
      let source = documented_panics().replace("pub unsafe fn read_unchecked", DOCUMENTED_SAFETY);
      write_library(path, ADVISORY_CRATE, &source);
      fs::create_dir(path.join("tests")).unwrap();
      fs::write(path.join("tests/integration.rs"), INTEGRATION_TEST).unwrap();
      run_clippy(path, &["--test", "integration"])
    },
    | "dependency-library" => {
      let library = path.join("library");
      let consumer = path.join("consumer");
      write_library(
        &library,
        ADVISORY_CRATE,
        &PUBLIC_FUNCTIONS.replace("pub unsafe fn read_unchecked", DOCUMENTED_SAFETY),
      );
      write_library(
        &consumer,
        "fraktor-stream-port",
        "/// Reads the value.\npub fn read() -> u8 { fraktor_examples::value() }",
      );
      let manifest = consumer.join("Cargo.toml");
      let text = fs::read_to_string(&manifest).unwrap();
      fs::write(&manifest, format!("{text}\n[dependencies]\n{ADVISORY_CRATE} = {{ path = \"../library\" }}\n"))
        .unwrap();
      fs::write(path.join("Cargo.toml"), "[workspace]\nresolver = \"2\"\nmembers = [\"library\", \"consumer\"]\n")
        .unwrap();
      run_clippy(path, &["-p", "fraktor-stream-port", "--lib"])
    },
    // No crate has the Panics and Safety profile or the Safety profile, so these two cases compile an advisory crate
    // whose source documents the other sections. `replay` checks the profile itself through `doc_advisory`.
    | "documented-errors" => {
      let source = format!("#![deny(missing_docs, clippy::missing_errors_doc)]\n{}", documented_errors());
      write_library(path, ADVISORY_CRATE, &source);
      run_clippy(path, &["--lib"])
    },
    | "documented-errors-and-panics" => {
      let source = format!(
        "#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc)]\n{}",
        documented_panics()
      );
      write_library(path, ADVISORY_CRATE, &source);
      run_clippy(path, &["--lib"])
    },
    | "explicit-deny" => {
      let source = format!(
        "#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]\n{}",
        ordinary_documentation()
      );
      write_library(path, "fraktor-stream-port", &source);
      run_clippy(path, &["--lib"])
    },
    | other => panic!("Unknown compilation fixture {other}"),
  }
}

fn parse_profile(profile: &str) -> DocAdvisory {
  match profile {
    | "strict" => DocAdvisory::Strict,
    | "safety" => DocAdvisory::Safety,
    | "panics-and-safety" => DocAdvisory::PanicsAndSafety,
    | "all" => DocAdvisory::All,
    | other => panic!("Unknown documentation profile {other}"),
  }
}

fn expected_lints(case: &str, advisory: DocAdvisory) -> (i32, &'static str, &'static [&'static str]) {
  match (case, advisory) {
    | ("integration-test" | "public-library", DocAdvisory::Strict) => (101, "error", &[SAFETY]),
    | ("explicit-deny", DocAdvisory::Strict) => (101, "error", &[ERRORS, PANICS, SAFETY]),
    | (_, DocAdvisory::Strict) => (0, "warning", &[]),
    | (_, DocAdvisory::Safety) => (0, "warning", &[SAFETY]),
    | (_, DocAdvisory::PanicsAndSafety) => (0, "warning", &[PANICS, SAFETY]),
    | (_, DocAdvisory::All) => (0, "warning", &["missing_docs", ERRORS, PANICS, SAFETY]),
  }
}

fn replay(trace: &str) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint Clippy trace");
  for (step, state) in trace["profilesTest"].as_array().unwrap().iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    assert_eq!(action, if step == 0 { "init" } else { "step" }, "unexpected action at step {step}");
    let current = &state["current"];
    let case = current["name"].as_str().unwrap();
    let expected = parse_profile(state["result"].as_str().unwrap());
    let output = observe(case);
    let (exit, level, codes) = expected_lints(case, expected);
    if output.status.code() != Some(exit) {
      return Err(Divergence {
        step,
        action: action.into(),
        field: "exit status",
        expected: format!("Some({exit})"),
        actual: format!("{:?}", output.status.code()),
      });
    }
    let wanted = codes.iter().map(|code| ((*code).to_string(), level.to_string())).collect::<BTreeSet<_>>();
    let actual = diagnostics(&output).into_iter().map(|(code, level, _, _)| (code, level)).collect::<BTreeSet<_>>();
    assert_eq!(actual, wanted, "step {step} ({action}) {case} diagnostic codes and levels: {output:?}");
    let chosen = doc_advisory(
      parse_profile(current["profile"].as_str().unwrap()),
      current["primary"].as_bool().unwrap(),
      current["library"].as_bool().unwrap(),
      current["harness"].as_bool().unwrap(),
    );
    assert_eq!(chosen, expected, "step {step} ({action}) {case} advisory profile");
  }
  Ok(())
}

#[test]
fn replays_clippy_public_docs_profiles() {
  assert_eq!(replay(include_str!("data/clippy_public_docs_traces.json")), Ok(()));
}

#[test]
fn rejects_the_strict_library_trace() {
  let divergence = replay(include_str!("data/clippy_public_docs_strict_library_traces.json"));
  assert_eq!(
    divergence,
    Err(Divergence {
      step: 0,
      action: "init".into(),
      field: "exit status",
      expected: "Some(101)".into(),
      actual: "Some(0)".into(),
    })
  );
}
