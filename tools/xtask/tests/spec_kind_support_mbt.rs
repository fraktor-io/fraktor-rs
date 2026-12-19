// SPDX-License-Identifier: Apache-2.0
//! Replays spec_kind_support.qnt against the real `xtask spec-kind`: each trace state becomes a
//! repository on disk (a Cargo workspace with two library crates under `crates/`, an examples
//! package and `tools/demo-support`, with the facts of the state), and the
//! report the command prints is compared with the model's. The tests after the replay pin how the
//! command reads the declaration, which the model abstracts to five facts.
use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::{Path, PathBuf},
  process::{id, Output},
  sync::atomic::{AtomicU64, Ordering},
};

use serde_json::Value;
use spec_kind_domain::Verdict;
use workflow_verify::xtask_cli;

const TRACES: &str = include_str!("spec_kind_support_traces.json");
const SPEC: &str = "crates/lib-a/specs/a.qnt";
const SUPPORT: &str = "tools/demo-support/Cargo.toml";

/// A finding as `<CODE> <path>`.
type Report = BTreeSet<String>;

#[derive(Debug, PartialEq)]
struct Divergence {
  run:        String,
  step:       usize,
  only_model: Vec<String>,
  only_cli:   Vec<String>,
}

static TREES: AtomicU64 = AtomicU64::new(0);

fn write(root: &Path, path: &str, body: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, body).unwrap();
}

fn package(name: &str) -> String {
  format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n")
}

/// A repository with `lib-a`, `lib-b`, the examples and `tools/demo-support` in the root workspace,
/// the `interface` spec `a.qnt` and its replay through `lib-b`, and `tools/demo-support` with
/// `manifest`, which `lib-b` uses as `use_as` (`dependencies` or `dev-dependencies`). The replay
/// uses `demo-support` when `used`.
fn repository(manifest: &str, use_as: &str, used: bool) -> PathBuf {
  let root = env::temp_dir().join(format!("spec-kind-support-{}-{}", id(), TREES.fetch_add(1, Ordering::Relaxed)));
  write(&root, "crates/lib-a/Cargo.toml", &package("lib-a"));
  let lib_b = format!("{}\n[{use_as}]\ndemo-support = {{ path = \"../../tools/demo-support\" }}\n", package("lib-b"));
  write(&root, "crates/lib-b/Cargo.toml", &lib_b);
  write(&root, "examples/Cargo.toml", &package("demo-examples"));
  for dir in ["crates/lib-a", "crates/lib-b", "examples", "tools/demo-support"] {
    write(&root, &format!("{dir}/src/lib.rs"), "");
  }
  write(&root, SUPPORT, manifest);
  write(
    &root,
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/lib-a\", \"crates/lib-b\", \"examples\", \"tools/demo-support\"]\nresolver = \"2\"\n",
  );
  write(&root, SPEC, "// spec-kind: interface\nmodule m {}\n");
  let uses = if used { "use lib_b::Probe;\nuse demo_support::Helper;\n" } else { "use lib_b::Probe;\n" };
  write(&root, "crates/lib-a/tests/r.rs", uses);
  let entry = serde_json::json!({
    "spec": SPEC, "source": "crates/lib-a/tests/r.rs", "target_crate": "lib-a", "role": "positive",
  });
  write(&root, "mbt-replays/r.json", &entry.to_string());
  root
}

/// The manifest of `demo-support` with the facts it states.
fn support_manifest(declared: bool, published: bool, product: bool) -> String {
  let mut manifest = package("demo-support");
  if !published {
    manifest.push_str("publish = false\n");
  }
  if declared {
    manifest.push_str("\n[package.metadata.fraktor]\nrole = \"test-support\"\n");
  }
  if product {
    manifest.push_str("\n[dependencies]\nlib-a = { path = \"../../crates/lib-a\" }\n");
  }
  manifest
}

/// What the command reported: whether it passed, and every `[CODE] <path>:` line.
fn observe(output: &Output) -> (bool, Report) {
  let stderr = String::from_utf8_lossy(&output.stderr);
  let report = stderr
    .lines()
    .filter_map(|line| {
      let (code, rest) = line.strip_prefix('[')?.split_once("] ")?;
      Some(format!("{code} {}", rest.split_once(": ")?.0))
    })
    .collect();
  assert!(matches!(output.status.code(), Some(0 | 1)), "{stderr}");
  (output.status.success(), report)
}

fn run_cli(root: &Path) -> Output {
  xtask_cli().arg("spec-kind").arg(root).output().unwrap()
}

fn members(value: &Value) -> Vec<&str> {
  value["#set"].as_array().expect("an ITF set").iter().map(|member| member.as_str().unwrap_or_default()).collect()
}

/// The first `run[step]` whose real report departs from the model's.
fn replay(set: &str) -> Result<(), Divergence> {
  let traces: BTreeMap<String, BTreeMap<String, Vec<Value>>> = serde_json::from_str(TRACES).unwrap();
  for (run, states) in &traces[set] {
    for (step, state) in states.iter().enumerate() {
      let facts: BTreeSet<&str> = members(&state["facts"]).into_iter().collect();
      let has = |fact: &str| facts.contains(fact);
      let manifest = support_manifest(has("declared"), has("published"), has("product"));
      let use_as = if has("normal") { "dependencies" } else { "dev-dependencies" };
      let root = repository(&manifest, use_as, has("used"));
      let (cli_passes, cli) = observe(&run_cli(&root));
      fs::remove_dir_all(&root).unwrap();
      let model: Report = state["violations"]["#set"]
        .as_array()
        .unwrap()
        .iter()
        .map(|finding| format!("{} {}", finding["code"].as_str().unwrap(), finding["path"].as_str().unwrap()))
        .collect();
      let model_passes = state["passes"].as_bool().unwrap();
      assert_eq!(cli_passes, cli.is_empty(), "{run}[{step}]: the exit code follows the report");
      if (cli_passes, &cli) != (model_passes, &model) {
        return Err(Divergence {
          run: run.clone(),
          step,
          only_model: model.difference(&cli).cloned().collect(),
          only_cli: cli.difference(&model).cloned().collect(),
        });
      }
    }
  }
  Ok(())
}

fn divergence(step: usize, only_cli: &[&str]) -> Divergence {
  Divergence {
    run: "supportTest".to_owned(),
    step,
    only_model: vec![],
    only_cli: only_cli.iter().map(|line| (*line).to_owned()).collect(),
  }
}

#[test]
fn spec_kind_support_replay() {
  assert_eq!(replay("model"), Ok(()));
}

/// A declared test-support crate that `lib-b` uses as a normal dependency.
#[test]
fn normal_dependency_accepted() {
  let expected = divergence(3, &[
    "INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/a.qnt",
    "TEST_SUPPORT_MISDECLARED tools/demo-support/Cargo.toml",
  ]);
  assert_eq!(replay("normal_dependency_accepted"), Err(expected));
}

/// A declared test-support crate without `publish = false`.
#[test]
fn published_accepted() {
  let expected = divergence(5, &[
    "INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/a.qnt",
    "TEST_SUPPORT_MISDECLARED tools/demo-support/Cargo.toml",
  ]);
  assert_eq!(replay("published_accepted"), Err(expected));
}

/// A declared test-support crate that depends on a library crate.
#[test]
fn product_dependency_accepted() {
  let expected = divergence(7, &[
    "INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/a.qnt",
    "TEST_SUPPORT_MISDECLARED tools/demo-support/Cargo.toml",
  ]);
  assert_eq!(replay("product_dependency_accepted"), Err(expected));
}

/// A replay that uses a support crate that does not declare the role.
#[test]
fn undeclared_support_accepted() {
  let expected = divergence(1, &["INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/a.qnt"]);
  assert_eq!(replay("undeclared_support_accepted"), Err(expected));
}

#[test]
fn spec_kind_support_traces_cover_the_verdict() {
  let traces: BTreeMap<String, BTreeMap<String, Vec<Value>>> = serde_json::from_str(TRACES).unwrap();
  let codes: BTreeSet<String> = traces["model"]
    .values()
    .flatten()
    .flat_map(|state| state["violations"]["#set"].as_array().unwrap().clone())
    .map(|finding| finding["code"].as_str().unwrap().to_owned())
    .collect();
  assert!(codes.contains("TEST_SUPPORT_MISDECLARED"), "{:?} is never replayed", Verdict::TestSupportMisdeclared);
}

/// The exact report line and its `fix:` line, with every fact that fails.
#[test]
fn spec_kind_names_every_failing_support_fact() {
  let root = repository(&support_manifest(true, true, true), "dependencies", false);
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    "[TEST_SUPPORT_MISDECLARED] tools/demo-support/Cargo.toml: demo-support declares the test-support role but is \
     published, and is a normal or build dependency of a package, and depends on a library crate under crates/\n  fix: \
     keep a test-support crate `publish = false`, a dev-dependency of every package that uses it, and free of library \
     crates under crates/; otherwise drop the role, and the crate counts as a tool\n"
  );
}

/// A renamed dependency, a `[target.*]` table and a build dependency all count as use.
#[test]
fn spec_kind_reads_every_dependency_form() {
  let support = support_manifest(true, false, false);
  for (table, entry) in [
    ("dependencies", "helpers = { package = \"demo-support\", path = \"../../tools/demo-support\" }"),
    ("target.'cfg(unix)'.dependencies", "demo-support = { path = \"../../tools/demo-support\" }"),
    ("build-dependencies", "demo-support = { path = \"../../tools/demo-support\" }"),
  ] {
    let root = repository(&support, "dev-dependencies", false);
    let lib_b = format!("{}\n[{table}]\n{entry}\n", package("lib-b"));
    write(&root, "crates/lib-b/Cargo.toml", &lib_b);
    let output = run_cli(&root);
    fs::remove_dir_all(&root).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
      stderr.starts_with(
        "[TEST_SUPPORT_MISDECLARED] tools/demo-support/Cargo.toml: demo-support declares the test-support role but is \
         a normal or build dependency of a package\n"
      ),
      "{table}: {stderr}"
    );
  }
}

/// A role other than `test-support` is an input error, not a pass.
#[test]
fn spec_kind_rejects_an_unknown_role() {
  let manifest = support_manifest(false, false, false) + "\n[package.metadata.fraktor]\nrole = \"helper\"\n";
  let root = repository(&manifest, "dev-dependencies", true);
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    "[SPEC_KIND_INPUT] test-support declaration: tools/demo-support/Cargo.toml: unknown `package.metadata.fraktor.role` \
     \"helper\"; the only role is \"test-support\"\n"
  );
}

const PRODUCT: &str = "demo-support declares the test-support role but depends on a library crate under crates/";

/// The third fact follows every way the crate can reach a library: a tool in between, a
/// `[workspace.dependencies]` rename, a dev-dependency of its own, and a library file compiled
/// through `#[path]`.
#[test]
fn spec_kind_finds_a_library_behind_the_support_crate() {
  let support = support_manifest(true, false, false);
  for (extra, files) in [
    ("\n[dependencies]\ndemo-shim = { path = \"../demo-shim\" }\n", vec![
      (
        "tools/demo-shim/Cargo.toml",
        format!("{}\n[dependencies]\nlib-a = {{ path = \"../../crates/lib-a\" }}\n", package("demo-shim")),
      ),
      ("tools/demo-shim/src/lib.rs", String::new()),
    ]),
    ("\n[dependencies]\nhelpers.workspace = true\n", vec![]),
    ("\n[dev-dependencies]\nlib-a = { path = \"../../crates/lib-a\" }\n", vec![]),
    ("", vec![(
      "tools/demo-support/src/lib.rs",
      "#[path = \"../../../crates/lib-a/src/lib.rs\"]\nmod inner;\n".to_owned(),
    )]),
  ] {
    let root = repository(&format!("{support}{extra}"), "dev-dependencies", false);
    let workspace = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let renamed =
      format!("{workspace}\n[workspace.dependencies]\nhelpers = {{ package = \"lib-a\", path = \"crates/lib-a\" }}\n");
    write(&root, "Cargo.toml", &renamed);
    for (path, body) in &files {
      write(&root, path, body);
    }
    let output = run_cli(&root);
    fs::remove_dir_all(&root).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.starts_with(&format!("[TEST_SUPPORT_MISDECLARED] {SUPPORT}: {PRODUCT}\n")), "{extra}: {stderr}");
  }
}

/// A `[workspace.dependencies]` rename does not hide a normal dependency on the support crate.
#[test]
fn spec_kind_reads_a_renamed_workspace_dependency() {
  let root = repository(&support_manifest(true, false, false), "dev-dependencies", false);
  let workspace = fs::read_to_string(root.join("Cargo.toml")).unwrap();
  write(&root, "Cargo.toml", &format!("{workspace}\n[workspace.dependencies]\nhelpers = {{ package = \"demo-support\", path = \"tools/demo-support\" }}\n"));
  write(&root, "crates/lib-b/Cargo.toml", &format!("{}\n[dependencies]\nhelpers.workspace = true\n", package("lib-b")));
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(
    stderr.starts_with(&format!(
      "[TEST_SUPPORT_MISDECLARED] {SUPPORT}: demo-support declares the test-support role but is a normal or build dependency of a package\n"
    )),
    "{stderr}"
  );
}

/// A replay judged by the library crates it drives: one that names only a test-support crate is
/// not public, so an `interface` spec rejects it.
#[test]
fn spec_kind_needs_a_library_behind_a_support_only_replay() {
  let root = repository(&support_manifest(true, false, false), "dev-dependencies", true);
  write(&root, "crates/lib-a/tests/r.rs", "use demo_support::Helper;\n");
  let entry = serde_json::json!({"spec": SPEC, "source": "crates/lib-a/tests/r.rs", "target_crate": "demo-support", "role": "positive"});
  write(&root, "mbt-replays/r.json", &entry.to_string());
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(stderr.starts_with(&format!("[INTERFACE_REPLAY_OFF_SURFACE] {SPEC}: replay r names no library crate, only test-support crates\n")), "{stderr}");
}
