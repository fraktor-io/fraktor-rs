// SPDX-License-Identifier: Apache-2.0
//! Replays spec_kind_pair.qnt against the real `xtask spec-kind`: each trace state becomes a
//! repository on disk with `x.qnt`, and with `x_contract.qnt` and `z_contract.qnt` when the state
//! has them, their `// spec-pair:` lines as the facts say, and the report the command prints is
//! compared with the model's. The tests after the replay pin how the command reads the line.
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

const TRACES: &str = include_str!("spec_kind_pair_traces.json");
const X: &str = "crates/lib-a/specs/x.qnt";
const Y: &str = "crates/lib-a/specs/x_contract.qnt";
const Z: &str = "crates/lib-a/specs/z_contract.qnt";
/// The mechanism and the contract, with the same shape as the pair of `spec_kind_mbt.rs`, so that
/// a judged pair keeps a variable of its own in every dimension.
const MECHANISM: &str =
  "module x {\n  var on: bool\n  var held: bool\n  var depth: int\n  val invariant = depth <= 2\n}\n";
const CONTRACT: &str = "module x_contract {\n  var on: bool\n  var outcome: int\n  val invariant = outcome <= 2\n}\n";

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

/// A spec with its header and its `quint-verify/` registration.
fn spec(root: &Path, path: &str, kind: &str, pair: Option<&str>, body: &str) {
  let line = pair.map(|name| format!("// spec-pair: {name}\n")).unwrap_or_default();
  write(root, path, &format!("// spec-kind: {kind}\n{line}{body}"));
  let main = path.rsplit('/').next().and_then(|name| name.strip_suffix(".qnt")).unwrap();
  let registration = serde_json::json!({"spec": path, "main": main, "invariant": "invariant"});
  write(root, &format!("quint-verify/{}.json", path.replace('/', "-")), &registration.to_string());
}

fn repository() -> PathBuf {
  let root = env::temp_dir().join(format!("spec-kind-pair-{}-{}", id(), TREES.fetch_add(1, Ordering::Relaxed)));
  write(&root, "crates/lib-a/Cargo.toml", "[package]\nname = \"lib-a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  write(&root, "crates/lib-a/src/lib.rs", "");
  write(&root, "Cargo.toml", "[workspace]\nmembers = [\"crates/lib-a\"]\nresolver = \"2\"\n");
  fs::create_dir_all(root.join("mbt-replays")).unwrap();
  root
}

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

/// The first `run[step]` whose real report departs from the model's.
fn replay(set: &str) -> Result<(), Divergence> {
  let traces: BTreeMap<String, BTreeMap<String, Vec<Value>>> = serde_json::from_str(TRACES).unwrap();
  for (run, states) in &traces[set] {
    for (step, state) in states.iter().enumerate() {
      let facts: BTreeSet<&str> =
        state["facts"]["#set"].as_array().unwrap().iter().map(|fact| fact.as_str().unwrap()).collect();
      let has = |fact: &str| facts.contains(fact);
      let root = repository();
      spec(&root, X, "impl", has("xDeclares").then_some("x_contract.qnt"), MECHANISM);
      if has("contract") {
        let line = if has("contractElsewhere") { Some("w.qnt") } else { has("contractDeclares").then_some("x.qnt") };
        spec(&root, Y, if has("contractImpl") { "impl" } else { "interface" }, line, CONTRACT);
      }
      if has("orphan") {
        spec(&root, Z, "interface", None, "module z_contract {\n  var on: bool\n  val invariant = on\n}\n");
      }
      let (cli_passes, cli) = observe(&run_cli(&root));
      fs::remove_dir_all(&root).unwrap();
      let model: Report = state["violations"]["#set"]
        .as_array()
        .unwrap()
        .iter()
        .map(|finding| format!("{} {}", finding["code"].as_str().unwrap(), finding["path"].as_str().unwrap()))
        .collect();
      assert_eq!(cli_passes, cli.is_empty(), "{run}[{step}]: the exit code follows the report");
      if (cli_passes, &cli) != (state["passes"].as_bool().unwrap(), &model) {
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

fn divergence(step: usize, only_cli: &str) -> Divergence {
  Divergence { run: "pairDeclarationTest".to_owned(), step, only_model: vec![], only_cli: vec![only_cli.to_owned()] }
}

#[test]
fn spec_kind_pair_replay() {
  assert_eq!(replay("model"), Ok(()));
}

/// An interface spec and an impl spec split by name with no `// spec-pair:` in either.
#[test]
fn undeclared_split_accepted() {
  let expected = divergence(1, "PAIR_UNDECLARED crates/lib-a/specs/x_contract.qnt");
  assert_eq!(replay("undeclared_split_accepted"), Err(expected));
}

/// A contract that names its mechanism, which does not name it back.
#[test]
fn one_sided_accepted() {
  let expected = divergence(2, "PAIR_ONE_SIDED crates/lib-a/specs/x_contract.qnt");
  assert_eq!(replay("one_sided_accepted"), Err(expected));
}

/// A contract that names a counterpart that does not exist.
#[test]
fn dangling_accepted() {
  let expected = divergence(6, "PAIR_DANGLING crates/lib-a/specs/x_contract.qnt");
  assert_eq!(replay("dangling_accepted"), Err(expected));
}

/// A mutual declaration of two `impl` specs.
#[test]
fn kinds_accepted() {
  let expected = Divergence {
    run:        "pairDeclarationTest".to_owned(),
    step:       4,
    only_model: vec![],
    only_cli:   vec![
      "PAIR_KINDS crates/lib-a/specs/x.qnt".to_owned(),
      "PAIR_KINDS crates/lib-a/specs/x_contract.qnt".to_owned(),
    ],
  };
  assert_eq!(replay("kinds_accepted"), Err(expected));
}

/// A `<stem>_contract.qnt` with no `<stem>.qnt` beside it.
#[test]
fn unmatched_accepted() {
  let expected = divergence(10, "PAIR_UNMATCHED crates/lib-a/specs/z_contract.qnt");
  assert_eq!(replay("unmatched_accepted"), Err(expected));
}

#[test]
fn spec_kind_pair_traces_cover_every_declaration_verdict() {
  let traces: BTreeMap<String, BTreeMap<String, Vec<Value>>> = serde_json::from_str(TRACES).unwrap();
  let codes: BTreeSet<String> = traces["model"]
    .values()
    .flatten()
    .flat_map(|state| state["violations"]["#set"].as_array().unwrap().clone())
    .map(|finding| finding["code"].as_str().unwrap().to_owned())
    .collect();
  for (verdict, code) in [
    (Verdict::PairOneSided, "PAIR_ONE_SIDED"),
    (Verdict::PairDangling, "PAIR_DANGLING"),
    (Verdict::PairKinds, "PAIR_KINDS"),
    (Verdict::PairUndeclared, "PAIR_UNDECLARED"),
    (Verdict::PairUnmatched, "PAIR_UNMATCHED"),
  ] {
    assert!(codes.contains(code), "{verdict:?} is never replayed");
  }
}

/// The line must be one bare `.qnt` name right after `// spec-kind:`; anything else is an input
/// error, not a pass.
#[test]
fn spec_kind_reads_the_pair_line_strictly() {
  for (header, reason) in [
    (
      "// spec-kind: impl\n// other\n// spec-pair: x_contract.qnt\n",
      "`// spec-pair:` is not the line right after `// spec-kind:`",
    ),
    ("// spec-kind: impl\n// spec-pair: x_contract.qnt\n// spec-pair: y.qnt\n", "more than one `// spec-pair:` line"),
    (
      "// spec-kind: impl\n// spec-pair: ../other/x_contract.qnt\n",
      "`// spec-pair: ../other/x_contract.qnt` is not a `.qnt` file name in the same directory",
    ),
  ] {
    let root = repository();
    write(&root, X, &format!("{header}{MECHANISM}"));
    let output = run_cli(&root);
    fs::remove_dir_all(&root).unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(String::from_utf8(output.stderr).unwrap(), format!("[SPEC_KIND_INPUT] {X}: {reason}\n"), "{header}");
  }
}

/// A comment about `spec-pair` that is not the declaration is an input error, not a spec without
/// one: a missing space, a missing colon, and a line after the first `module`.
#[test]
fn spec_kind_rejects_a_malformed_pair_line() {
  for (text, reason) in [
    (
      format!("// spec-kind: impl\n//spec-pair: x_contract.qnt\n{MECHANISM}"),
      "`//spec-pair: x_contract.qnt` is not written `// spec-pair: <file name>`",
    ),
    (
      format!("// spec-kind: impl\n// spec-pair x_contract.qnt\n{MECHANISM}"),
      "`// spec-pair x_contract.qnt` is not written `// spec-pair: <file name>`",
    ),
    (
      format!("// spec-kind: impl\n{MECHANISM}// spec-pair: x_contract.qnt\n"),
      "`// spec-pair: x_contract.qnt` comes after the first `module`; the declaration belongs in the header",
    ),
  ] {
    let root = repository();
    write(&root, X, &text);
    let output = run_cli(&root);
    fs::remove_dir_all(&root).unwrap();
    assert_eq!(
      (output.status.code(), String::from_utf8(output.stderr).unwrap()),
      (Some(1), format!("[SPEC_KIND_INPUT] {X}: {reason}\n")),
      "{text}"
    );
  }
}

/// A `<stem>_contract.qnt` beside `<stem>.qnt` that neither declares is still judged while it is
/// reported: a contract that observes every state variable of the mechanism is undistinguished as
/// well as undeclared.
#[test]
fn spec_kind_judges_an_undeclared_pair_by_its_names() {
  let root = repository();
  spec(&root, X, "impl", None, MECHANISM);
  spec(
    &root,
    Y,
    "interface",
    None,
    &CONTRACT.replace("var outcome: int", "var outcome: int\n  var held: bool\n  var depth: int"),
  );
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(stderr.contains(&format!("[PAIR_UNDISTINGUISHED] {Y}: {X} has no state variable of its own")), "{stderr}");
  assert!(
    stderr.contains(&format!(
      "[PAIR_UNDECLARED] {Y}: {X} is beside it, but the two do not declare each other with `// spec-pair:`"
    )),
    "{stderr}"
  );
}

/// A declared pair under any names is judged like a `<stem>_contract.qnt` pair: the contract
/// below reads the mechanism's `held`, and the line alone passes when the pair is sound.
#[test]
fn spec_kind_judges_a_declared_pair_under_any_name() {
  for (contract, expected) in [
    (CONTRACT.replace("x_contract", "api"), None),
    (
      CONTRACT.replace("x_contract", "api").replace("outcome <= 2", "outcome <= 2 and held"),
      Some("[CONTRACT_INVARIANT_READS_IMPL] crates/lib-a/specs/api.qnt: "),
    ),
  ] {
    let root = repository();
    spec(&root, X, "impl", Some("api.qnt"), MECHANISM);
    spec(&root, "crates/lib-a/specs/api.qnt", "interface", Some("x.qnt"), &contract);
    let output = run_cli(&root);
    fs::remove_dir_all(&root).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    match expected {
      | None => assert_eq!((output.status.code(), stderr.as_str()), (Some(0), "")),
      | Some(prefix) => assert!(stderr.starts_with(prefix), "{stderr}"),
    }
  }
}
