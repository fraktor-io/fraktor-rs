// SPDX-License-Identifier: Apache-2.0
//! Replays spec_kind.qnt against the real `xtask spec-kind`: each trace state
//! becomes a repository on disk (a Cargo workspace with two library crates under
//! `crates/` and an examples package, a tool in its own workspace under `tools/`,
//! the spec files and `mbt-replays/`), and the report the command prints is
//! compared with the model's. The tests after the replay pin how the command reads
//! replay sources, which the model abstracts to a host and the packages named.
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

const TRACES: &str = include_str!("spec_kind_traces.json");
/// The root workspace members; `tools/demo-tool` is a workspace of its own, as the real tools are.
const MEMBERS: [(&str, &str); 3] =
  [("lib-a", "crates/lib-a"), ("lib-b", "crates/lib-b"), ("demo-examples", "examples")];

/// A finding as `<CODE> <path>`.
type Report = BTreeSet<String>;

#[derive(Debug, PartialEq)]
struct Divergence {
  run:        String,
  step:       usize,
  only_model: Vec<String>,
  only_cli:   Vec<String>,
}

/// Tests replay in parallel threads of one process, so each repository takes its own number.
static TREES: AtomicU64 = AtomicU64::new(0);

fn members(value: &Value) -> &[Value] {
  value["#set"].as_array().expect("an ITF set")
}

fn text(value: &Value) -> &str {
  value.as_str().expect("a string")
}

fn write(root: &Path, path: &str, body: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, body).unwrap();
}

fn fresh_root() -> PathBuf {
  let root = env::temp_dir().join(format!("spec-kind-{}-{}", id(), TREES.fetch_add(1, Ordering::Relaxed)));
  let package = |name: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  for (name, dir) in MEMBERS {
    write(&root, &format!("{dir}/Cargo.toml"), &package(name));
    write(&root, &format!("{dir}/src/lib.rs"), "");
  }
  write(&root, "tools/demo-tool/Cargo.toml", &(package("demo-tool") + "\n[workspace]\n"));
  write(&root, "tools/demo-tool/src/lib.rs", "");
  let list: Vec<String> = MEMBERS.iter().map(|(_, dir)| format!("\"{dir}\"")).collect();
  write(&root, "Cargo.toml", &format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", list.join(", ")));
  fs::create_dir_all(root.join("mbt-replays")).unwrap();
  root
}

const IMPL: &str = "crates/lib-b/specs/c.qnt";
const CONTRACT: &str = "crates/lib-b/specs/c_contract.qnt";

/// The body of a spec. The pair `c.qnt` and `c_contract.qnt` share `on` and an invariant named
/// `bounded`; the impl spec has `held` and `mark` as state of its own, its invariant reads `depth`,
/// and its replay compares `mark`. A merged dimension gives the contract all of them, and `leak`
/// makes the contract's invariant read `held`.
fn module_body(path: &str, merged: &BTreeSet<&str>) -> String {
  let has = |dimension: &str| merged.contains(dimension);
  match path {
    | IMPL => "module c {\n  var on: bool\n  var held: bool\n  var depth: int\n  var mark: int\n  val bounded = depth \
               <= 2\n  val invariant = bounded\n}\n"
      .to_owned(),
    | CONTRACT => {
      let held = if has("state") || has("leak") { "  var held: bool\n" } else { "" };
      let mark = if has("state") { "  var mark: int\n" } else { "" };
      let depth = if has("invariant") { "depth <= 2 and " } else { "" };
      let leak = if has("leak") { " and held" } else { "" };
      let bound = if has("empty") { "true".to_owned() } else { format!("{depth}outcome <= 2{leak}") };
      let own = format!("{held}{mark}");
      format!(
        "module c_contract {{\n  var on: bool\n  var outcome: int\n  var depth: int\n{own}  val bounded = {bound}\n  val \
         invariant = bounded\n}}\n"
      )
    },
    | _ => "module m {}\n".to_owned(),
  }
}

/// The `State` a replay of a pair spec compares; none for any other spec.
fn compared_state(spec: &str, merged: &BTreeSet<&str>) -> &'static str {
  match (spec, merged.contains("compared")) {
    | (IMPL, _) => {
      "#[derive(serde::Deserialize)]\nstruct S {\n  on: bool,\n  #[serde(rename = \"mark\")]\n  tally: i64,\n}\n"
    },
    | (CONTRACT, false) => "#[derive(Deserialize)]\nstruct S {\n  on: bool,\n  outcome: i64,\n}\n",
    | (CONTRACT, true) => "#[derive(Deserialize)]\nstruct S {\n  on: bool,\n  outcome: i64,\n  mark: i64,\n}\n",
    | _ => "",
  }
}

/// Write one trace state as a repository: specs with their headers and bodies, the invariant of
/// each in `quint-verify/`, and each replay with `target_crate` `lib-a` and a source that names its
/// `extra` package by `use` only, and compares a `State` when its spec is one of the pair. An
/// in-crate source sits directly in `src/`, two directories down, or in `src/tests/`.
fn write_state(root: &Path, state: &Value) {
  let merged: BTreeSet<&str> = members(&state["merged"]).iter().map(text).collect();
  let headers = state["specs"]["#map"].as_array().expect("an ITF map");
  let kind = |path: &str| headers.iter().find(|pair| text(&pair[0]) == path).map_or("absent", |pair| text(&pair[1]));
  // The pair declares itself in both headers when it is a sound split, as the model's
  // `declaresPair` says: `c.qnt` is `impl` and `c_contract.qnt` is `interface` (section 3.4).
  let sound = kind(IMPL) == "impl" && kind(CONTRACT) == "interface";
  for pair in headers {
    let path = text(&pair[0]);
    let counterpart = match path {
      | IMPL if sound => "// spec-pair: c_contract.qnt\n",
      | CONTRACT if sound => "// spec-pair: c.qnt\n",
      | _ => "",
    };
    let header = match text(&pair[1]) {
      | "absent" => continue,
      | "none" => String::new(),
      | kind => format!("// spec-kind: {kind}\n{counterpart}"),
    };
    write(root, path, &format!("// SPDX-License-Identifier: Apache-2.0\n{header}{}", module_body(path, &merged)));
    let main =
      path.rsplit('/').next().and_then(|name| name.strip_suffix(".qnt")).filter(|_| [IMPL, CONTRACT].contains(&path));
    let registration = serde_json::json!({"spec": path, "main": main.unwrap_or("m"), "invariant": "invariant"});
    write(root, &format!("quint-verify/{}.json", path.replace('/', "-")), &registration.to_string());
  }
  for (n, replay) in members(&state["replays"]).iter().enumerate() {
    let extra = text(&replay["extra"]);
    let mut uses = if extra.is_empty() { String::new() } else { format!("use {}::Probe;\n", extra.replace('-', "_")) };
    let compared = compared_state(text(&replay["spec"]), &merged);
    if !compared.is_empty() {
      uses.push_str(&format!("{compared}struct R;\nimpl quint_connect::Driver for R {{\n  type State = S;\n}}\n"));
    }
    let source = match (text(&replay["host"]), n % 3) {
      | ("external", _) => format!("crates/lib-a/tests/replay_{n}.rs"),
      | (_, 0) => format!("crates/lib-a/src/replay_{n}.rs"),
      | (_, 1) => format!("crates/lib-a/src/a/b/replay_{n}.rs"),
      | _ => format!("crates/lib-a/src/tests/replay_{n}.rs"),
    };
    write(root, &source, &uses);
    let entry = serde_json::json!({
      "spec": text(&replay["spec"]), "source": source, "target_crate": "lib-a", "role": "positive", "mode": "quint-connect",
    });
    write(root, &format!("mbt-replays/replay-{n}.json"), &entry.to_string());
  }
}

fn run_cli(root: &Path) -> Output {
  xtask_cli().arg("spec-kind").arg(root).output().unwrap()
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

fn expected(state: &Value) -> (bool, Report) {
  let report = members(&state["violations"])
    .iter()
    .map(|finding| format!("{} {}", text(&finding["code"]), text(&finding["path"])))
    .collect();
  (state["passes"].as_bool().unwrap(), report)
}

/// The first `run[step]` whose real report departs from the model's.
fn replay(set: &str) -> Result<(), Divergence> {
  let traces: BTreeMap<String, BTreeMap<String, Vec<Value>>> = serde_json::from_str(TRACES).unwrap();
  for (run, states) in &traces[set] {
    for (step, state) in states.iter().enumerate() {
      let root = fresh_root();
      write_state(&root, state);
      let (cli_passes, cli) = observe(&run_cli(&root));
      fs::remove_dir_all(&root).unwrap();
      let (model_passes, model) = expected(state);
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

fn divergence(run: &str, step: usize, only_cli: &str) -> Divergence {
  Divergence { run: run.to_owned(), step, only_model: vec![], only_cli: vec![only_cli.to_owned()] }
}

#[test]
fn spec_kind_replay() {
  assert_eq!(replay("model"), Ok(()));
}

#[test]
fn interface_accepts_in_crate() {
  let expected = divergence("inCrateInterfaceTest", 2, "INTERFACE_REPLAY_IN_CRATE crates/lib-a/specs/a.qnt");
  assert_eq!(replay("interface_accepts_in_crate"), Err(expected));
}

#[test]
fn interface_accepts_non_library() {
  let expected = divergence("examplesInterfaceTest", 2, "INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/b.qnt");
  assert_eq!(replay("interface_accepts_non_library"), Err(expected));
}

#[test]
fn undeclared_accepted() {
  let expected = divergence("undeclaredTest", 1, "KIND_UNDECLARED crates/lib-b/specs/c.qnt");
  assert_eq!(replay("undeclared_accepted"), Err(expected));
}

#[test]
fn understated_accepted() {
  let expected = divergence("understatedTest", 1, "KIND_UNDERSTATED crates/lib-a/specs/a.qnt");
  assert_eq!(replay("understated_accepted"), Err(expected));
}

#[test]
fn contract_invariant_empty_accepted() {
  let expected = divergence("pairTest", 13, "CONTRACT_INVARIANT_EMPTY crates/lib-b/specs/c_contract.qnt");
  assert_eq!(replay("contract_invariant_empty_accepted"), Err(expected));
}

#[test]
fn contract_invariant_accepted() {
  let expected = divergence("pairTest", 9, "CONTRACT_INVARIANT_READS_IMPL crates/lib-b/specs/c_contract.qnt");
  assert_eq!(replay("contract_invariant_accepted"), Err(expected));
}

#[test]
fn pair_accepted() {
  let expected = divergence("pairTest", 5, "PAIR_UNDISTINGUISHED crates/lib-b/specs/c_contract.qnt");
  assert_eq!(replay("pair_accepted"), Err(expected));
}

fn code(verdict: Verdict) -> Option<&'static str> {
  match verdict {
    | Verdict::Allowed => None,
    | Verdict::InterfaceReplayInCrate => Some("INTERFACE_REPLAY_IN_CRATE"),
    | Verdict::InterfaceReplayOffSurface => Some("INTERFACE_REPLAY_OFF_SURFACE"),
    | Verdict::KindUndeclared => Some("KIND_UNDECLARED"),
    | Verdict::KindUnderstated => Some("KIND_UNDERSTATED"),
    | Verdict::TestSupportMisdeclared => Some("TEST_SUPPORT_MISDECLARED"),
    | Verdict::PairUndistinguished => Some("PAIR_UNDISTINGUISHED"),
    | Verdict::ContractInvariantReadsImpl => Some("CONTRACT_INVARIANT_READS_IMPL"),
    | Verdict::ContractInvariantEmpty => Some("CONTRACT_INVARIANT_EMPTY"),
    | Verdict::PairOneSided
    | Verdict::PairDangling
    | Verdict::PairKinds
    | Verdict::PairUndeclared
    | Verdict::PairUnmatched => None,
  }
}

#[test]
fn spec_kind_traces_cover_every_verdict() {
  let traces: BTreeMap<String, BTreeMap<String, Vec<Value>>> = serde_json::from_str(TRACES).unwrap();
  let states = || traces["model"].values().flatten();
  let reported: BTreeSet<&str> =
    states().flat_map(|state| members(&state["violations"])).map(|finding| text(&finding["code"])).collect();
  assert!(states().any(|state| state["passes"] == true), "Allowed is never replayed");
  for verdict in [
    Verdict::Allowed,
    Verdict::InterfaceReplayInCrate,
    Verdict::InterfaceReplayOffSurface,
    Verdict::KindUndeclared,
    Verdict::KindUnderstated,
    Verdict::PairUndistinguished,
    Verdict::ContractInvariantReadsImpl,
    Verdict::ContractInvariantEmpty,
  ] {
    assert!(code(verdict).is_none_or(|label| reported.contains(label)), "{verdict:?} is never replayed");
  }
}

/// The header reader outside the model: a line after `module` is no header, and a kind must be
/// known.
#[test]
fn spec_kind_reads_headers_and_kinds() {
  let root = fresh_root();
  write(&root, "crates/lib-a/specs/late.qnt", "module m {}\n// spec-kind: interface\n");
  let stderr = String::from_utf8(run_cli(&root).stderr).unwrap();
  assert!(stderr.starts_with("[KIND_UNDECLARED] crates/lib-a/specs/late.qnt: "), "{stderr}");
  write(&root, "crates/lib-b/specs/odd.qnt", "// spec-kind: contract\nmodule m {}\n");
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    "[SPEC_KIND_INPUT] crates/lib-b/specs/odd.qnt: unknown kind `contract`\n"
  );
}

/// `--warn` prints the count as the first GitHub warning, since GitHub shows ten per step, then
/// every finding, and exits 0; it still exits 1 on an input it cannot read.
#[test]
fn spec_kind_warns_with_the_count() {
  let root = fresh_root();
  write(&root, "crates/lib-a/specs/a.qnt", "module m {}\n");
  write(&root, "crates/lib-b/specs/b.qnt", "module m {}\n");
  let output = xtask_cli().arg("spec-kind").arg(&root).arg("--warn").output().unwrap();
  let stdout = String::from_utf8(output.stdout).unwrap();
  assert_eq!(output.status.code(), Some(0), "{stdout}");
  let warnings: Vec<&str> = stdout.lines().filter(|line| line.starts_with("::warning title=spec-kind::")).collect();
  assert_eq!(warnings.len(), 2, "{stdout}");
  assert!(
    warnings[0].starts_with("::warning title=spec-kind::[KIND_UNDECLARED] crates/lib-a/specs/a.qnt: "),
    "{stdout}"
  );
  assert!(warnings[0].contains("%0A  fix: "), "{stdout}");
  let count = "2 findings across 2 specs read; they stay warnings until they reach zero (#1893)";
  assert_eq!(stdout.lines().next(), Some(format!("::warning title=spec-kind count::{count}").as_str()), "{stdout}");
  assert!(stdout.ends_with(&format!("spec-kind: {count}\n")), "{stdout}");
  write(&root, "crates/lib-b/specs/b.qnt", "// spec-kind: contract\nmodule m {}\n");
  let output = xtask_cli().arg("spec-kind").arg(&root).arg("--warn").output().unwrap();
  fs::remove_dir_all(&root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    "[SPEC_KIND_INPUT] crates/lib-b/specs/b.qnt: unknown kind `contract`\n"
  );
}

/// The exact report lines outside the `(code, path)` pairs the replay compares: the detail naming
/// the package, the `fix:` line, and `--list`.
#[test]
fn spec_kind_prints_details_hints_and_listing() {
  let root = fresh_root();
  write(&root, "crates/lib-a/specs/a.qnt", "// spec-kind: interface\nmodule m {}\n");
  write(&root, "crates/lib-a/tests/r.rs", "");
  let entry = r#"{"spec": "crates/lib-a/specs/a.qnt", "source": "crates/lib-a/tests/r.rs", "target_crate": "demo-examples", "role": "positive"}"#;
  write(&root, "mbt-replays/r.json", entry);
  let output = xtask_cli().arg("spec-kind").arg(&root).arg("--list").output().unwrap();
  fs::remove_dir_all(&root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stdout).unwrap(),
    "crates/lib-a/specs/a.qnt interface\n  r external non-library:demo-examples\n"
  );
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    "[INTERFACE_REPLAY_OFF_SURFACE] crates/lib-a/specs/a.qnt: replay r names demo-examples\n  fix: replay through \
     library crates under crates/ only: a tool or the examples package is not public API\n"
  );
}

const SPEC: &str = "crates/lib-a/specs/a.qnt";

/// A repository with `a.qnt` declaring `kind` and one positive replay `r` of it from `source`
/// with `target_crate` `lib-a`, plus `files`. Returns the exit code and stderr.
fn run_replay(kind: &str, source: &str, files: &[(&str, &str)]) -> (Option<i32>, String) {
  let root = fresh_root();
  write(&root, SPEC, &format!("// spec-kind: {kind}\nmodule m {{}}\n"));
  for (path, body) in files {
    write(&root, path, body);
  }
  let entry = serde_json::json!({"spec": SPEC, "source": source, "target_crate": "lib-a", "role": "positive"});
  write(&root, "mbt-replays/r.json", &entry.to_string());
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  (output.status.code(), String::from_utf8(output.stderr).unwrap())
}

/// The first report line for an interface spec replayed from `crates/lib-a/tests/r.rs`.
fn first_finding(files: &[(&str, &str)]) -> String {
  let (code, stderr) = run_replay("interface", "crates/lib-a/tests/r.rs", files);
  assert_eq!(code, Some(1), "{stderr}");
  stderr.lines().next().unwrap_or_default().to_owned()
}

fn off_surface(package: &str) -> String {
  format!("[INTERFACE_REPLAY_OFF_SURFACE] {SPEC}: replay r names {package}")
}

fn in_crate(detail: &str) -> String {
  format!("[INTERFACE_REPLAY_IN_CRATE] {SPEC}: replay r {detail}")
}

/// A crate of a `tools/` workspace is not in the root `cargo metadata`, and is still no library,
/// under its `[lib] name` when it has one.
#[test]
fn spec_kind_names_a_tool_outside_the_root_workspace() {
  assert_eq!(first_finding(&[("crates/lib-a/tests/r.rs", "use demo_tool::Probe;\n")]), off_surface("demo-tool"));
  let renamed = "[package]\nname = \"other-tool\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\nname = \
                 \"renamed_tool\"\npath = \"lib.rs\"\n\n[workspace]\n";
  let files = [
    ("tools/other-tool/Cargo.toml", renamed),
    ("tools/other-tool/lib.rs", ""),
    ("crates/lib-a/tests/r.rs", "use renamed_tool::Probe;\n"),
  ];
  assert_eq!(first_finding(&files), off_surface("other-tool"));
}

/// Every way a source can root a path at a package names it.
#[test]
fn spec_kind_names_every_path_root_form() {
  for body in [
    "use ::demo_examples::Probe;\n",
    "use demo_examples as ex;\n",
    "extern crate demo_examples as ex;\n",
    "fn f() { demo_examples :: Probe(); }\n",
    "fn f() { assert!(::demo_examples::probe()); }\n",
    "fn f() { return ::demo_examples::probe(); }\n",
  ] {
    assert_eq!(first_finding(&[("crates/lib-a/tests/r.rs", body)]), off_surface("demo-examples"), "{body}");
  }
}

/// A comment, a string or a nested path segment of the same name is no use of the package.
#[test]
fn spec_kind_ignores_comments_strings_and_nested_segments() {
  let body = "// demo_examples::Probe\nconst S: &str = \"demo_examples::Probe\";\nuse lib_a::demo_examples::Probe;\n";
  let (code, stderr) = run_replay("interface", "crates/lib-a/tests/r.rs", &[("crates/lib-a/tests/r.rs", body)]);
  assert_eq!((code, stderr.as_str()), (Some(0), ""));
}

/// A helper module of the test crate counts as part of the replay, by `mod` and by `#[path]`.
#[test]
fn spec_kind_reads_helper_modules() {
  let helper = "use demo_examples::Probe;\n";
  for (root_file, module) in [
    ("mod common;\n", "crates/lib-a/tests/common/mod.rs"),
    ("mod common;\n", "crates/lib-a/tests/common.rs"),
    ("#[path = \"support/probe.rs\"] mod probe;\n", "crates/lib-a/tests/support/probe.rs"),
    ("mod outer { mod inner; }\n", "crates/lib-a/tests/outer/inner.rs"),
    ("mod outer { #[path = \"probe.rs\"] mod probe; }\n", "crates/lib-a/tests/outer/probe.rs"),
  ] {
    let files = [("crates/lib-a/tests/r.rs", root_file), (module, helper)];
    assert_eq!(first_finding(&files), off_surface("demo-examples"), "{module}");
  }
  let nested = [
    ("crates/lib-a/tests/r.rs", "mod common;\n"),
    ("crates/lib-a/tests/common.rs", "mod inner;\n"),
    ("crates/lib-a/tests/common/inner.rs", helper),
  ];
  assert_eq!(first_finding(&nested), off_surface("demo-examples"), "a module of a non-mod.rs file");
}

/// A test crate that compiles a file under `src/` is in-crate.
#[test]
fn spec_kind_rejects_a_path_include_of_src() {
  let files = [
    ("crates/lib-a/tests/r.rs", "#[path = \"../src/private.rs\"] mod private;\n"),
    ("crates/lib-a/src/private.rs", "pub(crate) fn hidden() {}\n"),
  ];
  assert_eq!(first_finding(&files), in_crate("compiles crates/lib-a/src/private.rs"));
}

/// A source outside `src/` that the library pulls in by `#[path]` runs in-crate.
#[test]
fn spec_kind_rejects_a_source_the_library_includes() {
  let files = [
    ("crates/lib-a/tests/r.rs", ""),
    ("crates/lib-a/src/lib.rs", "#[cfg(test)]\n#[path = \"../tests/r.rs\"]\nmod r;\n"),
  ];
  let expected = in_crate("runs from crates/lib-a/tests/r.rs, which crates/lib-a/src/lib.rs includes by `#[path]`");
  assert_eq!(first_finding(&files), expected);
}

/// An item rustdoc hides, or one the `test-support` feature gates, is not public API.
#[test]
fn spec_kind_rejects_hidden_and_test_support_items() {
  for (library, body, name) in [
    (
      "#[doc(hidden)]\npub mod test_support { pub struct Probe; }\n",
      "use lib_a::test_support::Probe;\n",
      "test_support",
    ),
    (
      "#[cfg(feature = \"test-support\")]\npub mod support { pub struct Probe; }\n",
      "use lib_a::support::Probe;\n",
      "support",
    ),
    (
      "pub mod api {\n  #[doc(hidden)]\n  pub fn backdoor() {}\n}\n",
      "fn f() { lib_a::api::backdoor(); }\n",
      "backdoor",
    ),
    ("#[doc(hidden)]\npub struct Probe;\n", "use lib_a::{Probe};\n", "Probe"),
    ("#[cfg(any(test, feature = \"test-support\"))]\npub mod probes {}\n", "use lib_a::probes;\n", "probes"),
    (
      "pub struct S;\nimpl S {\n  #[doc(hidden)]\n  pub fn backdoor(&self) {}\n}\n",
      "fn f(s: lib_a::S) { s.backdoor(); }\n",
      "backdoor",
    ),
    (
      "pub struct S;\n#[cfg(feature = \"test-support\")]\nimpl S {\n  pub fn poke() {}\n}\n",
      "fn f() { lib_a::S::poke(); }\n",
      "poke",
    ),
  ] {
    let files = [("crates/lib-a/src/lib.rs", library), ("crates/lib-a/tests/r.rs", body)];
    let detail = format!("uses `{name}` of lib-a, hidden from rustdoc or gated by `test-support`");
    assert_eq!(first_finding(&files), in_crate(&detail), "{library}");
  }
}

/// A hidden trait method stays hidden when types implement it, and a trait impl of the same
/// name in another library is no visible definition either.
#[test]
fn spec_kind_rejects_a_hidden_trait_method_its_impls_do_not_shadow() {
  let library = "pub trait Ctx {\n  #[doc(hidden)]\n  fn erased(&self);\n}\npub struct S;\nimpl Ctx for S {\n  fn \
                 erased(&self) {}\n}\n";
  let other =
    "pub struct T;\npub trait Other {\n  fn other(&self);\n}\nimpl lib_a::Ctx for T {\n  fn erased(&self) {}\n}\n";
  let files = [
    ("crates/lib-a/src/lib.rs", library),
    ("crates/lib-b/src/lib.rs", other),
    ("crates/lib-a/tests/r.rs", "use lib_a::Ctx;\nfn f(s: lib_a::S) { s.erased(); }\n"),
  ];
  let detail = "uses `erased` of lib-a, hidden from rustdoc or gated by `test-support`";
  assert_eq!(first_finding(&files), in_crate(detail));
}

/// A replay file that pulls in code by a form the reader does not follow is an input error, not
/// a pass.
#[test]
fn spec_kind_fails_closed_on_unfollowed_includes() {
  for (body, form) in [
    ("include!(\"../src/private.rs\");\n", "`include!`"),
    ("#[cfg_attr(test, path = \"../src/private.rs\")]\nmod private;\n", "`#[cfg_attr(..., path = ...)]`"),
  ] {
    let files = [("crates/lib-a/tests/r.rs", body), ("crates/lib-a/src/private.rs", "")];
    let (code, stderr) = run_replay("interface", "crates/lib-a/tests/r.rs", &files);
    let expected = format!(
      "[SPEC_KIND_INPUT] replay source: crates/lib-a/tests/r.rs: uses {form}, which spec-kind does not follow; use `mod` \
       or `#[path]` instead\n"
    );
    assert_eq!((code, stderr), (Some(1), expected), "{body}");
  }
}

/// A method name another library defines visibly is ambiguous without types, and a cfg that
/// excludes `test-support` hides nothing.
#[test]
fn spec_kind_admits_ambiguous_methods_and_negated_cfgs() {
  let files = [
    ("crates/lib-a/src/lib.rs", "pub struct S;\nimpl S {\n  #[doc(hidden)]\n  pub fn poke(&self) {}\n}\n"),
    ("crates/lib-b/src/lib.rs", "pub trait Poke {\n  fn poke(&self);\n}\n"),
    ("crates/lib-a/tests/r.rs", "fn f(s: lib_a::S) { s.poke(); }\n"),
  ];
  assert_eq!(run_replay("interface", "crates/lib-a/tests/r.rs", &files), (Some(0), String::new()));
  let files = [
    ("crates/lib-a/src/lib.rs", "pub struct S;\nimpl S {\n  #[doc(hidden)]\n  pub fn twin(&self) {}\n}\n"),
    ("crates/lib-b/src/lib.rs", "pub trait Twin {\n  fn twin(&self);\n}\npub struct T;\n"),
    ("crates/lib-a/tests/r.rs", "fn f(s: lib_a::S) { s.twin(); }\n"),
  ];
  assert_eq!(run_replay("interface", "crates/lib-a/tests/r.rs", &files), (Some(0), String::new()));
  let files = [
    ("crates/lib-a/src/lib.rs", "#[cfg(not(feature = \"test-support\"))]\npub mod api {}\n"),
    ("crates/lib-a/tests/r.rs", "use lib_a::api;\n"),
  ];
  assert_eq!(run_replay("interface", "crates/lib-a/tests/r.rs", &files), (Some(0), String::new()));
}

/// A `boundary` or `impl` spec whose replay proves `interface` is reported, and the hint names no
/// weaker kind.
#[test]
fn spec_kind_reports_an_understated_kind() {
  for kind in ["boundary", "impl"] {
    let (code, stderr) =
      run_replay(kind, "crates/lib-a/tests/r.rs", &[("crates/lib-a/tests/r.rs", "use lib_b::Probe;\n")]);
    assert_eq!(code, Some(1));
    assert_eq!(
      stderr,
      format!(
        "[KIND_UNDERSTATED] {SPEC}: replay r runs from an external test crate and names library crates only, with no \
         hidden item\n  fix: set the header to `// spec-kind: interface`: the replay drives the spec through public API \
         only\n"
      )
    );
  }
}

/// No `fix:` line offers a weaker kind as a way out.
#[test]
fn spec_kind_hints_never_offer_a_weaker_kind() {
  let (_, stderr) = run_replay("interface", "crates/lib-a/src/r.rs", &[("crates/lib-a/src/r.rs", "")]);
  let fix = stderr.lines().find_map(|line| line.trim_start().strip_prefix("fix: ")).unwrap();
  assert!(fix.contains("section 3.3") && !fix.contains("`boundary`") && !fix.contains("`impl`"), "{fix}");
}

/// A negative registration is not a replay of the spec.
#[test]
fn spec_kind_skips_negative_registrations() {
  let root = fresh_root();
  write(&root, SPEC, "// spec-kind: interface\nmodule m {}\n");
  write(&root, "crates/lib-a/src/r.rs", "");
  let entry =
    serde_json::json!({"spec": SPEC, "source": "crates/lib-a/src/r.rs", "target_crate": "lib-a", "role": "negative"});
  write(&root, "mbt-replays/r.json", &entry.to_string());
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  assert_eq!((output.status.code(), String::from_utf8(output.stderr).unwrap()), (Some(0), String::new()));
}

/// Specs under `tools/*/specs` are read, two header lines are an input error, and a repository
/// without `mbt-replays/` cannot be checked.
#[test]
fn spec_kind_reads_tools_specs_and_rejects_bad_inputs() {
  let root = fresh_root();
  write(&root, "tools/demo-tool/specs/t.qnt", "module m {}\n");
  let stderr = String::from_utf8(run_cli(&root).stderr).unwrap();
  assert!(stderr.starts_with("[KIND_UNDECLARED] tools/demo-tool/specs/t.qnt: "), "{stderr}");
  write(&root, "tools/demo-tool/specs/t.qnt", "// spec-kind: impl\n// spec-kind: interface\nmodule m {}\n");
  let stderr = String::from_utf8(run_cli(&root).stderr).unwrap();
  assert_eq!(stderr, "[SPEC_KIND_INPUT] tools/demo-tool/specs/t.qnt: more than one `// spec-kind:` line\n");
  write(&root, "tools/demo-tool/specs/t.qnt", "// spec-kind: impl\nmodule m {}\n");
  fs::remove_dir_all(root.join("mbt-replays")).unwrap();
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert!(String::from_utf8(output.stderr).unwrap().starts_with("[SPEC_KIND_INPUT] mbt-replays: "));
}

/// A `specs` entry the command cannot list is an input error, not an empty directory.
#[test]
fn spec_kind_fails_closed_on_an_unreadable_specs_directory() {
  let root = fresh_root();
  write(&root, "crates/lib-a/specs", "");
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8(output.stderr).unwrap();
  let shown = root.join("crates/lib-a/specs").display().to_string();
  assert!(stderr.starts_with(&format!("[SPEC_KIND_INPUT] {shown}: ")), "{stderr}");
}

/// A repository with the pair `c.qnt` (`impl`, in-crate replay) and `c_contract.qnt` (`interface`,
/// external replay), the impl side as `module_body` and `compared_state` write it, and the contract
/// side as given. Returns the exit code, stdout of `--list` and stderr.
fn pair_root(contract: &str, contract_state: &str) -> PathBuf {
  let root = fresh_root();
  let none = BTreeSet::new();
  write(&root, IMPL, &format!("// spec-kind: impl\n// spec-pair: c_contract.qnt\n{}", module_body(IMPL, &none)));
  write(&root, CONTRACT, &format!("// spec-kind: interface\n// spec-pair: c.qnt\n{contract}"));
  for (spec, source, state) in [
    (IMPL, "crates/lib-b/src/c_mbt.rs", compared_state(IMPL, &none)),
    (CONTRACT, "crates/lib-b/tests/c_contract_mbt.rs", contract_state),
  ] {
    let driver = "struct R;\nimpl quint_connect::Driver for R {\n  type State = S;\n}\n";
    write(&root, source, &format!("{state}{driver}"));
    let name = spec.rsplit('/').next().unwrap();
    let entry = serde_json::json!({"spec": spec, "source": source, "target_crate": "lib-b", "role": "positive", "mode": "quint-connect"});
    write(&root, &format!("mbt-replays/{name}.json"), &entry.to_string());
    let main = name.strip_suffix(".qnt").unwrap();
    let registration = serde_json::json!({"spec": spec, "main": main, "invariant": "invariant"});
    write(&root, &format!("quint-verify/{name}.json"), &registration.to_string());
  }
  root
}

fn run_pair(contract: &str, contract_state: &str) -> (Option<i32>, String, String) {
  run_in(pair_root(contract, contract_state))
}

/// Runs `--list` on `root`, removes it, and returns the exit code, stdout and stderr.
fn run_in(root: PathBuf) -> (Option<i32>, String, String) {
  let output = xtask_cli().arg("spec-kind").arg(&root).arg("--list").output().unwrap();
  fs::remove_dir_all(&root).unwrap();
  (output.status.code(), String::from_utf8(output.stdout).unwrap(), String::from_utf8(output.stderr).unwrap())
}

const CONTRACT_STATE: &str = "#[derive(Deserialize)]\nstruct S {\n  on: bool,\n  outcome: i64,\n}\n";

fn contract_module(vars: &str, bound: &str) -> String {
  format!("module c_contract {{\n  var on: bool\n{vars}  val bounded = {bound}\n  val invariant = bounded\n}}\n")
}

/// Variables are told apart by name: an invariant of the same name over another variable
/// (`depthIsBounded` over `frames` and over `sections`), and a variable of another name with the
/// same shape as one of the impl spec's own, keep the pair distinguished. `--list` shows what each
/// dimension found.
#[test]
fn spec_kind_tells_pair_variables_apart_by_name() {
  let contract = contract_module("  var outcome: int\n  var sections: int\n", "sections <= 2");
  let (code, stdout, stderr) = run_pair(&contract, CONTRACT_STATE);
  assert_eq!((code, stderr.as_str()), (Some(0), ""));
  assert_eq!(
    stdout,
    "crates/lib-b/specs/c.qnt impl\n  c.qnt in-crate non-library:-\ncrates/lib-b/specs/c_contract.qnt interface\n  pair \
     crates/lib-b/specs/c.qnt state own:depth,held,mark shared:on\n  pair crates/lib-b/specs/c.qnt invariant own:depth \
     shared:-\n  pair crates/lib-b/specs/c.qnt compared own:mark shared:on\n  pair crates/lib-b/specs/c.qnt \
     contract-invariant own:sections shared:-\n  pair crates/lib-b/specs/c.qnt contract-scope own:sections shared:-\n  \
     c_contract.qnt external non-library:-\nspec-kind: ok (2 specs)\n"
  );
}

fn reads_impl(names: &str) -> String {
  format!(
    "[CONTRACT_INVARIANT_READS_IMPL] {CONTRACT}: its invariant reads state variables of {IMPL}: {names}\n  fix: state \
     the contract's invariant over what a user observes, with none of the impl spec's state variables; the \
     mechanism's invariant belongs in the impl spec\n"
  )
}

/// Each dimension alone erases the distinction, and the report names it. A contract invariant that
/// reads the impl spec's variables is also reported on its own.
#[test]
fn spec_kind_names_each_undistinguished_dimension() {
  let rejected = |line: &str| {
    format!(
      "[PAIR_UNDISTINGUISHED] {CONTRACT}: {IMPL} has no {line}\n  fix: keep the mechanism's own state in the impl spec, \
       its invariant and its replay, and out of the contract; only the driving actions and the state a rollback \
       restores, such as `on`, may be shared\n"
    )
  };
  let separate = "  var outcome: int\n";
  for (contract, state, expected) in [
    (
      contract_module("  var outcome: int\n  var held: bool\n  var depth: int\n  var mark: int\n", "outcome <= 2"),
      CONTRACT_STATE,
      rejected("state variable of its own; the contract observes every one: depth, held, mark, on"),
    ),
    (
      contract_module("  var outcome: int\n  var depth: int\n", "depth <= 2"),
      CONTRACT_STATE,
      rejected("variable its invariant reads of its own; the contract observes every one: depth")
        + &reads_impl("depth"),
    ),
    (
      contract_module(separate, "outcome <= 2"),
      "#[derive(Deserialize)]\nstruct S {\n  on: bool,\n  mark: i64,\n}\n",
      rejected("field its positive replays compare of its own; the contract observes every one: mark, on"),
    ),
    (contract_module("  var outcome: int\n  var held: bool\n", "held and on"), CONTRACT_STATE, reads_impl("held, on")),
  ] {
    let (code, _, stderr) = run_pair(&contract, state);
    assert_eq!((code, stderr), (Some(1), expected), "{contract}");
  }
}

/// The limit names alone cannot close (docs/design/spec-kind.md section 3.4): a contract that
/// leaks some of the impl spec's variables into its state and compared fields, but not into its
/// invariant, passes while the impl spec keeps one of its own in every dimension. Review checks it.
#[test]
fn spec_kind_admits_a_leak_outside_the_contract_invariant() {
  let contract = contract_module("  var outcome: int\n  var held: bool\n  var depth: int\n", "outcome <= 2");
  let state = "#[derive(Deserialize)]\nstruct S {\n  on: bool,\n  outcome: i64,\n  held: bool,\n}\n";
  let (code, stdout, stderr) = run_pair(&contract, state);
  assert_eq!((code, stderr.as_str()), (Some(0), ""));
  assert!(stdout.contains("state own:mark shared:depth,held,on\n"), "{stdout}");
  assert!(stdout.contains("contract-invariant own:outcome shared:-\n"), "{stdout}");
}

/// What the pair reader cannot read is an input error, not a pass.
#[test]
fn spec_kind_fails_closed_on_unread_pair_inputs() {
  let contract = contract_module("  var outcome: int\n", "outcome <= 2");
  for (state, reason) in [
    ("struct S;\n", "no `type State` names a struct that derives `Deserialize`"),
    (
      "#[derive(Deserialize)]\n#[serde(rename_all = \"camelCase\")]\nstruct S {\n  on: bool,\n}\n",
      "spec-kind reads only `#[serde(rename = \"...\")]` on a compared state",
    ),
  ] {
    let (code, _, stderr) = run_pair(&contract, state);
    assert_eq!(code, Some(1));
    assert!(stderr.starts_with("[SPEC_KIND_INPUT] pair replay: crates/lib-b/tests/c_contract_mbt.rs: "), "{stderr}");
    assert!(stderr.contains(reason), "{stderr}");
  }
  let (code, _, stderr) = run_pair("module c_contract {\n  var on: bool\n}\n", CONTRACT_STATE);
  assert_eq!(
    (code, stderr.as_str()),
    (Some(1), "[SPEC_KIND_INPUT] pair spec: crates/lib-b/specs/c_contract.qnt: no definition of the registered invariant `invariant`\n")
  );
}

/// A Quint form the pair reader does not follow is an input error, not a pass: an `import` or
/// `export` could bring the mechanism's variables in, and a definition inside another without
/// braces would end the outer definition early and drop the names after it.
#[test]
fn spec_kind_fails_closed_on_unread_quint_forms() {
  let reason = |line: &str| format!("[SPEC_KIND_INPUT] pair spec: {CONTRACT}: {line}\n");
  for (contract, expected) in [
    (
      "module c_contract {\n  import c.* from \"./c\"\n  val invariant = held\n}\n",
      reason("uses `import`, which spec-kind does not follow; state the pair in one module each"),
    ),
    (
      "module c_contract {\n  var on: bool\n  export c.*\n  val invariant = on\n}\n",
      reason("uses `export`, which spec-kind does not follow; state the pair in one module each"),
    ),
    (
      "module c_contract {\n  var outcome: int\n  def f(x: int): bool =\n    val y = x\n    outcome <= y\n  val invariant = \
       f(2)\n}\n",
      reason("a `val` inside a definition without braces, which spec-kind does not read; wrap the body in `{ }`"),
    ),
  ] {
    let (code, _, stderr) = run_pair(contract, CONTRACT_STATE);
    assert_eq!((code, stderr), (Some(1), expected), "{contract}");
  }
}

/// A definition called after `.` is followed, so a contract cannot read the mechanism's variables
/// through `outcome.check()`; the name after `.` is never a state variable itself.
#[test]
fn spec_kind_follows_a_definition_called_after_a_dot() {
  let contract =
    "module c_contract {\n  var on: bool\n  var outcome: int\n  var depth: int\n  def check(o: int): bool = \
                  depth <= 2\n  val invariant = outcome.check()\n}\n";
  let (code, stdout, stderr) = run_pair(contract, CONTRACT_STATE);
  assert_eq!(code, Some(1), "{stderr}");
  assert!(stdout.contains("  pair crates/lib-b/specs/c.qnt invariant own:- shared:depth\n"), "{stdout}");
  assert!(
    stderr.starts_with(&format!(
      "[PAIR_UNDISTINGUISHED] {CONTRACT}: {IMPL} has no variable its invariant reads of its own; the contract observes \
       every one: depth\n"
    )),
    "{stderr}"
  );
}

fn input_error(path: &str, reason: &str) -> String {
  format!("[SPEC_KIND_INPUT] pair spec: {path}: {reason}\n")
}

/// The reader reads the module the registration names, not the first one of the file: a decoy
/// module before it does not stand in for the contract, and a registered name with no module is an
/// input error.
#[test]
fn spec_kind_reads_the_registered_module() {
  let decoy = "module decoy {\n  var outcome: int\n  val invariant = outcome <= 2\n}\nmodule c_contract {\n  import c.* from \"./c\"\n  val invariant = held\n}\n";
  let (code, _, stderr) = run_pair(decoy, CONTRACT_STATE);
  let reason = "uses `import`, which spec-kind does not follow; state the pair in one module each";
  assert_eq!((code, stderr), (Some(1), input_error(CONTRACT, reason)));
  let (code, _, stderr) = run_pair("module other {\n  var on: bool\n  val invariant = on\n}\n", CONTRACT_STATE);
  let reason = "no `module c_contract`, the module its `quint-verify/` registration names";
  assert_eq!((code, stderr), (Some(1), input_error(CONTRACT, reason)));
}

/// A definition nested where an expression continues is an input error wherever it starts: after
/// `if (..)`, after `else`, after `and`, and after an operator.
#[test]
fn spec_kind_fails_closed_on_every_nested_definition() {
  let nested = |body: &str| {
    format!(
      "module c_contract {{\n  var on: bool\n  var outcome: int\n  var held: bool\n  val invariant = {body}\n}}\n"
    )
  };
  for body in [
    "if (outcome <= 2)\n    val leaked = held\n    leaked\n  else false",
    "if (outcome <= 2) true else\n    val leaked = held\n    leaked",
    "outcome <= 2 and\n    val leaked = held\n    leaked",
    "outcome + \n    val leaked = 1\n    leaked > 0",
  ] {
    let (code, _, stderr) = run_pair(&nested(body), CONTRACT_STATE);
    let reason = "a `val` inside a definition without braces, which spec-kind does not read; wrap the body in `{ }`";
    assert_eq!((code, stderr), (Some(1), input_error(CONTRACT, reason)), "{body}");
  }
}

/// A definition whose body is a string or a number ends there, so the next declaration is read as
/// one of the module.
#[test]
fn spec_kind_reads_a_declaration_after_a_literal() {
  let contract = "module c_contract {\n  pure val NAME = \"switch\"\n  pure val LIMIT = 2\n  var on: bool\n  var outcome: int\n  val invariant = outcome <= LIMIT\n}\n";
  let (code, stdout, stderr) = run_pair(contract, CONTRACT_STATE);
  assert_eq!((code, stderr.as_str()), (Some(0), ""), "{stdout}");
}

/// A fixture replay compares the keys of the trace states in its fixture that are state variables
/// of its spec; one without a fixture, or whose keys name no state variable, is an input error.
#[test]
fn spec_kind_reads_the_fields_of_a_fixture_replay() {
  let fixture = |root: &Path, keys: &str| {
    write(
      root,
      "crates/lib-b/tests/c_contract_traces.json",
      &format!("{{\"run\": [{{\"action\": \"init\", {keys}}}]}}"),
    );
    let entry = serde_json::json!({"spec": CONTRACT, "source": "crates/lib-b/tests/c_contract_mbt.rs", "target_crate": "lib-b", "role": "positive", "mode": "fixture", "fixture": "crates/lib-b/tests/c_contract_traces.json"});
    write(root, "mbt-replays/c_contract.qnt.json", &entry.to_string());
  };
  let contract = contract_module("  var outcome: int\n", "outcome <= 2");
  let root = pair_root(&contract, "");
  fixture(&root, "\"on\": true, \"outcome\": 1");
  let (code, stdout, stderr) = run_in(root);
  assert_eq!((code, stderr.as_str()), (Some(0), ""));
  assert!(stdout.contains("  pair crates/lib-b/specs/c.qnt compared own:mark shared:on\n"), "{stdout}");
  let root = pair_root(&contract_module("  var outcome: int\n  var mark: int\n", "outcome <= 2"), "");
  fixture(&root, "\"on\": true, \"mark\": 1");
  let (code, _, stderr) = run_in(root);
  assert_eq!(code, Some(1));
  assert!(
    stderr.starts_with(&format!(
      "[PAIR_UNDISTINGUISHED] {CONTRACT}: {IMPL} has no field its positive replays compare of its own"
    )),
    "{stderr}"
  );
  let root = pair_root(&contract, "");
  fixture(&root, "\"phase\": 1");
  let (code, _, stderr) = run_in(root);
  assert_eq!(
    (code, stderr),
    (Some(1), "[SPEC_KIND_INPUT] pair replay: crates/lib-b/tests/c_contract_traces.json: no key of its trace states names a state variable of the spec\n".to_owned())
  );
}

/// Two `quint-verify/` registrations of one pair spec are an input error, not the last one read.
#[test]
fn spec_kind_rejects_a_pair_spec_registered_twice() {
  let root = pair_root(&contract_module("  var outcome: int\n", "outcome <= 2"), CONTRACT_STATE);
  let registration = serde_json::json!({"spec": CONTRACT, "main": "c_contract", "invariant": "bounded"});
  write(&root, "quint-verify/c_contract_again.json", &registration.to_string());
  let (code, _, stderr) = run_in(root);
  assert_eq!(
    (code, stderr),
    (Some(1), format!("[SPEC_KIND_INPUT] {CONTRACT}: more than one `quint-verify/*.json` registers it\n"))
  );
}

/// The contract's invariant may not read a state variable of the impl spec even when the contract
/// does not declare it, and an invariant that reads none of the contract's state variables, such as
/// `true`, constrains nothing.
#[test]
fn spec_kind_rejects_an_undeclared_read_and_an_empty_contract_invariant() {
  let (code, _, stderr) = run_pair(&contract_module("  var outcome: int\n", "outcome <= 2 and held"), CONTRACT_STATE);
  assert_eq!((code, stderr), (Some(1), reads_impl("held")));
  let (code, stdout, stderr) = run_pair(&contract_module("  var outcome: int\n", "true"), CONTRACT_STATE);
  assert_eq!(code, Some(1));
  assert!(stdout.contains("  pair crates/lib-b/specs/c.qnt contract-scope own:- shared:-\n"), "{stdout}");
  assert_eq!(
    stderr,
    format!(
      "[CONTRACT_INVARIANT_EMPTY] {CONTRACT}: its invariant reads none of its state variables, so it constrains \
       nothing\n  fix: state the contract's invariant over its own state variables, what a user observes; an invariant \
       that reads none of them, such as `true`, checks nothing\n"
    )
  );
}

/// Rule 2 sees every read the reader follows: through a definition called after `.`, through a
/// nested definition inside braces, and through a definition of the registered module after a
/// decoy one. A nested definition without braces is an input error, not a hidden read
/// (`spec_kind_fails_closed_on_every_nested_definition`).
#[test]
fn spec_kind_contract_invariant_reads_through_every_followed_form() {
  for contract in [
    "module c_contract {\n  var on: bool\n  var outcome: int\n  var held: bool\n  def check(o: int): bool = held\n  val invariant = outcome.check()\n}\n",
    "module c_contract {\n  var on: bool\n  var outcome: int\n  var held: bool\n  val invariant = {\n    val leaked = held\n    leaked and outcome <= 2\n  }\n}\n",
    "module decoy {\n  var outcome: int\n  val invariant = outcome <= 2\n}\nmodule c_contract {\n  var on: bool\n  var outcome: int\n  var held: bool\n  val invariant = outcome <= 2 and held\n}\n",
  ] {
    let (code, _, stderr) = run_pair(contract, CONTRACT_STATE);
    assert_eq!(code, Some(1), "{contract}");
    assert!(stderr.contains(&format!("[CONTRACT_INVARIANT_READS_IMPL] {CONTRACT}: its invariant reads state variables of {IMPL}: held\n")), "{contract}: {stderr}");
  }
}

/// Sets `mode` on `path`, runs the command, restores `0o755`, removes the repository, and returns
/// the exit code and stderr.
#[cfg(unix)]
fn run_with_mode(root: PathBuf, path: &str, mode: u32) -> (Option<i32>, String) {
  use std::os::unix::fs::PermissionsExt;
  let target = root.join(path);
  fs::set_permissions(&target, fs::Permissions::from_mode(mode)).unwrap();
  let output = run_cli(&root);
  fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();
  fs::remove_dir_all(&root).unwrap();
  (output.status.code(), String::from_utf8(output.stderr).unwrap())
}

/// Every path the command cannot read is an input error naming it, never an absent one: a broken
/// `specs` symlink, a `crates` directory whose entries cannot be stat'ed (`0444`), a `specs`
/// directory that cannot be listed (`0000`), and an `mbt-replays/` file that cannot be read.
#[cfg(unix)]
#[test]
fn spec_kind_fails_closed_on_every_unreadable_path() {
  let root = fresh_root();
  std::os::unix::fs::symlink(root.join("nowhere"), root.join("crates/lib-a/specs")).unwrap();
  let output = run_cli(&root);
  let specs = root.join("crates/lib-a/specs").display().to_string();
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(stderr.starts_with(&format!("[SPEC_KIND_INPUT] {specs}: ")), "broken symlink: {stderr}");
  let root = fresh_root();
  let crates = root.join("crates/lib-a").display().to_string();
  let (code, stderr) = run_with_mode(root, "crates", 0o444);
  assert_eq!(code, Some(1), "{stderr}");
  assert!(stderr.starts_with(&format!("[SPEC_KIND_INPUT] {crates}: ")), "0444 crates: {stderr}");
  let root = fresh_root();
  write(&root, "crates/lib-a/specs/a.qnt", "// spec-kind: impl\nmodule m {}\n");
  let specs = root.join("crates/lib-a/specs").display().to_string();
  let (code, stderr) = run_with_mode(root, "crates/lib-a/specs", 0o000);
  assert_eq!(code, Some(1), "{stderr}");
  assert!(stderr.starts_with(&format!("[SPEC_KIND_INPUT] {specs}: ")), "unlisted specs: {stderr}");
  let root = fresh_root();
  write(&root, SPEC, "// spec-kind: impl\nmodule m {}\n");
  write(&root, "mbt-replays/r.json", "{}");
  let (code, stderr) = run_with_mode(root, "mbt-replays/r.json", 0o000);
  assert_eq!(code, Some(1), "{stderr}");
  assert!(stderr.starts_with("[SPEC_KIND_INPUT] mbt-replays/r.json: "), "unreadable registration: {stderr}");
}

/// The replay and hidden-item readers use the same checks: a module file of a replay that is a
/// broken symlink and a library `src` directory that cannot be listed. The manifest walk meets both
/// paths first and names them.
#[cfg(unix)]
#[test]
fn spec_kind_fails_closed_on_unreadable_source_paths() {
  let root = fresh_root();
  write(&root, "crates/lib-a/tests/r.rs", "mod helper;\n");
  std::os::unix::fs::symlink(root.join("nowhere.rs"), root.join("crates/lib-a/tests/helper.rs")).unwrap();
  write(&root, SPEC, "// spec-kind: interface\nmodule m {}\n");
  let entry =
    serde_json::json!({"spec": SPEC, "source": "crates/lib-a/tests/r.rs", "target_crate": "lib-a", "role": "positive"});
  write(&root, "mbt-replays/r.json", &entry.to_string());
  let output = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(stderr.starts_with("[SPEC_KIND_INPUT] "), "broken module symlink: {stderr}");
  assert!(stderr.contains("crates/lib-a/tests/helper.rs: "), "{stderr}");
  let root = fresh_root();
  write(&root, "crates/lib-a/src/inner/x.rs", "");
  let inner = root.join("crates/lib-a/src/inner").display().to_string();
  let (code, stderr) = run_with_mode(root, "crates/lib-a/src/inner", 0o000);
  assert_eq!(code, Some(1), "{stderr}");
  assert!(stderr.starts_with(&format!("[SPEC_KIND_INPUT] {inner}: ")), "unlisted library source: {stderr}");
}
