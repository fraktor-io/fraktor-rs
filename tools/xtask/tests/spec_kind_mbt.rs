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

/// Write one trace state as a repository: specs with their headers, and each replay
/// with `target_crate` `lib-a` and a source that names its `extra` package by `use` only. An
/// in-crate source sits directly in `src/`, two directories down, or in `src/tests/`.
fn write_state(root: &Path, state: &Value) {
  for pair in state["specs"]["#map"].as_array().expect("an ITF map") {
    let header = match text(&pair[1]) {
      | "absent" => continue,
      | "none" => String::new(),
      | kind => format!("// spec-kind: {kind}\n"),
    };
    write(root, text(&pair[0]), &format!("// SPDX-License-Identifier: Apache-2.0\n{header}module m {{}}\n"));
  }
  for (n, replay) in members(&state["replays"]).iter().enumerate() {
    let extra = text(&replay["extra"]);
    let uses = if extra.is_empty() { String::new() } else { format!("use {}::Probe;\n", extra.replace('-', "_")) };
    let source = match (text(&replay["host"]), n % 3) {
      | ("external", _) => format!("crates/lib-a/tests/replay_{n}.rs"),
      | (_, 0) => format!("crates/lib-a/src/replay_{n}.rs"),
      | (_, 1) => format!("crates/lib-a/src/a/b/replay_{n}.rs"),
      | _ => format!("crates/lib-a/src/tests/replay_{n}.rs"),
    };
    write(root, &source, &uses);
    let entry = serde_json::json!({
      "spec": text(&replay["spec"]), "source": source, "target_crate": "lib-a", "role": "positive",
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

fn code(verdict: Verdict) -> Option<&'static str> {
  match verdict {
    | Verdict::Allowed => None,
    | Verdict::InterfaceReplayInCrate => Some("INTERFACE_REPLAY_IN_CRATE"),
    | Verdict::InterfaceReplayOffSurface => Some("INTERFACE_REPLAY_OFF_SURFACE"),
    | Verdict::KindUndeclared => Some("KIND_UNDECLARED"),
  }
}

#[test]
fn spec_kind_traces_cover_every_verdict() {
  let traces: BTreeMap<String, BTreeMap<String, Vec<Value>>> = serde_json::from_str(TRACES).unwrap();
  let states = || traces["model"].values().flatten();
  let reported: BTreeSet<&str> =
    states().flat_map(|state| members(&state["violations"])).map(|finding| text(&finding["code"])).collect();
  assert!(states().any(|state| state["passes"] == true), "Allowed is never replayed");
  for verdict in
    [Verdict::Allowed, Verdict::InterfaceReplayInCrate, Verdict::InterfaceReplayOffSurface, Verdict::KindUndeclared]
  {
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

#[test]
fn spec_kind_grouped_layout_matches_flat_layout_and_fails_on_hidden_or_zero_crates() {
  let root = env::temp_dir().join(format!("spec-kind-grouped-{}-{}", id(), TREES.fetch_add(1, Ordering::Relaxed)));
  let package = |name: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  for (name, dir) in [("lib-a", "crates/actor/lib-a"), ("lib-b", "crates/stream/lib-b"), ("demo-examples", "examples")]
  {
    write(&root, &format!("{dir}/Cargo.toml"), &package(name));
    write(&root, &format!("{dir}/src/lib.rs"), "");
  }
  write(
    &root,
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/actor/lib-a\", \"crates/stream/lib-b\", \"examples\"]\nresolver = \"2\"\n",
  );
  fs::create_dir_all(root.join("mbt-replays")).unwrap();
  write(&root, "crates/actor/lib-a/specs/a.qnt", "// spec-kind: interface\nmodule m {}\n");
  write(&root, "crates/stream/lib-b/specs/b.qnt", "module m {}\n");
  write(&root, "crates/actor/lib-a/tests/r.rs", "use lib_b::Probe;\n");
  let entry = serde_json::json!({
    "spec": "crates/actor/lib-a/specs/a.qnt",
    "source": "crates/actor/lib-a/tests/r.rs",
    "target_crate": "lib-a",
    "role": "positive",
  });
  write(&root, "mbt-replays/r.json", &entry.to_string());

  let output = run_cli(&root);
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert!(stderr.contains("[KIND_UNDECLARED] crates/stream/lib-b/specs/b.qnt:"), "{stderr}");
  assert!(!stderr.contains("INTERFACE_REPLAY_OFF_SURFACE"), "grouped library lib-b must be recognized:\n{stderr}");

  // Hiding a crate (unregistered Cargo.toml under crates/) fails naming its manifest.
  write(&root, "crates/actor/rogue/Cargo.toml", &package("lib-rogue"));
  write(&root, "crates/actor/rogue/src/lib.rs", "");
  let hidden = run_cli(&root);
  fs::remove_dir_all(&root).unwrap();
  assert_eq!(hidden.status.code(), Some(1));
  let hidden_err = String::from_utf8(hidden.stderr).unwrap();
  assert!(hidden_err.contains("crates/actor/rogue/Cargo.toml"), "{hidden_err}");

  // Zero workspace crates under crates/ fails.
  let empty = env::temp_dir().join(format!("spec-kind-empty-{}-{}", id(), TREES.fetch_add(1, Ordering::Relaxed)));
  write(&empty, "examples/Cargo.toml", &package("demo-examples"));
  write(&empty, "examples/src/lib.rs", "");
  write(&empty, "Cargo.toml", "[workspace]\nmembers = [\"examples\"]\nresolver = \"2\"\n");
  fs::create_dir_all(empty.join("mbt-replays")).unwrap();
  let empty_out = run_cli(&empty);
  fs::remove_dir_all(&empty).unwrap();
  assert_eq!(empty_out.status.code(), Some(1));
  let empty_err = String::from_utf8(empty_out.stderr).unwrap();
  assert!(empty_err.contains("no workspace crates found under crates/"), "{empty_err}");
}
