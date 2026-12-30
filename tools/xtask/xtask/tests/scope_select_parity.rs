// SPDX-License-Identifier: Apache-2.0
//! Parity between the local documentation-only rule and the CI `docs-only` classification (#1656).
//!
//! The local Rust selector reads `xtask_domain::selection::docs_path`; the CI selector in
//! `scripts/select_pr_ci_jobs.py` decides `docs_only` with its own Python rule. The two
//! must agree on every path of the repository, so a path that one calls documentation and
//! the other does not cannot silently drift apart.
use std::{collections::BTreeMap, env, fs, path::Path, process::Command};

use tools_check_domain::{
  classify_quint_pr_path, combine_quint_pr_path, path_requires_quint_pr_checks, should_run_quint_pr_checks, EventKind,
  QuintPrChecksInput, QuintPrDiffState, QuintPrPathKind,
};
use xtask_domain::selection::{docs_path, select, Change};

/// Asks `scripts/select_pr_ci_jobs.py` whether each tracked path is documentation, through
/// its public `docs_only` classification: a one-path list is documentation-only exactly
/// when that path is documentation.
fn python_rule(root: &Path, paths: &[String]) -> BTreeMap<String, bool> {
  let script = r#"
import json, sys
sys.path.insert(0, "scripts")
import select_pr_ci_jobs as jobs
paths = json.loads(sys.stdin.read())
print(json.dumps({path: jobs.docs_only("pull_request", [path]) for path in paths}))
"#;
  let mut child = Command::new("python3")
    .current_dir(root)
    .args(["-c", script])
    .stdin(std::process::Stdio::piped())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .spawn()
    .expect("spawn python3");
  use std::io::Write;
  let payload = serde_json::to_string(paths).unwrap();
  // Write and close stdin before waiting, so Python's `read()` sees EOF.
  child.stdin.take().unwrap().write_all(payload.as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "select_pr_ci_jobs helper failed: {}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

fn tracked_paths(root: &Path) -> Vec<String> {
  let output = Command::new("git").args(["-C"]).arg(root).args(["ls-files", "-z"]).output().unwrap();
  assert!(output.status.success());
  let text = String::from_utf8(output.stdout).unwrap();
  text.split('\0').filter(|path| !path.is_empty()).map(str::to_owned).collect()
}

#[test]
fn the_local_documentation_rule_agrees_with_the_ci_rule_on_every_tracked_path() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let paths = tracked_paths(root);
  assert!(!paths.is_empty(), "no tracked paths under {}", root.display());
  let ci = python_rule(root, &paths);
  let mut disagreements = Vec::new();
  for path in &paths {
    let local = docs_path(path);
    let remote = ci.get(path).copied().unwrap_or(false);
    if local != remote {
      disagreements.push((path.clone(), local, remote));
    }
  }
  assert!(
    disagreements.is_empty(),
    "docs_path and select_pr_ci_jobs disagree on {} path(s), for example {:?}",
    disagreements.len(),
    &disagreements[..disagreements.len().min(10)]
  );
}

/// No image need be tracked for the two rules to disagree about one, so the paths are written out.
#[test]
fn both_rules_treat_a_png_as_markdown() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let cases = [
    ("docs/assets/logo.png", true),
    ("logo.png", true),
    ("tools/syn-check/logo.png", true),
    ("website/docs/assets/logo.png", true),
    ("docs/assets/logo.PNG", false),
    ("docs/assets/logo.jpg", false),
    ("docs/assets/logo.png.rs", false),
    (".github/logo.png", false),
    ("crates/actor/bundle/logo.png", false),
    ("tools/syn-check/src/logo.png", false),
    ("tools/syn-check/tests/ui/logo.png", false),
  ];
  let paths: Vec<String> = cases.iter().map(|(path, _)| (*path).to_owned()).collect();
  let ci = python_rule(root, &paths);
  for (path, expected) in cases {
    assert_eq!((docs_path(path), ci[path]), (expected, expected), "{path}: (xtask, CI)");
  }
}

/// The ledger data is documentation by its full name alone, so no other tracked or untracked file
/// near it may match in either rule.
#[test]
fn both_rules_accept_only_the_exact_ledger_file() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let cases = [
    ("ledger/nodes.yaml", true),
    ("ledger/README.md", true),
    ("ledger/other.yaml", false),
    ("ledger/nodes.yml", false),
    ("ledger/nodes.yaml.bak", false),
    ("ledger/nodes.yaml/x", false),
    ("ledger/nodes.yaml/", false),
    ("ledger/capabilities.yaml", false),
    ("ledger/tools/pekko_baseline.py", false),
    ("Ledger/nodes.yaml", false),
    ("x/ledger/nodes.yaml", false),
    ("nodes.yaml", false),
    ("./ledger/nodes.yaml", false),
    (" ledger/nodes.yaml", false),
    ("ledger/nodes.yaml ", false),
    ("ledger\\nodes.yaml", false),
    ("ledger//nodes.yaml", false),
    ("", false),
  ];
  let paths: Vec<String> = cases.iter().map(|(path, _)| (*path).to_owned()).collect();
  let ci = python_rule(root, &paths);
  for (path, expected) in cases {
    assert_eq!((docs_path(path), ci[path]), (expected, expected), "{path:?}: (xtask, CI)");
  }
}

#[test]
fn the_paths_of_the_acceptance_examples_are_classified_as_documentation() {
  for path in ["README.md", "examples/README.md", "examples/README.ja.md", "website/package.json"] {
    assert!(docs_path(path), "{path} must be documentation for both selectors");
  }
  for path in ["crates/fraktor-actor/src/lib.rs", "examples/examples/smoke_hello.rs", "Cargo.toml", "docs/design/spec-kind.md"] {
    assert!(!docs_path(path), "{path} must not be documentation");
  }
}

fn python_heavy_jobs(root: &Path, paths: &[String], crate_map: Option<&BTreeMap<String, String>>) -> Vec<String> {
  let script = r#"
import json, sys
sys.path.insert(0, "scripts")
import select_pr_ci_jobs as jobs
payload = json.loads(sys.stdin.read())
selected = jobs.select_pr_ci_jobs("pull_request", payload["paths"], crate_map=payload["crate_map"])
print(json.dumps(sorted(job for job, run in selected.items() if run)))
"#;
  let mut child = Command::new("python3")
    .current_dir(root)
    .args(["-c", script])
    .stdin(std::process::Stdio::piped())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .spawn()
    .expect("spawn python3");
  use std::io::Write;
  let payload = serde_json::json!({ "paths": paths, "crate_map": crate_map });
  child.stdin.take().unwrap().write_all(payload.to_string().as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "select_pr_ci_jobs helper failed: {}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

fn xtask_heavy_jobs(paths: &[String]) -> Vec<String> {
  let changes: Vec<Change<'_>> = paths
    .iter()
    .map(|path| Change {
      path: path.as_str(),
      blob: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      regular: true,
      added: true,
      before: "0000000000000000000000000000000000000000",
    })
    .collect();
  let plan = select(&changes).expect("select plan");
  let mut heavy: Vec<String> =
    plan.required.into_iter().filter_map(|job| job.strip_prefix("heavy/").map(str::to_owned)).collect();
  heavy.sort();
  heavy
}

#[test]
fn independent_crate_selection_parity_between_python_and_xtask() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_fast_gates_parity_cases.json").is_file())
    .expect("repository root");
  let payload: serde_json::Value =
    serde_json::from_str(&fs::read_to_string(root.join("scripts/select_fast_gates_parity_cases.json")).unwrap())
      .unwrap();
  let route_case = payload["cases"]
    .as_array()
    .unwrap()
    .iter()
    .find(|case| case["head"].as_str() == Some("independent-crates-ci-route-head"))
    .expect("independent-crates-ci-route-head parity case in scripts/select_fast_gates_parity_cases.json");
  let paths: Vec<String> =
    route_case["paths"].as_array().unwrap().iter().map(|p| p.as_str().unwrap().to_owned()).collect();
  assert!(!paths.is_empty());

  let pkg_names = [
    "fraktor-stream-testkit",
    "fraktor-stream-typed-kernel",
    "fraktor-testkit",
    "fraktor-testkit-typed",
  ];
  let crate_map: BTreeMap<String, String> = paths
    .iter()
    .zip(pkg_names)
    .map(|(p, pkg)| (p.strip_suffix("/src/lib.rs").unwrap().to_owned(), pkg.to_owned()))
    .collect();
  let canonical_paths: Vec<String> = pkg_names.iter().map(|pkg| format!("crates/{pkg}/src/lib.rs")).collect();

  assert_eq!(python_heavy_jobs(root, &paths, Some(&crate_map)), Vec::<String>::new());
  assert_eq!(xtask_heavy_jobs(&canonical_paths), Vec::<String>::new());
  for (path, canonical) in paths.iter().zip(&canonical_paths) {
    let single = vec![path.clone()];
    let single_canonical = vec![canonical.clone()];
    assert_eq!(
      python_heavy_jobs(root, &single, Some(&crate_map)),
      xtask_heavy_jobs(&single_canonical),
      "parity mismatch on {path}"
    );
  }

  let unknown = vec!["crates/fraktor-testkitfoo/src/lib.rs".to_owned()];
  let py_unknown = python_heavy_jobs(root, &unknown, Some(&crate_map));
  let xtask_unknown = xtask_heavy_jobs(&unknown);
  assert_eq!(py_unknown.len(), 5);
  assert_eq!(py_unknown, xtask_unknown);
}

fn target_grouped_dir(pkg: &str) -> String {
  let rest = pkg.strip_prefix("fraktor-").unwrap_or(pkg);
  match rest.split_once('-') {
    | None if rest == "testkit" => "crates/actor-testkit/bundle".to_owned(),
    | Some(("testkit", "typed")) => "crates/actor-testkit-typed/bundle".to_owned(),
    | _ if rest.ends_with("-testkit") || rest.ends_with("-query") => format!("crates/{rest}/bundle"),
    | Some((group, role)) => format!("crates/{group}/{role}"),
    | None => format!("crates/{rest}/bundle"),
  }
}

#[test]
fn check_tools_selection_parity_between_python_and_domain_on_every_tracked_path() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let paths = tracked_paths(root);
  assert!(!paths.is_empty());

  // Load workspace crate dirs -> package names from Cargo.toml manifests.
  let root_doc: toml::Value = toml::from_str(&fs::read_to_string(root.join("Cargo.toml")).unwrap()).unwrap();
  let mut actual_map: BTreeMap<String, String> = BTreeMap::new();
  for entry in root_doc["workspace"]["members"].as_array().unwrap() {
    let rel_dir = entry.as_str().unwrap();
    if !rel_dir.starts_with("crates/") {
      continue;
    }
    let pkg_doc: toml::Value = toml::from_str(&fs::read_to_string(root.join(rel_dir).join("Cargo.toml")).unwrap()).unwrap();
    actual_map.insert(rel_dir.to_owned(), pkg_doc["package"]["name"].as_str().unwrap().to_owned());
  }
  let grouped_map: BTreeMap<String, String> =
    actual_map.values().map(|pkg| (target_grouped_dir(pkg), pkg.clone())).collect();

  let run_py = |check_paths: &[String], cmap: &BTreeMap<String, String>| -> BTreeMap<String, bool> {
    let script = r#"
import json, sys
sys.path.insert(0, "scripts")
import select_pr_ci_jobs as jobs
payload = json.loads(sys.stdin.read())
cmap = payload["crate_map"]
print(json.dumps({path: jobs.skips_check_tools(path, crate_map=cmap) for path in payload["paths"]}))
"#;
    let mut child = Command::new("python3")
      .current_dir(root)
      .args(["-c", script])
      .stdin(std::process::Stdio::piped())
      .stdout(std::process::Stdio::piped())
      .stderr(std::process::Stdio::piped())
      .spawn()
      .expect("spawn python3");
    use std::io::Write;
    let payload = serde_json::json!({ "paths": check_paths, "crate_map": cmap });
    child.stdin.take().unwrap().write_all(payload.to_string().as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).unwrap()
  };

  let normalize = |raw: &str, cmap: &BTreeMap<String, String>| -> Option<String> {
    if !raw.starts_with("crates/") {
      return Some(raw.to_owned());
    }
    cmap
      .iter()
      .filter_map(|(dir, pkg)| raw.strip_prefix(dir)?.strip_prefix('/').filter(|r| !r.is_empty()).map(|r| (dir.len(), format!("crates/{pkg}/{r}"))))
      .max_by_key(|(len, _)| *len)
      .map(|(_, canonical)| canonical)
  };

  // Verify parity on actual layout AND simulated two-level layout for all tracked files.
  let grouped_paths: Vec<String> = paths
    .iter()
    .map(|p| {
      if let Some((dir, pkg)) = actual_map
        .iter()
        .filter(|(d, _)| p.starts_with(&format!("{d}/")))
        .max_by_key(|(d, _)| d.len())
      {
        format!("{}/{}", target_grouped_dir(pkg), &p[dir.len() + 1..])
      } else {
        p.clone()
      }
    })
    .collect();

  for (label, test_paths, cmap) in [("actual", &paths, &actual_map), ("grouped", &grouped_paths, &grouped_map)] {
    let py_map = run_py(test_paths, cmap);
    let mut mismatches = Vec::new();
    for path in test_paths {
      let rust_skips = normalize(path, cmap)
        .is_some_and(|c| !tools_check_domain::path_requires_check_tools(tools_check_domain::classify_path(&c)));
      let py_skips = py_map.get(path).copied().unwrap_or(false);
      if rust_skips != py_skips {
        mismatches.push((path.clone(), rust_skips, py_skips));
      }
    }
    assert!(
      mismatches.is_empty(),
      "layout={label}: tools_check_domain and select_pr_ci_jobs disagree on {} path(s): {:?}",
      mismatches.len(),
      &mismatches[..mismatches.len().min(10)]
    );
  }
}

/// One call of `needs_quint_pr_checks`: event, target branch, and changed paths (`None`: the diff failed).
type QuintPrCase = (&'static str, &'static str, Option<Vec<String>>);

/// What `scripts/select_pr_ci_jobs.py` answers for one `QuintPrCase`.
#[derive(serde::Deserialize)]
struct QuintPrAnswer {
  normalized: Vec<String>,
  requires: Vec<bool>,
  docs_only: bool,
  runs: bool,
}

fn python_quint_pr_checks(root: &Path, cases: &[QuintPrCase]) -> Vec<QuintPrAnswer> {
  let script = r#"
import json, sys
sys.path.insert(0, "scripts")
import select_pr_ci_jobs as jobs
answers = []
for event, base_ref, paths in json.loads(sys.stdin.read()):
    normalized = [jobs._normalize_path(path) for path in paths or []]
    answers.append({
        "normalized": normalized,
        "requires": [jobs._is_quint_pr_check_path(path) for path in normalized],
        "docs_only": jobs.docs_only(event, paths, base_ref=base_ref),
        "runs": jobs.needs_quint_pr_checks(event, paths, base_ref=base_ref),
    })
print(json.dumps(answers))
"#;
  let mut child = Command::new("python3")
    .current_dir(root)
    .args(["-c", script])
    .stdin(std::process::Stdio::piped())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .spawn()
    .expect("spawn python3");
  use std::io::Write;
  child.stdin.take().unwrap().write_all(serde_json::to_string(cases).unwrap().as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "select_pr_ci_jobs helper failed: {}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

/// Compares every case with `tools_check_domain` and returns how many cases run and how many skip.
fn assert_quint_pr_parity(root: &Path, cases: &[QuintPrCase]) -> (usize, usize) {
  let answers = python_quint_pr_checks(root, cases);
  assert_eq!(answers.len(), cases.len());
  let mut runs = 0;
  for ((event, base_ref, paths), answer) in cases.iter().zip(&answers) {
    let kinds: Vec<QuintPrPathKind> = answer.normalized.iter().map(|path| classify_quint_pr_path(path)).collect();
    for ((path, kind), requires) in answer.normalized.iter().zip(&kinds).zip(&answer.requires) {
      assert_eq!(path_requires_quint_pr_checks(*kind), *requires, "{path:?} is {kind:?}: (domain, Python)");
    }
    let start = if *base_ref == "main" && paths.is_some() {
      QuintPrDiffState::Empty
    } else {
      QuintPrDiffState::Unavailable
    };
    let input = QuintPrChecksInput {
      event: match *event {
        | "pull_request" => EventKind::PullRequest,
        | "merge_group" => EventKind::MergeGroup,
        | "schedule" => EventKind::Schedule,
        | "workflow_dispatch" => EventKind::WorkflowDispatch,
        | _ => EventKind::Other,
      },
      docs_only: answer.docs_only,
      diff: kinds.into_iter().fold(start, combine_quint_pr_path),
    };
    let domain = should_run_quint_pr_checks(input);
    assert_eq!(domain, answer.runs, "{event} to {base_ref:?} with {paths:?} is {input:?}: (domain, Python)");
    runs += usize::from(domain);
  }
  (runs, cases.len() - runs)
}

#[test]
fn quint_pr_checks_parity_between_python_and_domain_on_every_tracked_path() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let cases: Vec<QuintPrCase> =
    tracked_paths(root).into_iter().map(|path| ("pull_request", "main", Some(vec![path]))).collect();
  let (runs, skips) = assert_quint_pr_parity(root, &cases);
  assert!(runs > 0 && skips > 0, "tracked paths must exercise both verdicts: {runs} run, {skips} skip");
}

/// One path for each pattern of `QUINT_PR_CHECKS_PATTERNS`, with `*` filled in.
fn quint_pr_pattern_paths(root: &Path) -> Vec<String> {
  let script = "import sys; sys.path.insert(0, 'scripts'); import select_pr_ci_jobs as jobs; \
                print('\\n'.join(jobs.QUINT_PR_CHECKS_PATTERNS))";
  let output = Command::new("python3").current_dir(root).args(["-c", script]).output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8(output.stdout).unwrap().lines().map(|pattern| pattern.replace('*', "new/file")).collect()
}

#[test]
fn quint_pr_checks_parity_between_python_and_domain_on_edge_cases() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let patterns = quint_pr_pattern_paths(root);
  assert!(patterns.len() > 10, "{patterns:?}");
  for path in &patterns {
    assert!(path_requires_quint_pr_checks(classify_quint_pr_path(path)), "{path} matches a Python pattern");
  }
  let rust_file = "crates/actor/kernel/src/lib.rs";
  let mut path_lists: Vec<Option<Vec<String>>> = vec![None, Some(Vec::new())];
  let single_paths = [
    "", " ", "./", "/", "/crates/a.rs", "..", "../a.rs", "crates/../a.rs", "crates\\..\\a.rs", "crates/..",
    "crates/..a/b.rs", "./quint-fixtures/a.json", " a.qnt ", "docs/a_traces.json", "a_traces.json",
    "docs/traces.json", "crates/a.json", "crates/a/b/c.json", "tools/a.json", "tools/doc-semantic-verify/a.json",
    "examples/a.json", "docs/a.json", "crates.json", "a.qnt.md", "quint-fixtures", "patches", "website/a.qnt",
    "README.md", "docs/guides/coding-rules.md", rust_file, "Cargo.toml", ".github/workflows/lean-verify.yml",
  ];
  for path in single_paths.into_iter().map(str::to_owned).chain(patterns) {
    path_lists.push(Some(vec![rust_file.to_owned(), path.clone()]));
    path_lists.push(Some(vec![path.clone(), "README.md".to_owned()]));
    path_lists.push(Some(vec![path]));
  }
  let mut cases: Vec<QuintPrCase> = Vec::new();
  for event in ["pull_request", "merge_group", "schedule", "workflow_dispatch", "push", ""] {
    for base_ref in ["main", "feat/stacked", ""] {
      cases.extend(path_lists.iter().map(|paths| (event, base_ref, paths.clone())));
    }
  }
  let (runs, skips) = assert_quint_pr_parity(root, &cases);
  assert!(runs > 0 && skips > 0, "edge cases must exercise both verdicts: {runs} run, {skips} skip");
}
