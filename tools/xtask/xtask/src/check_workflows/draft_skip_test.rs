// SPDX-License-Identifier: Apache-2.0
use super::*;

fn workflows(files: &[(&str, &str)]) -> BTreeMap<String, Value> {
  files.iter().map(|(file, yaml)| ((*file).to_owned(), pr_signal_yaml::parse(yaml.as_bytes()).unwrap())).collect()
}

#[test]
fn follows_needs_and_uses_the_job_id_for_an_unnamed_job() {
  let docs = workflows(&[(
    "sample.yml",
    r#"
on: [pull_request, workflow_dispatch]
jobs:
  source:
    name: Conditional
    if: false
  dependency:
    needs: source
  final:
    needs: [dependency, unconditional]
  unconditional:
    runs-on: ubuntu-latest
"#,
  )]);
  let checks = candidates(&docs, REQUIRED_CHECKS).unwrap();
  let names: Vec<_> = checks.iter().map(|check| (check.name.as_str(), check.workflow.as_str())).collect();
  assert_eq!(names, [
    ("dependency", ".github/workflows/sample.yml"),
    ("final", ".github/workflows/sample.yml"),
    ("Conditional", ".github/workflows/sample.yml"),
  ]);
}

#[test]
fn distinguishes_a_skipped_call_from_skips_inside_the_callee() {
  let docs = workflows(&[
    (
      "main.yml",
      r#"
name: Main PR CI
on: pull_request
jobs:
  ci:
    name: Run CI
    uses: ./.github/workflows/ci.yml
"#,
    ),
    (
      "ci.yml",
      r#"
name: CI
on:
  pull_request:
    branches-ignore: [main, other]
  workflow_call:
jobs:
  ignored-tests:
    if: github.event_name == 'workflow_dispatch'
    uses: ./.github/workflows/ignored-tests.yml
  analyze:
    name: Analysis (${{ matrix.label }})
    if: github.event.pull_request.draft == false
    strategy:
      matrix:
        label: [rust, actions]
"#,
    ),
    (
      "ignored-tests.yml",
      r#"
name: Ignored tests
on: workflow_call
jobs:
  unconditional:
    runs-on: ubuntu-latest
  conditional:
    if: inputs.optional
"#,
    ),
  ]);
  let checks = candidates(&docs, REQUIRED_CHECKS).unwrap();
  let pairs: Vec<_> =
    checks.iter().map(|check| (check.file, check.job, check.name.as_str(), check.workflow.as_str())).collect();
  assert_eq!(pairs, [
    ("ci.yml", "analyze", "Run CI / Analysis (${{ matrix.label }})", "Main PR CI"),
    ("ci.yml", "ignored-tests", "Run CI / ignored-tests", "Main PR CI"),
    ("ignored-tests.yml", "conditional", "Run CI / ignored-tests / conditional", "Main PR CI"),
  ]);
}

#[test]
fn only_main_pull_request_entry_points_are_in_scope() {
  let docs = workflows(&[
    ("excluded.yml", "on: {pull_request: {branches: [release]}}\njobs: {excluded: {if: false}}"),
    ("target.yml", "on: pull_request_target\njobs: {excluded: {if: false}}"),
    ("list.yml", "on: [pull_request, push]\njobs: {included: {if: false}}"),
  ]);
  let checks = candidates(&docs, REQUIRED_CHECKS).unwrap();
  assert_eq!(checks.iter().map(|check| check.file).collect::<Vec<_>>(), ["list.yml"]);
}

const MAIN: &str = "name: Main PR CI\non: pull_request\njobs: {ci: {name: Run CI, uses: ./.github/workflows/ci.yml}}";
const LEAN: &str = "name: Lean Verify\non: pull_request\njobs:";

fn without(names: &[&str]) -> Vec<DraftCheck<'static>> {
  draft_checks().filter(|entry| !names.contains(&entry.name)).collect()
}

#[test]
fn diagnoses_the_split_ci_names_and_the_missing_schedule_gate() {
  let docs = workflows(&[
    ("main-pr-ci.yml", MAIN),
    ("ci.yml", "on: workflow_call\njobs:\n  check-tests: {if: false}\n  check-lints: {needs: check-tests}\n  schedule-gate: {if: false}"),
  ]);
  check(&docs).unwrap();
  let names = ["Run CI / check-tests", "Run CI / check-lints", "Run CI / schedule-gate"];
  let error = check_registered(&docs, REQUIRED_CHECKS, &without(&names)).unwrap_err().to_string();
  for name in names {
    let job = name.strip_prefix("Run CI / ").unwrap();
    assert!(
      error.contains(&format!(
        ".github/workflows/ci.yml job `{job}`: unregistered Draft Ready check (`{name}`, workflow `Main PR CI`)"
      )),
      "missing diagnostic for {name}: {error}"
    );
  }
  assert!(error.contains("src/contract/draft_checks.rs"), "missing location for the registration: {error}");
  assert!(error.contains("ask a maintainer to mark the pull request Ready"), "missing promotion guidance: {error}");
  assert!(error.contains("READY_JOBS"), "missing registration location for jobs deferred until Ready: {error}");
}

#[test]
fn recognizes_required_and_veil_checks_but_rejects_an_unregistered_veil_check() {
  let guard = REQUIRED_CHECKS.iter().find(|check| check.name == "Lean Verify Gate").unwrap().guard.unwrap();
  let lean = format!(
    "{LEAN}\n  veil-spec-checks: {{name: Veil spec checks, if: false}}\n  gate: {{name: Lean Verify Gate, if: \"{}\"}}",
    guard.condition
  );
  let docs = workflows(&[("lean-verify.yml", &lean)]);
  check(&docs).unwrap();
  let error = check_registered(&docs, REQUIRED_CHECKS, &without(&["Veil spec checks"])).unwrap_err().to_string();
  assert!(
    error
      .contains("job `veil-spec-checks`: unregistered Draft Ready check (`Veil spec checks`, workflow `Lean Verify`)"),
    "missing Veil diagnostic: {error}"
  );
  assert!(!error.contains("job `gate`"), "registered required gate was rejected: {error}");
}

#[test]
fn rejects_required_job_condition_and_dependency_changes() {
  let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.github/workflows");
  let workflows = super::super::load_workflows(&root).unwrap();
  check(&workflows).unwrap();
  let draft_guard = "${{ github.event.pull_request.draft == false }}";
  let always_draft = "${{ always() && github.event.pull_request.draft == false }}";
  let cases = [
    ("main-pr-ci.yml", "gate", "if", "${{ !cancelled() && github.event.pull_request.draft == false }}"),
    ("lean-verify.yml", "gate", "if", always_draft),
    ("lean-verify.yml", "changes", "if", draft_guard),
    ("lean-verify.yml", "changes", "needs", "veil-verify"),
    ("docs-ci.yml", "gate", "if", always_draft),
    ("docs-ci.yml", "detect-doc-changes", "if", draft_guard),
    ("docs-ci.yml", "detect-doc-changes", "needs", "docs-hygiene"),
    ("bug-pr-mbt.yml", "evidence", "if", draft_guard),
    ("bug-pr-mbt.yml", "evidence", "if", always_draft),
    ("ci.yml", "pr-ci-jobs", "if", "${{ (github.event_name == 'pull_request' || github.event_name == 'merge_group') && github.event.pull_request.draft == false }}"),
    ("ci.yml", "pr-ci-jobs", "needs", "schedule-gate"),
  ];
  for (file, job, field, value) in cases {
    let mut changed = workflows.clone();
    changed.get_mut(file).unwrap()["jobs"][job][field] = Value::String(value.to_owned());
    let error = check(&changed).unwrap_err().to_string();
    let diagnostic = format!(".github/workflows/{file} job `{job}`: required Draft Ready check violates its reviewed");
    assert!(error.contains(&diagnostic), "{file} {job} {field}={value}: {error}");
  }
}

#[test]
fn rejects_similar_and_identical_names_in_the_wrong_workflow() {
  let lean = format!("{LEAN}\n  schedule-gate: {{if: false}}\n  impostor: {{name: Run CI / schedule-gate, if: false}}");
  let docs = workflows(&[("lean-verify.yml", &lean)]);
  let error = check(&docs).unwrap_err().to_string();
  assert!(
    error.contains("job `schedule-gate`: unregistered Draft Ready check (`schedule-gate`, workflow `Lean Verify`)"),
    "missing Lean schedule-gate diagnostic: {error}"
  );
  assert!(
    error.contains("job `impostor`: unregistered Draft Ready check (`Run CI / schedule-gate`, workflow `Lean Verify`)"),
    "missing origin mismatch: {error}"
  );
}
