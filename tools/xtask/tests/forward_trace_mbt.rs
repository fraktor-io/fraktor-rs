// SPDX-License-Identifier: Apache-2.0
//! Replays `forward_trace.qnt` against the real `xtask forward-trace`: each trace state becomes a
//! `specs/forward/` tree on disk, parsed by `serde-saphyr` and checked by the CLI binary.
use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::Path,
  process::id,
  sync::atomic::{AtomicU64, Ordering},
};

use forward_trace_domain::{LinkVerdict, RefVerdict, Status, StatusVerdict};
use serde_json::Value;
use workflow_verify::xtask_cli;

const TRACES: &str = include_str!("forward_trace_traces.json");
const REVERSE_DRAFT_ALLOWED: &str = include_str!("forward_trace_reverse_draft_allowed_traces.json");
const UNPINNED_REF_ALLOWED: &str = include_str!("forward_trace_unpinned_ref_allowed_traces.json");

type Violation = (String, String);

/// Tests replay in parallel threads of one process, so each temp tree takes its own number.
static TREES: AtomicU64 = AtomicU64::new(0);

fn map_entries(value: &Value) -> &[Value] {
  value["#map"].as_array().expect("an ITF map")
}

fn set_members(value: &Value) -> &[Value] {
  value["#set"].as_array().expect("an ITF set")
}

fn field<'a>(value: &'a Value, name: &str) -> &'a str {
  value[name].as_str().expect("a string field")
}

/// Materialize one trace state as an on-disk `specs/forward/` tree. An empty state produces an
/// empty tree (no domain directories).
fn write_tree(root: &Path, feature_tags: &[Value], links: &[Value]) {
  fs::create_dir_all(root).unwrap();
  if feature_tags.is_empty() && links.is_empty() {
    return;
  }
  let domain = root.join("demo");
  fs::create_dir_all(&domain).unwrap();

  let mut feature = String::from("# language: en\nFeature: demo\n");
  for pair in feature_tags {
    let items = pair.as_array().expect("map pair");
    let id = items[0].as_str().expect("scenario id");
    let tags = items[1].as_array().expect("status tags");
    let mut tag_line = format!("  @{id}");
    for tag in tags {
      let word = tag.as_str().expect("status word");
      tag_line.push_str(&format!(" @status:{word}"));
    }
    feature.push_str(&tag_line);
    feature.push('\n');
    feature.push_str(&format!("  Scenario: {id}\n    Given a state\n"));
  }
  fs::write(domain.join("scenarios.feature"), feature).unwrap();

  let mut yaml = String::from("domain: demo\ndomain_code: DEMO\nscenarios:\n");
  if links.is_empty() {
    yaml = String::from("domain: demo\ndomain_code: DEMO\nscenarios: {}\n");
  } else {
    for pair in links {
      let items = pair.as_array().expect("map pair");
      let id = items[0].as_str().expect("scenario id");
      let entry = &items[1];
      let quint = entry["quint"].as_bool().expect("quint flag");
      let refs = set_members(&entry["refs"]);
      yaml.push_str(&format!("  {id}:\n"));
      if quint {
        yaml.push_str("    quint_runs: [demoRun]\n");
      } else {
        yaml.push_str("    quint_runs: []\n");
      }
      if refs.is_empty() {
        yaml.push_str("    upstream_sources: []\n");
      } else {
        yaml.push_str("    upstream_sources:\n");
        for r in refs {
          let text = r.as_str().expect("ref string");
          yaml.push_str(&format!("      - \"{text}\"\n"));
        }
      }
    }
  }
  fs::write(domain.join("links.yaml"), yaml).unwrap();
}

/// Run the real command on the tree: whether it passed and the violations it reported.
fn observe(root: &Path) -> (bool, BTreeSet<Violation>) {
  let output = xtask_cli().args(["forward-trace", "--root"]).arg(root).output().unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  let reported = stderr
    .lines()
    .filter_map(|line| {
      let (target, rule) = line.strip_prefix("forward-trace: ")?.split_once(": ")?;
      let (_domain, scenario) = target.split_once('/')?;
      Some((scenario.to_owned(), rule.to_owned()))
    })
    .collect();
  (output.status.success(), reported)
}

/// The first `run[step]` whose real verdict departs from the trace.
fn replay(traces: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(traces).unwrap();
  for (run, states) in &runs {
    for (step, state) in states.iter().enumerate() {
      let unique = TREES.fetch_add(1, Ordering::Relaxed);
      let root = env::temp_dir().join(format!("forward-trace-{}-{unique}-{run}-{step}", id()));
      write_tree(&root, map_entries(&state["featureTags"]), map_entries(&state["links"]));
      let observed = observe(&root);
      fs::remove_dir_all(&root).unwrap();
      let expected: BTreeSet<Violation> = set_members(&state["violations"])
        .iter()
        .map(|v| (field(v, "scenario").to_owned(), field(v, "rule").to_owned()))
        .collect();
      if observed != (state["passes"].as_bool().unwrap(), expected) {
        return Err(format!("{run}[{step}] {}: observed {observed:?}", state["action"]));
      }
    }
  }
  Ok(())
}

#[test]
fn forward_trace_replay() {
  assert_eq!(replay(TRACES), Ok(()));
}

#[test]
fn forward_trace_replay_rejects_the_reverse_draft_allowed_mutant() {
  let divergence = replay(REVERSE_DRAFT_ALLOWED).unwrap_err();
  assert!(divergence.starts_with("statusRulesTest[4]"), "{divergence}");
  assert!(divergence.contains("status-reverse-draft"), "{divergence}");
}

#[test]
fn forward_trace_replay_rejects_the_unpinned_ref_allowed_mutant() {
  let divergence = replay(UNPINNED_REF_ALLOWED).unwrap_err();
  assert!(divergence.starts_with("refRulesTest[3]"), "{divergence}");
  assert!(divergence.contains("ref-unpinned"), "{divergence}");
}

#[test]
fn forward_trace_accepts_the_repository_tree() {
  let output = xtask_cli().arg("forward-trace").output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

fn status_label(verdict: StatusVerdict) -> Option<&'static str> {
  match verdict {
    | StatusVerdict::Accepted(_) => None,
    | StatusVerdict::Missing => Some("status-missing"),
    | StatusVerdict::Several => Some("status-several"),
    | StatusVerdict::ReverseDraft => Some("status-reverse-draft"),
    | StatusVerdict::Unknown => Some("status-unknown"),
  }
}

fn link_label(verdict: LinkVerdict) -> Option<&'static str> {
  match verdict {
    | LinkVerdict::Linked => None,
    | LinkVerdict::Unlinked => Some("link-unlinked"),
    | LinkVerdict::Orphan => Some("link-orphan"),
    | LinkVerdict::NoQuint => Some("link-no-quint"),
  }
}

fn ref_label(verdict: RefVerdict) -> Option<&'static str> {
  match verdict {
    | RefVerdict::WellFormed => None,
    | RefVerdict::UnknownForm => Some("ref-unknown-form"),
    | RefVerdict::Unpinned => Some("ref-unpinned"),
    | RefVerdict::BadAnchor => Some("ref-bad-anchor"),
    | RefVerdict::BadSuite => Some("ref-bad-suite"),
    | RefVerdict::BadCase => Some("ref-bad-case"),
    | RefVerdict::BadResource => Some("ref-bad-resource"),
  }
}

#[test]
fn forward_trace_traces_cover_every_rejection() {
  let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(TRACES).unwrap();
  let reported: BTreeSet<&str> =
    runs.values().flatten().flat_map(|state| set_members(&state["violations"])).map(|v| field(v, "rule")).collect();
  for verdict in [
    StatusVerdict::Accepted(Status::ForwardDraft),
    StatusVerdict::Accepted(Status::Reviewed),
    StatusVerdict::Missing,
    StatusVerdict::Several,
    StatusVerdict::ReverseDraft,
    StatusVerdict::Unknown,
  ] {
    assert!(status_label(verdict).is_none_or(|label| reported.contains(label)), "{verdict:?} is never replayed");
  }
  for verdict in [LinkVerdict::Linked, LinkVerdict::Unlinked, LinkVerdict::Orphan, LinkVerdict::NoQuint] {
    assert!(link_label(verdict).is_none_or(|label| reported.contains(label)), "{verdict:?} is never replayed");
  }
  for verdict in [
    RefVerdict::WellFormed,
    RefVerdict::UnknownForm,
    RefVerdict::Unpinned,
    RefVerdict::BadAnchor,
    RefVerdict::BadSuite,
    RefVerdict::BadCase,
    RefVerdict::BadResource,
  ] {
    assert!(ref_label(verdict).is_none_or(|label| reported.contains(label)), "{verdict:?} is never replayed");
  }
}

fn run_raw_feature(tag: &str, feature: &str, links: &str) -> (bool, Vec<String>) {
  let unique = TREES.fetch_add(1, Ordering::Relaxed);
  let root = env::temp_dir().join(format!("forward-trace-raw-{}-{unique}-{tag}", id()));
  let domain = root.join("demo");
  fs::create_dir_all(&domain).unwrap();
  fs::write(domain.join("scenarios.feature"), feature).unwrap();
  fs::write(domain.join("links.yaml"), links).unwrap();
  let output = xtask_cli().args(["forward-trace", "--root"]).arg(&root).output().unwrap();
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  let lines = stderr.lines().filter(|line| line.starts_with("forward-trace: ")).map(str::to_owned).collect();
  (output.status.success(), lines)
}

#[test]
fn doc_strings_do_not_invent_scenarios_or_leak_status_tags() {
  let feature = r#"# language: en
Feature: demo
  @SCN-DEMO-001 @status:forward-draft
  Scenario: first
    Given a triple-quoted feature snippet:
      """gherkin
      @SCN-FAKE-001 @status:reviewed
      Scenario: fake in triple quotes
        Given nothing
      """
    And a fenced feature snippet:
      ```gherkin
      @SCN-FAKE-002 @status:reviewed
      Scenario Outline: fake in backticks
        Given <x>
      ```

  @SCN-DEMO-002
  Scenario: second omits status
    Given b
"#;
  let links = "\
domain: demo
domain_code: DEMO
scenarios:
  SCN-DEMO-001:
    quint_runs: [demoRun]
    upstream_sources: []
  SCN-DEMO-002:
    quint_runs: [demoRun]
    upstream_sources: []
";
  let (ok, lines) = run_raw_feature("docstring", feature, links);
  assert!(!ok, "second scenario omitted @status: and must fail");
  assert_eq!(lines, vec!["forward-trace: demo/SCN-DEMO-002: status-missing"]);
}

#[test]
fn description_prose_and_inline_tag_comments_do_not_bleed_tags() {
  let feature = r#"# language: en
Feature: demo
  @status:reviewed describes accepted scenarios in prose.
  @status:reviewed
  Another description line clears any tag-like line above it.

  @SCN-DEMO-001 @status:forward-draft # @status:reviewed
  Example: first uses inline comment and Example alias
    Description mentioning @status:reviewed inline
    @status:reviewed
    Given a step
      | col |
      | @status:reviewed |

  @SCN-DEMO-002
  Scenario Template: second omits status
    Given <x>
    @status:reviewed
    Scenarios:
      | x |
      | 1 |

  @SCN-DEMO-003
  Scenario: third also omits status after Scenarios tags
    Given c
"#;
  let links = "\
domain: demo
domain_code: DEMO
scenarios:
  SCN-DEMO-001:
    quint_runs: [demoRun]
    upstream_sources: []
  SCN-DEMO-002:
    quint_runs: [demoRun]
    upstream_sources: []
  SCN-DEMO-003:
    quint_runs: [demoRun]
    upstream_sources: []
";
  let (ok, lines) = run_raw_feature("prose", feature, links);
  assert!(!ok, "scenarios without @status: must fail");
  assert_eq!(lines, vec![
    "forward-trace: demo/SCN-DEMO-002: status-missing",
    "forward-trace: demo/SCN-DEMO-003: status-missing"
  ]);
}

#[test]
fn unclosed_doc_string_is_reported() {
  let feature = r#"# language: en
Feature: demo
  @SCN-DEMO-001 @status:forward-draft
  Scenario: unclosed
    Given text:
      """
      still open at eof
"#;
  let links = "\
domain: demo
domain_code: DEMO
scenarios:
  SCN-DEMO-001:
    quint_runs: [demoRun]
    upstream_sources: []
";
  let (ok, lines) = run_raw_feature("unclosed", feature, links);
  assert!(!ok, "unclosed doc string must fail");
  assert_eq!(lines, vec!["forward-trace: demo: unclosed-doc-string"]);
}
