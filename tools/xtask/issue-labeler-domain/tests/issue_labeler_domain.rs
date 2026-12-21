// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeSet;

use issue_labeler_domain::{
  ascii_lower_byte, classify_issue, decide_issue_write, eq_ignore_ascii_case_bytes, matches_glob, missing_labels,
  next_glob_token, plan_issue_write, reconcile_after_recheck, select_explicit_issue_type, should_add_missing_label,
  should_emit_label, step_double_star, step_double_star_slash, step_literal, step_star, ExplicitIssueType, GlobToken,
  IssueInput, IssueSnapshot, LabelRule, WriteDecision,
};

fn repo_rules() -> Vec<LabelRule> {
  vec![
    LabelRule {
      label: "area:actor-classic".to_string(),
      globs: vec![
        "crates/fraktor-actor/**".to_string(),
        "crates/fraktor-actor-kernel/**".to_string(),
        "crates/fraktor-actor-kernel-domain/**".to_string(),
        "crates/fraktor-actor-port/**".to_string(),
        "crates/fraktor-actor-adaptor-*/**".to_string(),
        "crates/fraktor-testkit/**".to_string(),
      ],
    },
    LabelRule {
      label: "area:actor-typed".to_string(),
      globs: vec![
        "crates/fraktor-actor-typed/**".to_string(),
        "crates/fraktor-actor-typed-domain/**".to_string(),
        "crates/fraktor-testkit-typed/**".to_string(),
      ],
    },
    LabelRule { label: "area:stream".to_string(), globs: vec!["crates/fraktor-stream*/**".to_string()] },
    LabelRule { label: "area:remote".to_string(), globs: vec!["crates/fraktor-remote*/**".to_string()] },
    LabelRule { label: "area:examples".to_string(), globs: vec!["examples/**".to_string()] },
    LabelRule {
      label: "area:formal-verification".to_string(),
      globs: vec![
        "**/*.qnt".to_string(),
        "quint-verify/**".to_string(),
        "tools/lean/**".to_string(),
        "specs/**".to_string(),
        "mbt-replays/**".to_string(),
        "ledger/**".to_string(),
      ],
    },
    LabelRule { label: "area:benchmarks".to_string(), globs: vec!["benchmarks/**".to_string()] },
    LabelRule {
      label: "area:release".to_string(),
      globs: vec![
        ".github/release-gate.py".to_string(),
        ".github/release_gate_*.py".to_string(),
        ".github/crates-io.py".to_string(),
        ".github/crates_io_*.py".to_string(),
        ".github/workflows/lib-*.yml".to_string(),
        "tools/xtask/specs/release_path.qnt".to_string(),
        "scripts/check_crate_packaging.py".to_string(),
      ],
    },
    LabelRule {
      label: "ci".to_string(),
      globs: vec![
        ".github/**".to_string(),
        "tools/xtask/**".to_string(),
        "scripts/**".to_string(),
        "renovate.json".to_string(),
        "deny.toml".to_string(),
      ],
    },
    LabelRule {
      label: "documentation".to_string(),
      globs: vec!["docs/**".to_string(), "website/**".to_string(), "**/*.md".to_string()],
    },
  ]
}

fn input(title: &str, body: &str, issue_type: Option<&str>) -> IssueInput {
  IssueInput { title: title.to_string(), body: body.to_string(), issue_type: issue_type.map(str::to_string) }
}

fn set(items: &[&str]) -> BTreeSet<String> {
  items.iter().map(|s| (*s).to_string()).collect()
}

#[test]
fn pr_fixture_parity_including_overlapping_matches() {
  let rules = repo_rules();
  let cases: &[(&str, &[&str])] = &[
    ("crates/fraktor-actor-kernel/src/lib.rs", &["area:actor-classic"]),
    ("crates/fraktor-actor-adaptor-tokio/src/lib.rs", &["area:actor-classic"]),
    ("crates/fraktor-actor-typed/src/lib.rs", &["area:actor-typed"]),
    ("crates/fraktor-stream-typed/src/lib.rs", &["area:stream"]),
    ("crates/fraktor-remote-kernel/src/lib.rs", &["area:remote"]),
    ("crates/fraktor-actor-kernel/specs/lifecycle.qnt", &["area:actor-classic", "area:formal-verification"]),
    ("specs/actor/mailbox.qnt", &["area:formal-verification"]),
    (".github/release-gate.py", &["area:release", "ci"]),
    (".github/workflows/labeler.yml", &["ci"]),
    ("README.md", &["documentation"]),
    ("crates/fraktor-remote/README.md", &["area:remote", "documentation"]),
    (".hidden/.notes.md", &["documentation"]),
    ("tools/xtask/specs/release_path.qnt", &["area:formal-verification", "area:release", "ci"]),
    ("crates/fraktor-actor-adaptor-a/b/src/lib.rs", &["area:actor-classic"]),
    ("crates/fraktor-actor-typed-other/lib.rs", &[]),
    ("Cargo.lock", &[]),
  ];

  for (path, expected) in cases {
    let got: BTreeSet<String> =
      classify_issue(&rules, &input("Investigate file", &format!("See `{path}` for details."), None), &[])
        .into_iter()
        .collect();
    assert_eq!(got, set(expected), "path={path}");
  }
}

#[test]
fn classic_vs_typed_and_ambiguous_actor_text() {
  let rules = repo_rules();
  assert_eq!(
    classify_issue(&rules, &input("actor lifecycle question", "An actor stops unexpectedly.", None), &[]),
    Vec::<String>::new()
  );
  assert_eq!(
    classify_issue(&rules, &input("アクターの停止順序", "アクターのライフサイクルを確認したい。", None), &[]),
    Vec::<String>::new()
  );
  assert_eq!(
    classify_issue(&rules, &input("Classic actor mailbox issue", "In fraktor-actor-kernel", None), &[]),
    vec!["area:actor-classic"]
  );
  assert_eq!(
    classify_issue(&rules, &input("型付きアクターの挙動", "BehaviorTestKit の動作について", None), &[]),
    vec!["area:actor-typed"]
  );
  assert_eq!(
    classify_issue(&rules, &input("クラシックアクターと型付きアクターの両方", "", None), &[]),
    vec!["area:actor-classic", "area:actor-typed"]
  );
}

#[test]
fn english_and_japanese_module_cues_and_multi_label_matches() {
  let rules = repo_rules();
  assert_eq!(
    classify_issue(&rules, &input("ストリームとArteryの連携", "Quint 仕様とワークフローも更新する。", None), &[]),
    vec!["area:formal-verification", "area:remote", "area:stream", "ci"]
  );
  // Upstream/downstream in Japanese must not false-trigger area:stream; remote branch must not trigger area:remote.
  assert_eq!(
    classify_issue(&rules, &input("アップストリームとの差分確認", "リモートブランチから取得する。", None), &[]),
    Vec::<String>::new()
  );
  assert_eq!(
    classify_issue(&rules, &input("ベンチマークとドキュメント", "CodSpeed の手順書を更新する。", None), &[]),
    vec!["area:benchmarks", "documentation"]
  );
  assert_eq!(
    classify_issue(&rules, &input("リリースゲートとサンプルコード", "crates.io 公開前の実行例を確認", None), &[]),
    vec!["area:examples", "area:release"]
  );
}

#[test]
fn explicit_bug_and_enhancement_only_and_never_infer_severity_points_or_queue() {
  let rules = repo_rules();

  // Explicit GitHub Issue Type
  assert_eq!(
    classify_issue(
      &rules,
      &input("Investigate mailbox", "See crates/fraktor-actor-kernel/src/lib.rs", Some("Bug")),
      &[]
    ),
    vec!["area:actor-classic", "bug"]
  );
  assert_eq!(
    classify_issue(&rules, &input("Add helper", "See crates/fraktor-stream/src/lib.rs", Some("Enhancement")), &[]),
    vec!["area:stream", "enhancement"]
  );

  // Explicit title prefixes
  assert_eq!(
    classify_issue(&rules, &input("fix(remote): handle reconnect", "", None), &[]),
    vec!["area:remote", "bug"]
  );
  assert_eq!(
    classify_issue(&rules, &input("feat(actor-typed): add adapter", "", None), &[]),
    vec!["area:actor-typed", "enhancement"]
  );

  // Ambiguous / conflicting type signals emit neither bug nor enhancement
  assert_eq!(
    classify_issue(
      &rules,
      &input("Something is broken or maybe an enhancement?", "Maybe a bug, maybe a feature.", None),
      &[],
    ),
    Vec::<String>::new()
  );
  assert_eq!(
    classify_issue(&rules, &input("fix(stream): add feature", "Type: Enhancement", None), &[]),
    vec!["area:stream"]
  );

  // Never infer severity, points, or queue controls even if explicitly mentioned in text
  let labels = classify_issue(
    &rules,
    &input(
      "ci(labeler): severity:critical points:8 merge-hold queue:ejected",
      "Needs severity:major, points:5, inprogress, needs-approval",
      None,
    ),
    &[],
  );
  assert_eq!(labels, vec!["ci"]);
}

#[test]
fn repository_bug_template_boilerplate_does_not_cause_false_positives() {
  let rules = repo_rules();
  let body = r#"
> **When to use `bug` vs `enhancement`**:
> - **Use `bug` (this template)** for: (1) defects in production crates (`crates/*`)
> - **Use `Enhancement Request` (`enhancement` + `ci` / `area:formal-verification` / `security`) instead** for: (1) hardening internal checkers/linters (`tools/xtask`, `tools/syn-check`, workflow static parsers)

# Trigger
(Production crate defect, Quint counterexample, upstream Pekko v2.0.0 comparison, real CI/operational failure, etc.)

# Reproduction Steps
1. Spawn a classic actor in `crates/fraktor-actor-kernel/src/lib.rs:42`

# Expected Behavior
It stops cleanly.

# Actual Behavior
It hangs.

# Why This Was Not Caught Earlier (Shift-Left)
- Escape cause category (1: missing spec intermediate/abnormal transition / 2: unseparated pure logic or missing Lean proof / 3: missing MBT wiring / 4: outside Quint & Lean):
- Earliest stage that could have caught it (Design / Spec / Quint / Static Check / Test Strength / Review / CI & Ops):
- Check to add at that stage (categories 1–3 must feed back into `.qnt`, `*-domain` + Lean 4, or real-path MBT in the fixing PR; see `docs/design/bug-shift-left.md` and `docs/guides/testing-and-verification.md`):
"#;

  assert_eq!(classify_issue(&rules, &input("Actor stop hangs", body, None), &[]), vec!["area:actor-classic", "bug"]);
}

#[test]
fn existing_issue_type_labels_suppress_conflicting_inferred_types() {
  let rules = repo_rules();

  // Enhancement Request already labeled `enhancement` with a `fix(...)` title must NOT receive `bug`.
  let checker_hardening = IssueSnapshot {
    number: 1001,
    is_open: true,
    is_pull_request: false,
    input: input(
      "fix(xtask): harden checker against theoretical edge cases",
      "# Trigger\nImprove internal checker coverage.",
      None,
    ),
    existing_labels: vec!["enhancement".to_string()],
  };
  assert_eq!(plan_issue_write(&rules, &checker_hardening), vec!["ci"]);

  // Already carrying both `enhancement` and `ci` requires no write at all.
  let already_labeled =
    IssueSnapshot { existing_labels: vec!["ENHANCEMENT".to_string(), "ci".to_string()], ..checker_hardening.clone() };
  assert_eq!(plan_issue_write(&rules, &already_labeled), Vec::<String>::new());

  // Existing `bug` label (case-insensitive) suppresses inferred `enhancement`.
  let bug_with_feat_title = IssueSnapshot {
    number: 1002,
    is_open: true,
    is_pull_request: false,
    input: input("feat(stream): tighten backpressure guard", "Type: Enhancement", None),
    existing_labels: vec!["Bug".to_string()],
  };
  assert_eq!(plan_issue_write(&rules, &bug_with_feat_title), vec!["area:stream"]);

  // Conflicting explicit API type vs existing issue-type label suppresses adding the conflicting label.
  let api_conflicts_existing = IssueSnapshot {
    input: input("fix(xtask): harden checker", "", Some("Bug")),
    existing_labels: vec!["enhancement".to_string(), "ci".to_string()],
    ..checker_hardening.clone()
  };
  assert_eq!(plan_issue_write(&rules, &api_conflicts_existing), Vec::<String>::new());

  // Existing `documentation` label is additive and does not suppress explicit issue-type detection.
  let doc_bug = IssueSnapshot {
    number: 1003,
    is_open: true,
    is_pull_request: false,
    input: input("fix(docs): broken link in README.md", "", None),
    existing_labels: vec!["documentation".to_string()],
  };
  assert_eq!(plan_issue_write(&rules, &doc_bug), vec!["bug"]);

  // Concurrent triage adding `enhancement` before recheck suppresses `bug`.
  let triaged_before_recheck = IssueSnapshot {
    existing_labels: vec!["enhancement".to_string()],
    ..IssueSnapshot { existing_labels: Vec::new(), ..checker_hardening }
  };
  assert_eq!(reconcile_after_recheck(&rules, &triaged_before_recheck), vec!["ci"]);
}

#[test]
fn reconcile_preserves_existing_excludes_prs_and_closed_and_rechecks() {
  let rules = repo_rules();
  let open_issue = IssueSnapshot {
    number: 42,
    is_open: true,
    is_pull_request: false,
    input: input("ci(labeler): sync labels", "See `.github/workflows/labeler.yml`", Some("Enhancement")),
    existing_labels: vec!["CI".to_string(), "points:3".to_string()],
  };
  // Case-insensitive match preserves existing "CI" and "points:3", adds only missing "enhancement".
  assert_eq!(plan_issue_write(&rules, &open_issue), vec!["enhancement"]);

  // PR items returned by GitHub's /issues endpoint are strictly excluded.
  let pr_item = IssueSnapshot { is_pull_request: true, ..open_issue.clone() };
  assert_eq!(plan_issue_write(&rules, &pr_item), Vec::<String>::new());

  // Closed issues receive no writes.
  let closed_issue = IssueSnapshot { is_open: false, ..open_issue.clone() };
  assert_eq!(plan_issue_write(&rules, &closed_issue), Vec::<String>::new());

  // Recheck after concurrent labeling sees no remaining missing labels.
  let after_concurrent = IssueSnapshot {
    existing_labels: vec!["ci".to_string(), "enhancement".to_string(), "points:3".to_string()],
    ..open_issue
  };
  assert_eq!(reconcile_after_recheck(&rules, &after_concurrent), Vec::<String>::new());

  assert_eq!(missing_labels(&["ci".to_string(), "bug".to_string()], &["BUG".to_string()]), vec!["ci"]);
  assert!(matches_glob("**/*.md", ".hidden/.notes.md"));
  assert!(!matches_glob("crates/fraktor-actor-typed/**", "crates/fraktor-actor-typed-other/lib.rs"));
}

#[test]
fn pure_decision_helpers_and_glob_negative_controls() {
  // Explicit issue-type precedence: API type and existing labels override conflicting cues;
  // conflicting explicit sources emit none.
  assert_eq!(
    select_explicit_issue_type(Some(ExplicitIssueType::Bug), false, false, false, true),
    Some(ExplicitIssueType::Bug)
  );
  assert_eq!(
    select_explicit_issue_type(Some(ExplicitIssueType::Enhancement), false, false, true, false),
    Some(ExplicitIssueType::Enhancement)
  );
  assert_eq!(select_explicit_issue_type(None, false, true, true, false), Some(ExplicitIssueType::Enhancement));
  assert_eq!(select_explicit_issue_type(None, true, false, false, true), Some(ExplicitIssueType::Bug));
  assert_eq!(select_explicit_issue_type(Some(ExplicitIssueType::Bug), false, true, true, false), None);
  assert_eq!(select_explicit_issue_type(Some(ExplicitIssueType::Enhancement), true, false, false, true), None);
  assert_eq!(select_explicit_issue_type(None, true, true, true, false), None);
  assert_eq!(select_explicit_issue_type(None, false, false, true, true), None);
  assert_eq!(select_explicit_issue_type(None, false, false, false, false), None);

  // Rule admission vs explicit type bypass.
  assert!(should_emit_label(false, false, false, true));
  assert!(!should_emit_label(false, true, true, false));
  assert!(should_emit_label(true, false, true, false));

  // Case-insensitive byte equality and write-plan gating.
  assert_eq!(ascii_lower_byte(b'A'), b'a');
  assert_eq!(ascii_lower_byte(b'Z'), b'z');
  assert_eq!(ascii_lower_byte(b'/'), b'/');
  assert!(eq_ignore_ascii_case_bytes(b"Area:Remote", b"area:remote"));
  assert!(!eq_ignore_ascii_case_bytes(b"ci", b"bug"));
  assert!(!should_add_missing_label(true));
  assert!(should_add_missing_label(false));
  assert_eq!(decide_issue_write(false, true, true), WriteDecision::SkipClosed);
  assert_eq!(decide_issue_write(true, true, true), WriteDecision::SkipPullRequest);
  assert_eq!(decide_issue_write(true, false, false), WriteDecision::NoMissingLabels);
  assert_eq!(decide_issue_write(true, false, true), WriteDecision::AddLabels);

  // Glob token precedence, `*` vs `/` boundary, `**/` zero-directory match, and negative controls.
  assert_eq!(next_glob_token(b"**/*.md", 0), Some((GlobToken::DoubleStarSlash, 3)));
  assert_eq!(next_glob_token(b"a/**", 2), Some((GlobToken::DoubleStar, 4)));
  assert_eq!(next_glob_token(b"*.rs", 0), Some((GlobToken::Star, 1)));
  assert_eq!(next_glob_token(b"a", 0), Some((GlobToken::Literal(b'a'), 1)));
  assert_eq!(next_glob_token(b"a", 1), None);

  assert!(step_literal(true, b'x', b'x'));
  assert!(!step_literal(true, b'x', b'y'));
  assert_eq!(step_star(true, false, true, b'/'), (true, false));
  assert_eq!(step_star(true, false, true, b'a'), (true, true));
  assert_eq!(step_double_star(false, true), (true, true));
  assert_eq!(step_double_star_slash(false, true, true, b'a'), (true, false, true));
  assert_eq!(step_double_star_slash(true, false, true, b'/'), (false, true, true));

  assert!(matches_glob("*.rs", "lib.rs"));
  assert!(!matches_glob("*.rs", "src/lib.rs"));
  assert!(matches_glob("**/*.md", "README.md"));
  assert!(matches_glob("**/*.md", "docs/guides/README.md"));
  assert!(!matches_glob("**/*.md", "README.rs"));
  assert!(!matches_glob("**/a", "ba"));
}
