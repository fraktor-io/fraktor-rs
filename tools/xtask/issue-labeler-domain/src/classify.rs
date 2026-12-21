// SPDX-License-Identifier: Apache-2.0
use alloc::collections::BTreeSet;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::explicit_issue_type::ExplicitIssueType;
use crate::issue_input::IssueInput;
use crate::label_rule::LabelRule;
use crate::paths::{extract_candidate_paths, match_rules_for_paths, strip_untrusted_boilerplate};
use crate::reconcile::eq_ignore_ascii_case_bytes;

fn is_ascii_ident(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'
}

fn contains_ascii_term(haystack_lower: &str, needle_lower: &str) -> bool {
  let bytes = haystack_lower.as_bytes();
  let nbytes = needle_lower.as_bytes();
  if nbytes.is_empty() || nbytes.len() > bytes.len() {
    return false;
  }
  let mut offset = 0;
  while let Some(pos) = haystack_lower[offset..].find(needle_lower) {
    let start = offset + pos;
    let end = start + nbytes.len();
    let left_ok = start == 0 || !is_ascii_ident(bytes[start - 1]);
    let right_ok = end == bytes.len() || !is_ascii_ident(bytes[end]);
    if left_ok && right_ok {
      return true;
    }
    offset = start + 1;
  }
  false
}

fn contains_ascii_prefix(haystack_lower: &str, prefix_lower: &str) -> bool {
  let bytes = haystack_lower.as_bytes();
  let mut offset = 0;
  while let Some(pos) = haystack_lower[offset..].find(prefix_lower) {
    let start = offset + pos;
    if start == 0 || !is_ascii_ident(bytes[start - 1]) {
      return true;
    }
    offset = start + 1;
  }
  false
}

fn contains_any_ascii_term(haystack_lower: &str, terms: &[&str]) -> bool {
  terms.iter().any(|term| contains_ascii_term(haystack_lower, term))
}

fn contains_any_literal(haystack: &str, terms: &[&str]) -> bool {
  terms.iter().any(|term| haystack.contains(term))
}

fn contains_japanese_stream(text: &str) -> bool {
  let mut offset = 0;
  while let Some(pos) = text[offset..].find("ストリーム") {
    let start = offset + pos;
    let before = &text[..start];
    if !before.ends_with("アップ") && !before.ends_with("ダウン") {
      return true;
    }
    offset = start + "ストリーム".len();
  }
  false
}

fn parse_title_prefix_and_scope(title_lower: &str) -> (Option<&str>, Option<&str>) {
  let trimmed = title_lower.trim_start();
  let Some((head, _)) = trimmed.split_once(':') else {
    return (None, None);
  };
  let head = head.trim();
  if let Some((kind, rest)) = head.split_once('(') {
    if let Some(scope) = rest.strip_suffix(')') {
      return (Some(kind.trim()), Some(scope.trim()));
    }
  }
  (Some(head), None)
}

fn classify_title_scope(title_lower: &str, labels: &mut BTreeSet<String>) {
  let (kind, scope) = parse_title_prefix_and_scope(title_lower);
  match kind {
    | Some("ci") => {
      labels.insert("ci".to_string());
    },
    | Some("docs" | "doc") => {
      labels.insert("documentation".to_string());
    },
    | _ => {},
  }
  let Some(scope) = scope else {
    return;
  };
  match scope {
    | "actor-classic" | "classic" | "actor-kernel" | "actor-port" => {
      labels.insert("area:actor-classic".to_string());
    },
    | "actor-typed" | "typed" => {
      labels.insert("area:actor-typed".to_string());
    },
    | "stream" | "streams" => {
      labels.insert("area:stream".to_string());
    },
    | "remote" | "artery" => {
      labels.insert("area:remote".to_string());
    },
    | "examples" | "example" => {
      labels.insert("area:examples".to_string());
    },
    | "quint" | "lean" | "lean4" | "mbt" | "formal-verification" | "specs" | "ledger" => {
      labels.insert("area:formal-verification".to_string());
    },
    | "bench" | "benchmarks" | "benchmark" | "codspeed" => {
      labels.insert("area:benchmarks".to_string());
    },
    | "release" | "packaging" => {
      labels.insert("area:release".to_string());
    },
    | "ci" | "labeler" | "workflows" | "workflow" | "xtask" => {
      labels.insert("ci".to_string());
    },
    | "docs" | "doc" | "readme" => {
      labels.insert("documentation".to_string());
    },
    | _ => {},
  }
}

fn classify_actor_cues(lower: &str, raw: &str, labels: &mut BTreeSet<String>) {
  let classic_terms = [
    "fraktor-actor",
    "fraktor_actor",
    "fraktor-actor-kernel",
    "fraktor_actor_kernel",
    "fraktor-actor-kernel-domain",
    "fraktor_actor_kernel_domain",
    "fraktor-actor-port",
    "fraktor_actor_port",
    "fraktor-testkit",
    "fraktor_testkit",
    "actor-classic",
    "classic actor",
    "actor classic",
    "untyped actor",
    "actor-kernel",
    "actor kernel",
    "actor-port",
  ];
  let classic_ja = ["クラシックアクター", "クラシック アクター", "classic アクター"];
  if contains_any_ascii_term(lower, &classic_terms)
    || contains_ascii_prefix(lower, "fraktor-actor-adaptor-")
    || contains_ascii_prefix(lower, "fraktor_actor_adaptor_")
    || contains_any_literal(raw, &classic_ja)
  {
    labels.insert("area:actor-classic".to_string());
  }

  let typed_terms = [
    "fraktor-actor-typed",
    "fraktor_actor_typed",
    "fraktor-actor-typed-domain",
    "fraktor_actor_typed_domain",
    "fraktor-testkit-typed",
    "fraktor_testkit_typed",
    "actor-typed",
    "typed actor",
    "actor typed",
    "typed behavior",
    "typed actorcontext",
    "actortestkit",
    "behaviortestkit",
  ];
  let typed_ja = ["型付きアクター", "型付き アクター", "typed アクター"];
  if contains_any_ascii_term(lower, &typed_terms) || contains_any_literal(raw, &typed_ja) {
    labels.insert("area:actor-typed".to_string());
  }
}

fn classify_domain_cues(lower: &str, raw: &str, labels: &mut BTreeSet<String>) {
  let stream_terms = [
    "fraktor-stream",
    "fraktor_stream",
    "pekko stream",
    "reactive stream",
    "stream stage",
    "stream graph",
    "materializer",
  ];
  if contains_any_ascii_term(lower, &stream_terms)
    || contains_ascii_prefix(lower, "fraktor-stream-")
    || contains_ascii_prefix(lower, "fraktor_stream_")
    || contains_japanese_stream(raw)
  {
    labels.insert("area:stream".to_string());
  }

  let remote_terms =
    ["fraktor-remote", "fraktor_remote", "artery", "remote actor", "remoting", "remote transport", "pekko remote"];
  let remote_ja = ["リモートアクター", "リモート通信", "リモートトランスポート"];
  if contains_any_ascii_term(lower, &remote_terms)
    || contains_ascii_prefix(lower, "fraktor-remote-")
    || contains_ascii_prefix(lower, "fraktor_remote_")
    || contains_any_literal(raw, &remote_ja)
  {
    labels.insert("area:remote".to_string());
  }

  let example_terms = ["runnable example", "example app", "example crate"];
  let example_ja = ["サンプルコード", "サンプルアプリ", "実行例"];
  if contains_any_ascii_term(lower, &example_terms) || contains_any_literal(raw, &example_ja) {
    labels.insert("area:examples".to_string());
  }

  let formal_terms = [
    "quint",
    "apalache",
    "lean 4",
    "lean4",
    "aeneas",
    "charon",
    "model-based testing",
    "mbt replay",
    "formal verification",
    "formal spec",
  ];
  let formal_ja = ["形式検証", "形式仕様", "モデル検査", "モデルベーステスト"];
  if contains_any_ascii_term(lower, &formal_terms) || contains_any_literal(raw, &formal_ja) {
    labels.insert("area:formal-verification".to_string());
  }
}

fn classify_ops_and_docs_cues(lower: &str, raw: &str, labels: &mut BTreeSet<String>) {
  let bench_terms = ["benchmark", "benchmarks", "codspeed", "criterion", "actor-compare"];
  if contains_any_ascii_term(lower, &bench_terms) || raw.contains("ベンチマーク") {
    labels.insert("area:benchmarks".to_string());
  }

  let release_terms =
    ["crates.io", "release gate", "release-gate", "release pipeline", "crate packaging", "publish crate"];
  let release_ja = ["リリースゲート", "リリース手順", "パッケージング"];
  if contains_any_ascii_term(lower, &release_terms) || contains_any_literal(raw, &release_ja) {
    labels.insert("area:release".to_string());
  }

  let ci_terms = [
    "github actions",
    "workflow",
    "workflows",
    "merge queue",
    "merge-queue",
    "labeler",
    "xtask",
    "ci pipeline",
    "ci check",
    "ci failure",
    "ci tooling",
    "fast-gates",
    "fast gates",
    "renovate",
  ];
  let ci_ja = ["ワークフロー", "マージキュー", "ラベル付け", "ラベラー", "高速ゲート"];
  if contains_any_ascii_term(lower, &ci_terms) || contains_any_literal(raw, &ci_ja) {
    labels.insert("ci".to_string());
  }

  let docs_terms =
    ["documentation", "readme", "developer guide", "docs guide", "api docs", "rustdoc", "broken link", "markdown link"];
  let docs_ja = ["ドキュメント", "手順書", "リンク切れ"];
  if contains_any_ascii_term(lower, &docs_terms) || contains_any_literal(raw, &docs_ja) {
    labels.insert("documentation".to_string());
  }
}

/// Selects the explicit issue type (`bug` or `enhancement`) with deterministic precedence:
/// 1. Explicit evidence from GitHub Issue Type API metadata (`api_type`) and existing
///    issue-type labels (`has_existing_bug`, `has_existing_enhancement`) takes strict
///    precedence over inferred title/body cues; conflicting explicit evidence yields `None`.
/// 2. Otherwise, emits `Bug` iff only bug cues are present, `Enhancement` iff only
///    enhancement cues are present, and `None` when cues are absent or conflicting.
#[must_use]
pub fn select_explicit_issue_type(
  api_type: Option<ExplicitIssueType>,
  has_existing_bug: bool,
  has_existing_enhancement: bool,
  has_bug_signal: bool,
  has_enhancement_signal: bool,
) -> Option<ExplicitIssueType> {
  let explicit_bug = has_existing_bug || matches!(api_type, Some(ExplicitIssueType::Bug));
  let explicit_enhancement = has_existing_enhancement || matches!(api_type, Some(ExplicitIssueType::Enhancement));
  if explicit_bug || explicit_enhancement {
    return match (explicit_bug, explicit_enhancement) {
      | (true, false) => Some(ExplicitIssueType::Bug),
      | (false, true) => Some(ExplicitIssueType::Enhancement),
      | _ => None,
    };
  }
  match (has_bug_signal, has_enhancement_signal) {
    | (true, false) => Some(ExplicitIssueType::Bug),
    | (false, true) => Some(ExplicitIssueType::Enhancement),
    | _ => None,
  }
}

/// Pure admission decision for whether a candidate label is emitted by `classify_issue`:
/// - Explicit issue types (`bug` / `enhancement`) are emitted even when not listed in
///   `.github/labeler.yml`.
/// - Rule-governed labels (area, `ci`, `documentation`) require both membership in
///   `.github/labeler.yml` (`in_allowed_rules`) and at least one path or cue match.
#[must_use]
pub fn should_emit_label(
  in_allowed_rules: bool,
  path_matched: bool,
  cue_matched: bool,
  is_explicit_type: bool,
) -> bool {
  is_explicit_type || (in_allowed_rules && (path_matched || cue_matched))
}

fn explicit_type_from_api(issue_type: Option<&str>) -> Option<ExplicitIssueType> {
  let normalized = issue_type?.trim().to_ascii_lowercase();
  match normalized.as_str() {
    | "bug" => Some(ExplicitIssueType::Bug),
    | "enhancement" | "feature" => Some(ExplicitIssueType::Enhancement),
    | _ => None,
  }
}

fn detect_existing_issue_types(existing_labels: &[String]) -> (bool, bool) {
  let mut has_bug = false;
  let mut has_enhancement = false;
  for label in existing_labels {
    let bytes = label.as_bytes();
    if eq_ignore_ascii_case_bytes(bytes, b"bug") {
      has_bug = true;
    } else if eq_ignore_ascii_case_bytes(bytes, b"enhancement") {
      has_enhancement = true;
    }
  }
  (has_bug, has_enhancement)
}

fn detect_explicit_issue_type(
  input: &IssueInput,
  existing_labels: &[String],
  cleaned_body: &str,
) -> Option<ExplicitIssueType> {
  let api_type = explicit_type_from_api(input.issue_type.as_deref());
  let (has_existing_bug, has_existing_enhancement) = detect_existing_issue_types(existing_labels);
  if api_type.is_some() || has_existing_bug || has_existing_enhancement {
    return select_explicit_issue_type(api_type, has_existing_bug, has_existing_enhancement, false, false);
  }
  let mut has_bug = false;
  let mut has_enhancement = false;

  let title_lower = input.title.to_ascii_lowercase();
  let title_trimmed = title_lower.trim_start();
  let (prefix, _) = parse_title_prefix_and_scope(title_trimmed);
  if matches!(prefix, Some("bug" | "fix")) || title_trimmed.starts_with("[bug]") {
    has_bug = true;
  }
  if matches!(prefix, Some("enhancement" | "feat" | "feature"))
    || title_trimmed.starts_with("[enhancement]")
    || title_trimmed.starts_with("[feature]")
  {
    has_enhancement = true;
  }

  let body_lower = cleaned_body.to_ascii_lowercase();
  let has_bug_template_en = body_lower.contains("# reproduction steps")
    && body_lower.contains("# expected behavior")
    && body_lower.contains("# actual behavior");
  let has_bug_template_ja =
    cleaned_body.contains("再現手順") && cleaned_body.contains("期待される動作") && cleaned_body.contains("実際の動作");
  if has_bug_template_en || has_bug_template_ja {
    has_bug = true;
  }

  for line in cleaned_body.lines() {
    let trimmed = line.trim();
    let lower = trimmed.to_ascii_lowercase();
    if let Some(val) = lower.strip_prefix("issue type:").or_else(|| lower.strip_prefix("type:")).map(str::trim) {
      match val {
        | "bug" | "bug report" => has_bug = true,
        | "enhancement" | "enhancement request" | "feature" | "feature request" => has_enhancement = true,
        | _ => {},
      }
    }
    if let Some(val) = trimmed.strip_prefix("種別:").or_else(|| trimmed.strip_prefix("種別：")).map(str::trim) {
      match val {
        | "バグ" | "不具合" => has_bug = true,
        | "機能追加" | "改善" | "機能要望" => has_enhancement = true,
        | _ => {},
      }
    }
  }

  select_explicit_issue_type(None, false, false, has_bug, has_enhancement)
}

/// Classifies an issue using shared `.github/labeler.yml` `rules`, explicit module/EN/JA cues,
/// existing issue-type labels, and explicit issue types (`bug` / `enhancement`). Never infers
/// severity, points, or queue controls.
#[must_use]
pub fn classify_issue(rules: &[LabelRule], input: &IssueInput, existing_labels: &[String]) -> Vec<String> {
  let cleaned_body = strip_untrusted_boilerplate(&input.body);
  let mut combined = String::with_capacity(input.title.len() + cleaned_body.len() + 1);
  combined.push_str(&input.title);
  combined.push('\n');
  combined.push_str(&cleaned_body);

  let paths = extract_candidate_paths(&combined);
  let mut labels = match_rules_for_paths(rules, &paths);

  let allowed_rule_labels: BTreeSet<&str> = rules.iter().map(|r| r.label.as_str()).collect();
  let mut cue_labels = BTreeSet::new();
  let title_lower = input.title.to_ascii_lowercase();
  let combined_lower = combined.to_ascii_lowercase();
  classify_title_scope(&title_lower, &mut cue_labels);
  classify_actor_cues(&combined_lower, &combined, &mut cue_labels);
  classify_domain_cues(&combined_lower, &combined, &mut cue_labels);
  classify_ops_and_docs_cues(&combined_lower, &combined, &mut cue_labels);

  for label in cue_labels {
    if should_emit_label(allowed_rule_labels.contains(label.as_str()), false, true, false) {
      labels.insert(label);
    }
  }

  if let Some(kind) = detect_explicit_issue_type(input, existing_labels, &cleaned_body) {
    if should_emit_label(false, false, false, true) {
      labels.insert(kind.as_label().to_string());
    }
  }

  labels.into_iter().collect()
}
