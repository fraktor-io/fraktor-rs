// SPDX-License-Identifier: Apache-2.0
//! Ledger rollup and goal completion evaluation reusing `ledger_domain::domain`.

use std::{
  collections::{BTreeMap, BTreeSet},
  path::{Path, PathBuf},
};

use super::{
  approval::{is_valid_case_record, known_baseline_tags, CaseRecordKind},
  conditional_exclusion::conditional_exclusion_problems,
  domain::{
    is_done as domain_is_done, CaseFacts, Count, GoalTally, GreenCountProblems, NodeFacts, RecordList, RecordTally,
    RollupProblems, Status, TriageFacts,
  },
  lineage::lineage_problems,
  rust_tests::{audit_rust_tests, carried_names, ScanCache},
  yaml::YamlValue,
};

fn validate_rollup_ledger(doc: &YamlValue) -> Result<(&[YamlValue], Option<&YamlValue>), String> {
  if !doc.is_map() {
    return Err("台帳のトップレベルがマッピングではない".to_owned());
  }
  let nodes = match doc.get("nodes") {
    | None => &[][..],
    | Some(YamlValue::Seq(items)) => items.as_slice(),
    | Some(_) => return Err("台帳の nodes が配列でない".to_owned()),
  };
  for (index, node) in nodes.iter().enumerate() {
    if !node.is_map() {
      return Err(format!("台帳の nodes[{index}] がマッピングでない"));
    }
    if !node.get("id").is_some_and(YamlValue::is_text) {
      return Err(format!("台帳の nodes[{index}].id が空でない文字列でない"));
    }
    let Some(pekko) = node.get("pekko").filter(|v| v.is_map()) else {
      return Err(format!("台帳の nodes[{index}].pekko がマッピングでない"));
    };
    if !pekko.get("module").is_some_and(YamlValue::is_text) {
      return Err(format!("台帳の nodes[{index}].pekko.module が空でない文字列でない"));
    }
  }
  let retired_val = doc.get("retired");
  match retired_val {
    | None | Some(YamlValue::Null) => {},
    | Some(YamlValue::Seq(items)) => {
      for (index, entry) in items.iter().enumerate() {
        if !entry.is_map() {
          return Err(format!("台帳の retired[{index}] がマッピングでない"));
        }
        if !entry.get("id").is_some_and(YamlValue::is_text) {
          return Err(format!("台帳の retired[{index}].id が空でない文字列でない"));
        }
      }
    },
    | Some(_) => return Err("台帳の retired が配列でない".to_owned()),
  }
  Ok((nodes, retired_val))
}

/// Resolve the repository root from a ledger path (`<root>/ledger/nodes.yaml` -> `<root>`).
pub fn ledger_repo_root(ledger: &Path, fallback: &Path) -> PathBuf {
  let abs = std::fs::canonicalize(ledger).unwrap_or_else(|_| ledger.to_path_buf());
  if abs.parent().and_then(|p| p.file_name()).and_then(|n| n.to_str()) == Some("ledger") {
    if let Some(root) = abs.parent().and_then(Path::parent) {
      return root.to_path_buf();
    }
  }
  fallback.to_path_buf()
}

fn to_status(value: Option<&YamlValue>) -> Status {
  match value.and_then(YamlValue::as_str) {
    | Some("green") => Status::Green,
    | Some("not_built") => Status::NotBuilt,
    | Some("do_not_port") => Status::DoNotPort,
    | _ => Status::Other,
  }
}

fn to_count(value: Option<&YamlValue>) -> Count {
  match value {
    | None | Some(YamlValue::Null) => Count::Missing,
    | Some(YamlValue::Int(n)) => Count::Value(*n),
    | Some(_) => Count::NotInteger,
  }
}

fn collect_stripped_names(items: &[YamlValue]) -> Vec<String> {
  items
    .iter()
    .filter(|item| item.is_map())
    .filter_map(|item| item.get("name").and_then(YamlValue::as_str))
    .filter(|name| !name.trim().is_empty())
    .map(|name| name.trim().to_owned())
    .collect()
}

fn has_duplicates(names: &[String]) -> bool {
  let unique: BTreeSet<&String> = names.iter().collect();
  unique.len() != names.len()
}

fn to_record_list(value: Option<&YamlValue>, kind: CaseRecordKind) -> (RecordList, Vec<String>) {
  match value {
    | None | Some(YamlValue::Null) => (RecordList::Missing, Vec::new()),
    | Some(YamlValue::Seq(items)) => {
      let invalid = items.iter().filter(|item| !is_valid_case_record(item, kind)).count() as u32;
      let names = collect_stripped_names(items);
      let tally = RecordTally { len: items.len() as u32, invalid, duplicate_names: has_duplicates(&names) };
      (RecordList::List(tally), names)
    },
    | Some(other) => (RecordList::NotList { truthy: other.is_truthy() }, Vec::new()),
  }
}

fn node_to_facts(node: &YamlValue, ignored_counted: u32) -> NodeFacts {
  let status = to_status(node.get("status"));
  let triage = node.get("triage").filter(|v| v.is_map()).map(|t| TriageFacts {
    kind_is_not_built: t.get("kind").and_then(YamlValue::as_str) == Some("not_built"),
    reason_is_text:    t.get("reason").is_some_and(YamlValue::is_text),
  });
  let cases_val = node.get("cases");
  let (cases, carried_cases) = match cases_val.filter(|v| v.is_map()) {
    | Some(cases_map) => {
      let (excluded, ex_names) = to_record_list(cases_map.get("excluded"), CaseRecordKind::Excluded);
      let (not_built, nb_names) = to_record_list(cases_map.get("not_built"), CaseRecordKind::NotBuilt);
      let ex_set: BTreeSet<&String> = ex_names.iter().collect();
      let cross_duplicate = nb_names.iter().any(|n| ex_set.contains(n));
      let facts = CaseFacts {
        total: to_count(cases_map.get("total")),
        ported: to_count(cases_map.get("ported")),
        passing: to_count(cases_map.get("passing")),
        excluded,
        not_built,
        cross_duplicate,
      };
      (Some(facts), carried_names(cases_map).len() as u32)
    },
    | None => (None, 0),
  };
  NodeFacts { status, triage, cases, carried_cases, ignored_counted }
}

/// Format `RollupProblems` into Japanese diagnostic lines matching `rollup.not_built_problems`.
pub fn not_built_problem_messages(node: &YamlValue) -> Vec<String> {
  let facts = node_to_facts(node, 0);
  let problems = RollupProblems::of(facts);
  if problems.is_empty() {
    return Vec::new();
  }
  let mut out = Vec::new();
  if problems.triage_not_mapping {
    out.push("triage がマッピングでない".to_owned());
  }
  if problems.cases_not_mapping {
    out.push("cases がマッピングでない".to_owned());
  }
  if problems.triage_kind_not_not_built {
    out.push("triage.kind が not_built でない".to_owned());
  }
  if problems.triage_reason_blank {
    out.push("triage.reason が空".to_owned());
  }
  if problems.not_built_empty {
    out.push("cases.not_built が空".to_owned());
  }
  if problems.ported_not_zero {
    out.push("cases.ported が整数の 0 でない".to_owned());
  }
  if problems.passing_not_zero {
    out.push("cases.passing が整数の 0 でない".to_owned());
  }
  if problems.total_not_positive {
    out.push("cases.total が正の整数でない".to_owned());
  }
  if problems.total_differs_from_records {
    out.push("cases.not_built の件数が cases.total と違う".to_owned());
  }
  if problems.excluded_on_not_built_node {
    out.push("全件を作らないノードに cases.excluded がある".to_owned());
  }
  if problems.not_built_not_list {
    out.push("cases.not_built が配列でない".to_owned());
  }
  if problems.invalid_not_built > 0 {
    out.push("cases.not_built に name・reason・alternative・承認記録が揃っていない要素がある".to_owned());
  }
  if problems.not_built_duplicate {
    out.push("cases.not_built のケース名が重複している".to_owned());
  }
  if problems.excluded_not_list {
    out.push("cases.excluded が配列でない".to_owned());
  }
  if problems.unapproved_excluded > 0 {
    out.push("cases.excluded に name・reason・承認記録が揃っていない要素がある".to_owned());
  }
  if problems.excluded_duplicate {
    out.push("cases.excluded のケース名が重複している".to_owned());
  }
  if problems.cross_duplicate {
    out.push("除外と作らないに同じケース名がある".to_owned());
  }
  if problems.negative_counts {
    out.push("cases.total と cases.ported と cases.passing が負である".to_owned());
  }
  if problems.ported_differs_from_passing {
    out.push("cases.ported と cases.passing が一致しない".to_owned());
  }
  if problems.sum_mismatch {
    out.push("cases の件数が合わない（total ≠ passing + 除外 + 作らない）".to_owned());
  }
  if problems.counts_not_integers {
    out.push("cases.total と cases.ported と cases.passing が整数でない".to_owned());
  }
  out
}

fn count_problem_messages(node: &YamlValue) -> Vec<String> {
  let cp = GreenCountProblems::of(node_to_facts(node, 0));
  if cp.is_clean() {
    return Vec::new();
  }
  let mut errors = Vec::new();
  if cp.needs_integers {
    errors.push("a green node needs integer cases.total, cases.ported and cases.passing".to_owned());
    return errors;
  }
  if cp.passing_differs {
    errors.push("a green node needs cases.passing == cases.ported".to_owned());
  }
  if cp.excluded_unapproved {
    errors.push("cases.excluded has an unapproved or duplicate record".to_owned());
  }
  if cp.not_built_unapproved {
    errors.push("cases.not_built has an unapproved or duplicate record".to_owned());
  }
  if cp.sum_mismatch {
    errors.push("a green node needs cases.total == ported + approved excluded + approved not_built".to_owned());
  }
  if cp.below_carried {
    errors.push("cases.ported is below the carried count".to_owned());
  }
  errors
}

fn rust_test_problem_messages(node: &YamlValue, repo_root: &Path, cache: &mut ScanCache) -> Vec<String> {
  if node.get("status").and_then(YamlValue::as_str) != Some("green") {
    return Vec::new();
  }
  let audit = audit_rust_tests(node, repo_root, cache);
  let mut messages: Vec<String> =
    audit.ignored.into_iter().map(|label| format!("#[ignore] の残る数える試験: {label}")).collect();
  messages.extend(audit.not_counted_errors);
  messages
}

/// Evaluate `rollup.is_done(node, repo_root)` using `ledger_domain::domain::is_done` +
/// `conditional_exclusion`.
pub fn is_node_done(node: &YamlValue, repo_root: &Path, cache: &mut ScanCache) -> bool {
  let (ignored_count, not_counted_ok) = if node.get("status").and_then(YamlValue::as_str) == Some("green") {
    let audit = audit_rust_tests(node, repo_root, cache);
    (audit.ignored.len() as u32, audit.not_counted_errors.is_empty())
  } else {
    (0, true)
  };
  let facts = node_to_facts(node, ignored_count);
  domain_is_done(facts) && not_counted_ok && conditional_exclusion_problems(node, repo_root).is_empty()
}

struct CaseCounts {
  ported:             i64,
  excluded:           usize,
  excluded_recorded:  usize,
  not_built:          usize,
  not_built_recorded: usize,
}

fn compute_case_counts(test_nodes: &[&YamlValue]) -> CaseCounts {
  let mut counts = CaseCounts {
    ported:             0,
    excluded:           0,
    excluded_recorded:  0,
    not_built:          0,
    not_built_recorded: 0,
  };
  for &node in test_nodes {
    let Some(cases) = node.get("cases").filter(|v| v.is_map()) else {
      continue;
    };
    if let Some(ported) = cases.get("ported").and_then(YamlValue::as_int) {
      counts.ported += ported;
    }
    let status = node.get("status").and_then(YamlValue::as_str);
    if let Some(excluded) = cases.get("excluded").and_then(YamlValue::as_seq) {
      counts.excluded_recorded += excluded.len();
      if status != Some("not_built") {
        let carried_set: BTreeSet<String> = carried_names(cases).into_iter().collect();
        counts.excluded += excluded
          .iter()
          .filter(|e| {
            is_valid_case_record(e, CaseRecordKind::Excluded)
              && !e
                .get("name")
                .and_then(YamlValue::as_str)
                .filter(|s| !s.trim().is_empty())
                .is_some_and(|s| carried_set.contains(s.trim()))
          })
          .count();
      }
    }
    if let Some(not_built) = cases.get("not_built").and_then(YamlValue::as_seq) {
      counts.not_built_recorded += not_built.len();
      if status == Some("not_built") && RollupProblems::of(node_to_facts(node, 0)).is_empty() {
        counts.not_built += not_built.len();
      } else if status == Some("green") {
        counts.not_built += not_built.iter().filter(|r| is_valid_case_record(r, CaseRecordKind::NotBuilt)).count();
      }
    }
  }
  counts
}

struct Summary {
  n:              usize,
  green:          usize,
  excluded:       usize,
  not_built:      usize,
  pass_rate:      Option<f64>,
  exclusion_rate: Option<f64>,
  not_built_rate: Option<f64>,
  cases:          CaseCounts,
  by_status:      BTreeMap<String, usize>,
  fixtures:       usize,
}

fn summarize(nodes: &[&YamlValue]) -> Summary {
  let test_nodes: Vec<&YamlValue> =
    nodes.iter().copied().filter(|n| n.get("kind").and_then(YamlValue::as_str) == Some("test")).collect();
  let n_total = test_nodes.len();
  let green = test_nodes.iter().filter(|n| n.get("status").and_then(YamlValue::as_str) == Some("green")).count();
  let excluded =
    test_nodes.iter().filter(|n| n.get("status").and_then(YamlValue::as_str) == Some("do_not_port")).count();
  let not_built =
    test_nodes.iter().filter(|n| n.get("status").and_then(YamlValue::as_str) == Some("not_built")).count();
  let denom = n_total.saturating_sub(excluded).saturating_sub(not_built);
  let mut by_status = BTreeMap::new();
  for &n in &test_nodes {
    let key = n.get("status").and_then(YamlValue::as_str).unwrap_or("None").to_owned();
    *by_status.entry(key).or_insert(0) += 1;
  }
  Summary {
    n: n_total,
    green,
    excluded,
    not_built,
    pass_rate: (denom > 0).then_some(green as f64 / denom as f64),
    exclusion_rate: (n_total > 0).then_some(excluded as f64 / n_total as f64),
    not_built_rate: (n_total > 0).then_some(not_built as f64 / n_total as f64),
    cases: compute_case_counts(&test_nodes),
    by_status,
    fixtures: nodes.len().saturating_sub(n_total),
  }
}

fn fmt_rate(rate: Option<f64>) -> String {
  match rate {
    | Some(v) => format!("{:.1}%", v * 100.0),
    | None => "-".to_owned(),
  }
}

fn format_status_counts(map: &BTreeMap<String, usize>) -> String {
  let parts: Vec<String> = map.iter().map(|(k, v)| format!("'{k}': {v}")).collect();
  format!("{{{}}}", parts.join(", "))
}

fn push_line(out: &mut String, line: &str) {
  out.push_str(line);
  out.push('\n');
}

/// Evaluate rollup against a loaded ledger document (optionally for a single `--goal`),
/// returning `(exit_code, formatted_output)`.
pub fn run_rollup_in_memory(
  doc: &YamlValue,
  repo_root: &Path,
  goal_id: Option<&str>,
  cache: &mut ScanCache,
) -> (i32, String) {
  let (nodes, retired_val) = match validate_rollup_ledger(doc) {
    | Ok(validated) => validated,
    | Err(err) => return (1, err),
  };
  let node_refs: Vec<&YamlValue> = nodes.iter().collect();
  let overall = summarize(&node_refs);
  let mut out = String::new();
  push_line(
    &mut out,
    &format!(
      "全体: N={} green={} do_not_port={} not_built={} 合格率={} 除外率={} 作らない率={} (fixture {} 件は分母外)",
      overall.n,
      overall.green,
      overall.excluded,
      overall.not_built,
      fmt_rate(overall.pass_rate),
      fmt_rate(overall.exclusion_rate),
      fmt_rate(overall.not_built_rate),
      overall.fixtures
    ),
  );
  push_line(&mut out, &format!("  status 内訳: {}", format_status_counts(&overall.by_status)));
  push_line(
    &mut out,
    &format!(
      "  ケース: 移植={} 除外={}（記録 {}） 作らない={}（記録 {}）  \
       ※除外・作らないは承認記録の有効な件数、括弧内は台帳に書かれた件数",
      overall.cases.ported,
      overall.cases.excluded,
      overall.cases.excluded_recorded,
      overall.cases.not_built,
      overall.cases.not_built_recorded
    ),
  );

  let mut has_ce_errors = false;
  for node in nodes {
    let nid = node.get("id").and_then(YamlValue::as_str).unwrap_or("");
    let nb_probs = not_built_problem_messages(node);
    if !nb_probs.is_empty() {
      push_line(&mut out, &format!("  作らない区分の記録が不足: {nid}: {}", nb_probs.join("; ")));
    }
    let ce_probs = conditional_exclusion_problems(node, repo_root);
    if !ce_probs.is_empty() {
      has_ce_errors = true;
      push_line(&mut out, &format!("  条件付き除外の記録が不正または未充足: {nid}: {}", ce_probs.join("; ")));
    }
  }

  let known_tags = known_baseline_tags(repo_root);
  let lineage = lineage_problems(nodes, retired_val, &known_tags);
  let retired_count = retired_val.and_then(YamlValue::as_seq).map_or(0, |s| s.len());
  push_line(&mut out, &format!("  退役: {retired_count} 件（集計の対象外）"));
  for (node_id, probs) in &lineage {
    push_line(&mut out, &format!("  退役・引き継ぎの記録が不足: {node_id}: {}", probs.join("; ")));
  }

  let mut by_module: BTreeMap<&str, Vec<&YamlValue>> = BTreeMap::new();
  for node in nodes {
    let module = node.get("pekko").and_then(|p| p.get("module")).and_then(YamlValue::as_str).unwrap_or("");
    by_module.entry(module).or_default().push(node);
  }
  push_line(&mut out, "モジュール別:");
  for (module, mod_nodes) in by_module {
    let summary = summarize(&mod_nodes);
    if summary.n == 0 {
      continue;
    }
    push_line(
      &mut out,
      &format!(
        "  {module:28} N={:4} green={:4} 合格率={:>6} 除外率={:>6} 作らない率={:>6}",
        summary.n,
        summary.green,
        fmt_rate(summary.pass_rate),
        fmt_rate(summary.exclusion_rate),
        fmt_rate(summary.not_built_rate)
      ),
    );
  }

  let Some(goal) = goal_id else {
    let code = if !lineage.is_empty() || has_ce_errors { 1 } else { 0 };
    return (code, out.trim().to_owned());
  };

  let members: Vec<&YamlValue> =
    nodes.iter().filter(|n| n.get("goal").and_then(YamlValue::as_str) == Some(goal)).collect();
  if members.is_empty() {
    let gone: Vec<&YamlValue> = retired_val
      .and_then(YamlValue::as_seq)
      .unwrap_or(&[])
      .iter()
      .filter(|r| r.is_map() && r.get("goal").and_then(YamlValue::as_str) == Some(goal))
      .collect();
    if !gone.is_empty() {
      for r in gone {
        let rid = r.get("id").and_then(YamlValue::as_str).unwrap_or("None");
        let succ =
          r.get("retired").and_then(|info| info.get("successor")).and_then(YamlValue::as_str).unwrap_or("None");
        push_line(
          &mut out,
          &format!("ゴール {goal}: 属するノード {rid} は退役した（後継 {succ}）。完了の判定はしない"),
        );
      }
      return (1, out.trim().to_owned());
    }
    push_line(&mut out, &format!("ゴール {goal}: 属するノードが無い（未発行か ID の誤り）"));
    return (1, out.trim().to_owned());
  }

  if lineage.keys().any(|k| k == "retired" || k.starts_with("retired[")) {
    push_line(&mut out, &format!("ゴール {goal}: 台帳の retired に不正な記録があるため、完了と判定しない"));
    return (1, out.trim().to_owned());
  }

  let mut tally = GoalTally::start();
  let mut pending = Vec::new();
  let mut member_statuses: BTreeMap<String, usize> = BTreeMap::new();
  for &node in &members {
    let status_key = node.get("status").and_then(YamlValue::as_str).unwrap_or("None").to_owned();
    *member_statuses.entry(status_key).or_insert(0) += 1;
    let nid = node.get("id").and_then(YamlValue::as_str).unwrap_or("");
    let done = is_node_done(node, repo_root, cache);
    let lineage_ok = !lineage.contains_key(nid);
    tally = tally.add(done, lineage_ok);
    if !done || !lineage_ok {
      pending.push(node);
    }
  }
  push_line(
    &mut out,
    &format!("ゴール {goal}: ノード {} 件、status 内訳 {}", members.len(), format_status_counts(&member_statuses)),
  );
  if !tally.is_complete() {
    push_line(&mut out, &format!("  未完了 {} 件:", pending.len()));
    for node in pending {
      let nid = node.get("id").and_then(YamlValue::as_str).unwrap_or("");
      let status = node.get("status").and_then(YamlValue::as_str).unwrap_or("None");
      let nb = not_built_problem_messages(node);
      let mut detail = if nb.is_empty() {
        String::new()
      } else {
        format!("、作らない区分の記録が不足: {}", nb.join("; "))
      };
      let mut extra = rust_test_problem_messages(node, repo_root, cache);
      extra.extend(count_problem_messages(node));
      extra.extend(conditional_exclusion_problems(node, repo_root));
      if !extra.is_empty() {
        detail.push('、');
        detail.push_str(&extra.join("; "));
      }
      push_line(&mut out, &format!("    - {nid} ({status}{detail})"));
    }
    return (1, out.trim().to_owned());
  }
  push_line(&mut out, "  完了: 全ノードが green か do_not_port か not_built");
  (0, out.trim().to_owned())
}
