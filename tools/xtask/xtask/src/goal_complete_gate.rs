// SPDX-License-Identifier: Apache-2.0
//! `xtask goal-complete-gate`: Rust port of `ledger/tools/goal_complete_gate.py` (#2150).

pub(crate) mod approval;
mod conditional_exclusion;
mod domain;
mod lineage;
mod markdown;
mod paths;
mod rollup;
mod rust_tests;
mod yaml;

#[cfg(test)]
#[path = "goal_complete_gate_test.rs"]
mod tests;

use std::{
  collections::BTreeMap,
  env, fs,
  path::{Path, PathBuf},
  process::ExitCode,
};

use serde_json::{json, Value as JsonValue};

use self::{
  markdown::{
    context_directory, goal_id_from_document, goal_path_from_order, table_ids_from_document, task_text_for_goal,
  },
  paths::check_not_counted_doc_refs,
  rollup::{ledger_repo_root, run_rollup_in_memory},
  rust_tests::ScanCache,
  yaml::{load_ledger_doc, YamlValue},
};

const DEFAULT_LEDGER: &str = "ledger/nodes.yaml";
const DEFAULT_GOALS_DIR: &str = "docs/goals";
const FAIL_EXIT: i32 = 2;

fn goal_members_from_doc(doc: &YamlValue) -> Result<BTreeMap<String, Vec<String>>, String> {
  if !doc.is_map() {
    return Err("台帳のトップレベルがマッピングではない".to_owned());
  }
  let mut members_by_goal: BTreeMap<String, Vec<String>> = BTreeMap::new();
  for section in ["nodes", "retired"] {
    let entries = match doc.get(section) {
      | None => continue,
      | Some(YamlValue::Null) if section == "retired" => continue,
      | Some(YamlValue::Seq(items)) => items.as_slice(),
      | Some(_) => return Err(format!("台帳の {section} が配列でない")),
    };
    for (index, entry) in entries.iter().enumerate() {
      if !entry.is_map() {
        return Err(format!("台帳の {section}[{index}] がマッピングでない"));
      }
      let Some(id) = entry.get("id").filter(|v| v.is_text()).and_then(YamlValue::as_str) else {
        return Err(format!("台帳の {section}[{index}].id が空でない文字列でない"));
      };
      if let Some(goal) = entry.get("goal").and_then(YamlValue::as_str) {
        members_by_goal.entry(goal.to_owned()).or_default().push(id.to_owned());
      }
    }
  }
  Ok(members_by_goal)
}

fn ledger_goal_ids(doc: &YamlValue, goal_id: &str) -> Result<Vec<String>, String> {
  Ok(goal_members_from_doc(doc)?.remove(goal_id).unwrap_or_default())
}

fn sorted_goal_docs(goals_dir: &Path) -> Result<Vec<PathBuf>, String> {
  let entries =
    fs::read_dir(goals_dir).map_err(|err| format!("no goal documents under {}: {err}", goals_dir.display()))?;
  let mut docs: Vec<PathBuf> = entries
    .flatten()
    .map(|e| e.path())
    .filter(|path| {
      path.file_name().and_then(|n| n.to_str()).is_some_and(|name| name.ends_with(".md") && !name.ends_with(".ja.md"))
    })
    .collect();
  docs.sort();
  Ok(docs)
}

/// Validate all non-`.ja.md` goal documents and `rust.tests_not_counted.reason` `docs/` refs.
pub fn check_docs(goals_dir: &Path, ledger_path: &Path, repo_root: &Path) -> (usize, Vec<String>) {
  let doc = match load_ledger_doc(ledger_path) {
    | Ok(doc) => doc,
    | Err(err) => return (0, vec![err]),
  };
  let members_by_goal = match goal_members_from_doc(&doc) {
    | Ok(map) => map,
    | Err(err) => return (0, vec![err]),
  };
  let docs = match sorted_goal_docs(goals_dir) {
    | Ok(list) if !list.is_empty() => list,
    | _ => return (0, vec![format!("no goal documents under {}", goals_dir.display())]),
  };
  let mut errors = Vec::new();
  for doc_path in &docs {
    let text = match fs::read_to_string(doc_path) {
      | Ok(t) => t,
      | Err(err) => {
        errors.push(format!("{}: cannot read ({err})", doc_path.display()));
        continue;
      },
    };
    let goal_id = match goal_id_from_document(&text) {
      | Ok(id) => id,
      | Err(err) => {
        errors.push(format!("{}: {err}", doc_path.display()));
        continue;
      },
    };
    let mut doc_ids = match table_ids_from_document(&text) {
      | Ok(ids) => ids,
      | Err(err) => {
        errors.push(format!("{} ({goal_id}): {err}", doc_path.display()));
        continue;
      },
    };
    let mut member_ids = members_by_goal.get(&goal_id).cloned().unwrap_or_default();
    if member_ids.is_empty() {
      errors.push(format!("{} ({goal_id}): no ledger member for goal", doc_path.display()));
      continue;
    }
    doc_ids.sort();
    member_ids.sort();
    if doc_ids != member_ids {
      errors
        .push(format!("{} ({goal_id}): table ids {doc_ids:?} do not match ledger {member_ids:?}", doc_path.display()));
    }
  }
  errors.extend(check_not_counted_doc_refs(&doc, repo_root));
  (docs.len(), errors)
}

fn fail_json(detail: impl Into<String>) -> JsonValue {
  json!({
    "exit_code": FAIL_EXIT,
    "detail": detail.into(),
    "output": ""
  })
}

/// Evaluate TAKT run-context goal completion against a pre-loaded ledger or from disk.
pub fn evaluate(response: Option<&str>) -> JsonValue {
  let Some(response) = response.filter(|s| !s.is_empty()) else {
    return fail_json("TAKT_PREVIOUS_RESPONSE_FILE が未設定");
  };
  if !Path::new(response).exists() {
    return fail_json(format!("応答ファイルが無い: {response}"));
  }
  let Some(context) = context_directory(response) else {
    return fail_json(format!("3階層上が context ディレクトリではない: {response}"));
  };
  let task_text = match task_text_for_goal(&context) {
    | Ok(text) => text,
    | Err(err) => return fail_json(err),
  };
  let goal_path = match goal_path_from_order(&task_text) {
    | Ok(path) => path,
    | Err(err) => return fail_json(err),
  };
  if !Path::new(&goal_path).exists() {
    return fail_json(format!("ゴール文書が無い: {goal_path}"));
  }
  let document = match fs::read_to_string(&goal_path) {
    | Ok(text) => text,
    | Err(err) => return fail_json(format!("ゴール文書を読めない ({goal_path}): {err}")),
  };
  let goal_id = match goal_id_from_document(&document) {
    | Ok(id) => id,
    | Err(err) => return fail_json(err),
  };
  let mut document_ids = match table_ids_from_document(&document) {
    | Ok(ids) => ids,
    | Err(err) => return fail_json(err),
  };
  let ledger_path = Path::new(DEFAULT_LEDGER);
  let doc = match load_ledger_doc(ledger_path) {
    | Ok(doc) => doc,
    | Err(err) => return fail_json(err),
  };
  let mut member_ids = match ledger_goal_ids(&doc, &goal_id) {
    | Ok(ids) => ids,
    | Err(err) => return fail_json(err),
  };
  document_ids.sort();
  member_ids.sort();
  if document_ids != member_ids {
    return fail_json(format!(
      "ゴール {goal_id} の対象ノードが台帳の goal と一致しない: 文書 {document_ids:?} / 台帳 {member_ids:?}"
    ));
  }
  let cwd = env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
  let repo_root = ledger_repo_root(ledger_path, &cwd);
  let mut cache = ScanCache::default();
  let (exit_code, output) = run_rollup_in_memory(&doc, &repo_root, Some(&goal_id), &mut cache);
  json!({
    "exit_code": exit_code,
    "goal": goal_id,
    "output": output
  })
}

struct CliOptions {
  check_docs: bool,
  rollup:     bool,
  goal:       Option<String>,
  goals_dir:  PathBuf,
  ledger:     PathBuf,
  repo_root:  Option<PathBuf>,
  unknown:    Vec<String>,
}

fn parse_cli_args(args: &[String]) -> CliOptions {
  let mut opts = CliOptions {
    check_docs: false,
    rollup:     false,
    goal:       None,
    goals_dir:  PathBuf::from(DEFAULT_GOALS_DIR),
    ledger:     PathBuf::from(DEFAULT_LEDGER),
    repo_root:  None,
    unknown:    Vec::new(),
  };
  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      | "--check-docs" => opts.check_docs = true,
      | "--rollup" => opts.rollup = true,
      | "--goal" if i + 1 < args.len() => {
        opts.goal = Some(args[i + 1].clone());
        i += 1;
      },
      | "--goals-dir" if i + 1 < args.len() => {
        opts.goals_dir = PathBuf::from(&args[i + 1]);
        i += 1;
      },
      | "--ledger" if i + 1 < args.len() => {
        opts.ledger = PathBuf::from(&args[i + 1]);
        i += 1;
      },
      | "--repo-root" if i + 1 < args.len() => {
        opts.repo_root = Some(PathBuf::from(&args[i + 1]));
        i += 1;
      },
      | other => opts.unknown.push(other.to_owned()),
    }
    i += 1;
  }
  opts
}

/// Entry point for `xtask goal-complete-gate`.
pub fn execute(args: &[String]) -> ExitCode {
  let opts = parse_cli_args(args);
  if opts.check_docs {
    if !opts.unknown.is_empty() {
      eprintln!("error: unknown arguments: {}", opts.unknown.join(" "));
      return ExitCode::from(FAIL_EXIT as u8);
    }
    let repo_root = opts.repo_root.unwrap_or_else(|| PathBuf::from("."));
    let (checked, errors) = check_docs(&opts.goals_dir, &opts.ledger, &repo_root);
    if !errors.is_empty() {
      for item in errors {
        eprintln!("error: {item}");
      }
      return ExitCode::FAILURE;
    }
    println!("goal docs: checked {checked} file(s), 0 error(s)");
    return ExitCode::SUCCESS;
  }
  if opts.rollup {
    if !opts.unknown.is_empty() {
      eprintln!("error: unknown arguments: {}", opts.unknown.join(" "));
      return ExitCode::from(FAIL_EXIT as u8);
    }
    let doc = match load_ledger_doc(&opts.ledger) {
      | Ok(doc) => doc,
      | Err(err) => {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
      },
    };
    let cwd = env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let repo_root = opts.repo_root.unwrap_or_else(|| ledger_repo_root(&opts.ledger, &cwd));
    let mut cache = ScanCache::default();
    let (code, output) = run_rollup_in_memory(&doc, &repo_root, opts.goal.as_deref(), &mut cache);
    println!("{output}");
    return if code == 0 { ExitCode::SUCCESS } else { ExitCode::FAILURE };
  }

  let response = env::var("TAKT_PREVIOUS_RESPONSE_FILE").ok();
  let result = evaluate(response.as_deref());
  println!("{result}");
  ExitCode::SUCCESS
}
