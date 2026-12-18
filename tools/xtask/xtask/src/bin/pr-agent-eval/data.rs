// SPDX-License-Identifier: Apache-2.0
//! The frozen inputs: manifest, labels and arm definitions, parsed once at the boundary.
use std::{collections::BTreeMap, fs, path::Path};

use pr_agent_eval_domain::LineRange;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Result;

/// Set by the runner on every arm, after the arm's own settings, so no arm is primed by an
/// earlier review and nothing is posted.
pub const ISOLATION: [(&str, &str); 3] = [
  ("CONFIG__PUBLISH_OUTPUT", "false"),
  ("PR_REVIEWER__PERSISTENT_FINDING_STATE", "false"),
  ("PR_REVIEWER__MAX_PREVIOUS_FINDINGS_CHARS", "0"),
];
/// Supplied by the runner environment only. Their values are scrubbed from stored output.
pub const RUNNER_SECRETS: [&str; 7] = [
  "OPENAI__API_BASE",
  "OPENAI__KEY",
  "OPENAI__API_KEY",
  "CONFIG__MODEL",
  "GITHUB__USER_TOKEN",
  "GITHUB_TOKEN",
  "GH_TOKEN",
];

#[derive(Deserialize)]
pub struct Manifest {
  pub repository: String,
  pub commands:   Vec<String>,
  pub runs:       u32,
  pub tier1:      Vec<Entry>,
  pub tier2:      Vec<Entry>,
}

#[derive(Deserialize)]
pub struct Entry {
  pub pr:            u32,
  pub commit:        String,
  #[serde(default)]
  pub control:       bool,
  #[serde(default)]
  pub label_commits: Vec<String>,
  /// Defects another reviewer found at this commit, to measure recall.
  #[serde(default)]
  pub recall:        Vec<Target>,
}

#[derive(Deserialize)]
pub struct Target {
  pub path:   String,
  pub lines:  [u32; 2],
  pub defect: String,
}

impl Entry {
  pub fn labelled_at(&self, commit: &str) -> bool {
    self.commit == commit || self.label_commits.iter().any(|c| c == commit)
  }
}

impl Manifest {
  /// Every frozen pull request with its stable identifier, Tier 1 first.
  pub fn entries(&self) -> impl Iterator<Item = (String, &Entry)> {
    let t1 = self.tier1.iter().map(|e| (format!("t1-{}", e.pr), e));
    t1.chain(self.tier2.iter().map(|e| (format!("t2-{}", e.pr), e)))
  }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Label {
  pub id:         String,
  pub pr:         u32,
  pub commit:     String,
  pub command:    String,
  pub path:       String,
  pub lines:      [u32; 2],
  pub header:     String,
  pub text:       String,
  pub self_score: Option<u32>,
  pub class:      Class,
  pub evidence:   String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Class {
  TpUnique,
  TpOverlap,
  FpFactual,
  FpRepoConvention,
  LowValueNit,
  Ambiguous,
}

impl Class {
  pub fn valid(self) -> bool {
    matches!(self, Self::TpUnique | Self::TpOverlap)
  }

  pub fn false_finding(self) -> bool {
    matches!(self, Self::FpFactual | Self::FpRepoConvention)
  }
}

/// One finding parsed from PR-Agent output, or a label's own finding.
#[derive(Clone, Deserialize, Serialize)]
pub struct Row {
  pub entry:      String,
  pub pr:         u32,
  pub command:    String,
  pub path:       String,
  pub lines:      [u32; 2],
  pub header:     String,
  pub text:       String,
  pub self_score: Option<u32>,
}

pub fn range(lines: [u32; 2]) -> LineRange {
  LineRange { first: lines[0], last: lines[1] }
}

#[derive(Deserialize)]
struct LabelFile {
  labels: Vec<Label>,
}

#[derive(Clone, Deserialize)]
pub struct Arm {
  pub extends:   Option<String>,
  #[serde(default)]
  pub env:       BTreeMap<String, String>,
  pub model_env: Option<String>,
}

#[derive(Deserialize)]
struct ArmFile {
  arms: BTreeMap<String, Arm>,
}

pub fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T> {
  let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
  serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()).into())
}

pub fn manifest(data: &Path) -> Result<Manifest> {
  read_json(&data.join("manifest.json"))
}

pub fn labels(data: &Path) -> Result<Vec<Label>> {
  Ok(read_json::<LabelFile>(&data.join("labels.json"))?.labels)
}

/// The environment of one arm: its ancestors' settings first. `best` names the arm M1 builds on.
/// Isolation keys and runner secrets cannot be set by an arm.
pub fn arm_env(data: &Path, name: &str, best: Option<&str>) -> Result<(BTreeMap<String, String>, Option<String>)> {
  let arms = read_json::<ArmFile>(&data.join("arms.json"))?.arms;
  let mut chain = Vec::new();
  let mut next = Some(name.to_owned());
  while let Some(current) = next {
    let arm = arms.get(&current).ok_or_else(|| format!("unknown arm {current}"))?;
    if chain.len() > arms.len() {
      return Err("arm inheritance cycle".into());
    }
    next = match (&arm.extends, &arm.model_env) {
      | (None, Some(_)) => Some(best.ok_or("this arm needs --best <arm>")?.to_owned()),
      | (parent, _) => parent.clone(),
    };
    chain.push(arm.clone());
  }
  let model_env = chain.first().and_then(|arm| arm.model_env.clone());
  let mut env = BTreeMap::new();
  for arm in chain.iter().rev() {
    for (key, value) in &arm.env {
      if ISOLATION.iter().any(|(k, _)| k == key) || RUNNER_SECRETS.contains(&key.as_str()) && key != "OPENAI__KEY" {
        return Err(format!("arm may not set {key}").into());
      }
      env.insert(key.clone(), value.clone());
    }
  }
  Ok((env, model_env))
}

/// Parses one stored PR-Agent output (`--json-output`) into finding rows.
pub fn parse(entry: &str, pr: u32, command: &str, output: &Value) -> Vec<Row> {
  let (items, path, first, last, header, text, score) = match command {
    | "review" => (
      &output["review"]["key_issues_to_review"],
      "relevant_file",
      "start_line",
      "end_line",
      "issue_header",
      "issue_content",
      "",
    ),
    | _ => (
      &output["code_suggestions"],
      "relevant_file",
      "relevant_lines_start",
      "relevant_lines_end",
      "one_sentence_summary",
      "suggestion_content",
      "score",
    ),
  };
  let items = items.as_array().map(Vec::as_slice).unwrap_or_default();
  items
    .iter()
    .map(|item| {
      let first = number(&item[first]).unwrap_or(0);
      Row {
        entry: entry.to_owned(),
        pr,
        command: command.to_owned(),
        path: text_of(&item[path]),
        lines: [first, number(&item[last]).unwrap_or(first)],
        header: text_of(&item[header]),
        text: text_of(&item[text]),
        self_score: number(&item[score]),
      }
    })
    .collect()
}

fn number(value: &Value) -> Option<u32> {
  match value {
    | Value::Number(n) => n.as_u64().and_then(|n| u32::try_from(n).ok()),
    | Value::String(s) => s.trim().parse().ok(),
    | _ => None,
  }
}

fn text_of(value: &Value) -> String {
  value.as_str().unwrap_or_default().trim().to_owned()
}
