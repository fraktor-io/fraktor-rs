// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, VecDeque},
  fs,
  path::PathBuf,
};

use issue_labeler_domain::{IssueInput, IssueSnapshot, LabelRule};

use super::{parse_labeler_config, sync_open_issues, sync_single_issue, GitHubIssueClient};

struct FakeClient {
  pages: Vec<Vec<IssueSnapshot>>,
  live: BTreeMap<u64, VecDeque<IssueSnapshot>>,
  writes: Vec<(u64, Vec<String>)>,
}

impl FakeClient {
  fn new() -> Self {
    Self { pages: Vec::new(), live: BTreeMap::new(), writes: Vec::new() }
  }

  fn push_live(&mut self, snapshot: IssueSnapshot) {
    self.live.entry(snapshot.number).or_default().push_back(snapshot);
  }
}

impl GitHubIssueClient for FakeClient {
  fn list_open_issues_page(&mut self, page: u32, _per_page: u32) -> Result<Vec<IssueSnapshot>, String> {
    Ok(self.pages.get((page - 1) as usize).cloned().unwrap_or_default())
  }

  fn get_issue(&mut self, number: u64) -> Result<IssueSnapshot, String> {
    let queue = self.live.get_mut(&number).ok_or_else(|| format!("missing issue #{number}"))?;
    if queue.len() > 1 {
      Ok(queue.pop_front().expect("queue non-empty"))
    } else {
      Ok(queue.front().cloned().expect("queue non-empty"))
    }
  }

  fn add_labels(&mut self, number: u64, labels: &[String]) -> Result<(), String> {
    self.writes.push((number, labels.to_vec()));
    if let Some(queue) = self.live.get_mut(&number) {
      for snap in queue.iter_mut() {
        for label in labels {
          if !snap.existing_labels.iter().any(|e| e.eq_ignore_ascii_case(label)) {
            snap.existing_labels.push(label.clone());
          }
        }
      }
    }
    Ok(())
  }
}

fn load_repo_rules() -> Vec<LabelRule> {
  let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let text = fs::read_to_string(root.join(".github/labeler.yml")).expect("read .github/labeler.yml");
  parse_labeler_config(&text).expect("parse .github/labeler.yml")
}

fn make_issue(number: u64, title: &str, body: &str, existing: &[&str]) -> IssueSnapshot {
  IssueSnapshot {
    number,
    is_open: true,
    is_pull_request: false,
    input: IssueInput { title: title.to_string(), body: body.to_string(), issue_type: None },
    existing_labels: existing.iter().map(|s| (*s).to_string()).collect(),
  }
}

#[test]
fn parses_real_labeler_config_and_rejects_v4_shape() {
  let rules = load_repo_rules();
  assert_eq!(rules.len(), 10);
  let v4 = r#"{"area:stream": ["crates/fraktor-stream*/**"]}"#;
  assert!(parse_labeler_config(v4).is_err());
}

#[test]
fn single_issue_edit_repeated_events_and_recheck_before_write() {
  let rules = load_repo_rules();
  let mut client = FakeClient::new();
  client.push_live(make_issue(10, "Investigate", "See `scripts/check_workflows.py`", &["points:2"]));
  assert_eq!(sync_single_issue(&mut client, &rules, 10).unwrap(), vec!["ci"]);
  // Repeated event does not write again.
  assert_eq!(sync_single_issue(&mut client, &rules, 10).unwrap(), Vec::<String>::new());
  assert_eq!(client.writes, vec![(10, vec!["ci".to_string()])]);

  // Edit adds a second path: only the newly missing label is written, preserving existing labels.
  client.live.clear();
  client.push_live(make_issue(
    10,
    "Investigate",
    "See `scripts/check_workflows.py` and `docs/guides/coding-rules.md`",
    &["ci", "points:2"],
  ));
  assert_eq!(sync_single_issue(&mut client, &rules, 10).unwrap(), vec!["documentation"]);

  // Concurrent close before recheck prevents writing.
  client.live.clear();
  client.writes.clear();
  client.push_live(make_issue(11, "ci(labeler): fix", "", &[]));
  client.push_live(IssueSnapshot { is_open: false, ..make_issue(11, "ci(labeler): fix", "", &[]) });
  assert_eq!(sync_single_issue(&mut client, &rules, 11).unwrap(), Vec::<String>::new());
  assert!(client.writes.is_empty());

  // Concurrent manual labeling before recheck prevents duplicate write.
  client.live.clear();
  client.push_live(make_issue(12, "ci(labeler): fix", "", &[]));
  client.push_live(make_issue(12, "ci(labeler): fix", "", &["ci"]));
  assert_eq!(sync_single_issue(&mut client, &rules, 12).unwrap(), Vec::<String>::new());
  assert!(client.writes.is_empty());

  // Existing `enhancement` label suppresses inferred `bug` from a `fix(...)` title.
  client.live.clear();
  client.push_live(make_issue(13, "fix(xtask): harden checker against theoretical edge cases", "", &["enhancement"]));
  assert_eq!(sync_single_issue(&mut client, &rules, 13).unwrap(), vec!["ci"]);
  assert_eq!(client.writes, vec![(13, vec!["ci".to_string()])]);

  // Concurrent triage adding `enhancement` before recheck suppresses `bug`.
  client.live.clear();
  client.writes.clear();
  client.push_live(make_issue(14, "fix(xtask): harden checker against theoretical edge cases", "", &[]));
  client.push_live(make_issue(14, "fix(xtask): harden checker against theoretical edge cases", "", &["enhancement"]));
  assert_eq!(sync_single_issue(&mut client, &rules, 14).unwrap(), vec!["ci"]);
  assert_eq!(client.writes, vec![(14, vec!["ci".to_string()])]);
}

#[test]
fn hourly_reconciliation_paginates_over_100_items_and_excludes_prs() {
  let rules = load_repo_rules();
  let mut client = FakeClient::new();

  let mut page1 = Vec::new();
  for num in 1..=100u64 {
    let mut item = make_issue(num, "Unrelated title", "Ambiguous text", &[]);
    if num == 50 {
      // PR item matching a path must be excluded.
      item.is_pull_request = true;
      item.input.body = "See `crates/fraktor-remote/src/lib.rs`".to_string();
    }
    if num == 75 {
      item.input.body = "See `crates/fraktor-actor-typed/src/lib.rs`".to_string();
      client.push_live(item.clone());
    }
    page1.push(item);
  }
  let mut page2 = Vec::new();
  let item_101 = make_issue(101, "feat(stream): add stage", "See `crates/fraktor-stream/src/lib.rs`", &["points:3"]);
  client.push_live(item_101.clone());
  page2.push(item_101);

  client.pages = vec![page1, page2];
  let applied = sync_open_issues(&mut client, &rules).unwrap();
  assert_eq!(
    applied,
    vec![(75, vec!["area:actor-typed".to_string()]), (101, vec!["area:stream".to_string(), "enhancement".to_string()]),]
  );
  assert_eq!(client.writes.len(), 2);
}
