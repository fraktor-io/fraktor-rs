// SPDX-License-Identifier: Apache-2.0
//! Runtime merge-line models, ordering, decision assembly, overlap detection, and Markdown summary.
use std::collections::{BTreeMap, BTreeSet};

use merge_line_domain::{
  decide_pull, evaluate_review_gate, is_green, is_ready, is_skipped, CheckRollup, MergeStateStatus, MergeableState,
  Mode, PullFacts, ReviewGateVerdict, ReviewStatus, SnapshotEvidence, Stage, REVIEW_CAP_SECS, UPDATE_LIMIT,
};

use super::time::parse_rfc3339_secs;

pub(crate) const HOLD_LABEL: &str = "merge-hold";
pub(crate) const EJECTED_LABEL: &str = "queue:ejected";
pub(crate) const BUG_LABEL: &str = "bug";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReviewGate {
  pub(crate) wait: String,
  pub(crate) override_reason: String,
}

impl ReviewGate {
  pub(crate) fn evaluate(
    since: &str,
    now_secs: i64,
    coderabbit: ReviewStatus,
    bugbot_running: bool,
  ) -> Result<Self, String> {
    let since_secs = parse_rfc3339_secs(since)?;
    let elapsed_secs = u64::try_from(now_secs.saturating_sub(since_secs)).unwrap_or(0);
    let verdict = evaluate_review_gate(elapsed_secs, coderabbit, bugbot_running);
    Ok(Self::from_verdict(since, verdict))
  }

  pub(crate) fn from_verdict(since: &str, verdict: ReviewGateVerdict) -> Self {
    match verdict {
      | ReviewGateVerdict::Ready => Self::default(),
      | ReviewGateVerdict::Wait { coderabbit, bugbot } => {
        let detail = review_detail(since, coderabbit, bugbot);
        Self { wait: format!("waiting for {detail}"), override_reason: String::new() }
      },
      | ReviewGateVerdict::Override { coderabbit, bugbot } => {
        let detail = review_detail(since, coderabbit, bugbot);
        let minutes = REVIEW_CAP_SECS / 60;
        Self { wait: String::new(), override_reason: format!("{minutes}-minute limit reached for {detail}") }
      },
    }
  }
}

fn review_detail(since: &str, coderabbit: bool, bugbot: bool) -> String {
  let mut waiting = Vec::new();
  if coderabbit {
    waiting.push("CodeRabbit");
  }
  if bugbot {
    waiting.push("Cursor Bugbot");
  }
  format!("{} on this head (since {since})", waiting.join(" and "))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Pull {
  pub(crate) number: u64,
  pub(crate) head: String,
  pub(crate) created_at: String,
  pub(crate) bug: bool,
  pub(crate) lines: u64,
  pub(crate) hold: bool,
  pub(crate) checks: CheckRollup,
  pub(crate) unresolved: u32,
  pub(crate) current: bool,
  pub(crate) mergeable_raw: String,
  pub(crate) mergeable: MergeableState,
  pub(crate) merge_state_raw: String,
  pub(crate) merge_state: MergeStateStatus,
  pub(crate) auto_merge: bool,
  pub(crate) armed_at: String,
  pub(crate) in_queue: bool,
  pub(crate) ejection: Option<String>,
  pub(crate) ejected_label: bool,
  pub(crate) conflict_noted: bool,
  pub(crate) review: ReviewGate,
  pub(crate) evidence: SnapshotEvidence,
}

impl Pull {
  pub(crate) fn to_facts(&self, stage: Stage, any_in_queue: bool) -> PullFacts {
    PullFacts {
      stage,
      checks: self.checks,
      unresolved_threads: self.unresolved,
      mergeable: self.mergeable,
      merge_state: self.merge_state,
      hold_label: self.hold,
      contains_main: self.current,
      auto_merge: self.auto_merge,
      in_queue: self.in_queue,
      any_in_queue,
      ejected_head: self.ejection.is_some(),
      ejected_label: self.ejected_label,
      conflict_noted: self.conflict_noted,
      review_waiting: !self.review.wait.is_empty(),
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ActionKind {
  Arm,
  UpdateBranch,
  LabelEjected,
  UnlabelEjected,
  CommentConflict,
}

impl ActionKind {
  pub(crate) const fn as_str(self) -> &'static str {
    match self {
      | Self::Arm => "arm",
      | Self::UpdateBranch => "update_branch",
      | Self::LabelEjected => "label_ejected",
      | Self::UnlabelEjected => "unlabel_ejected",
      | Self::CommentConflict => "comment_conflict",
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Action {
  pub(crate) kind: ActionKind,
  pub(crate) pr: u64,
  pub(crate) head: String,
  pub(crate) reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Decision {
  pub(crate) order: Vec<u64>,
  pub(crate) actions: Vec<Action>,
  pub(crate) waits: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Line {
  pub(crate) pulls: Vec<Pull>,
  pub(crate) node_ids: BTreeMap<u64, String>,
  pub(crate) queued_outside: Vec<u64>,
  /// PRs that could not be read completely, with the reason. No action may name one of them.
  pub(crate) unread: BTreeMap<u64, String>,
}

impl Line {
  /// One line per unread PR for the summary, the report, and the error that ends the run.
  pub(crate) fn unread_notes(&self) -> Vec<String> {
    self.unread.iter().map(|(n, reason)| format!("#{n} left out, could not be read: {reason}")).collect()
  }
}

pub(crate) fn parse_mergeable(raw: &str) -> MergeableState {
  match raw {
    | "MERGEABLE" => MergeableState::Mergeable,
    | "CONFLICTING" => MergeableState::Conflicting,
    | _ => MergeableState::Unknown,
  }
}

pub(crate) fn parse_merge_state(raw: &str) -> MergeStateStatus {
  match raw {
    | "CLEAN" => MergeStateStatus::Clean,
    | "UNSTABLE" => MergeStateStatus::Unstable,
    | "HAS_HOOKS" => MergeStateStatus::HasHooks,
    | "BLOCKED" => MergeStateStatus::Blocked,
    | "DIRTY" => MergeStateStatus::Dirty,
    | "BEHIND" => MergeStateStatus::Behind,
    | _ => MergeStateStatus::Unknown,
  }
}

pub(crate) const fn checks_str(checks: CheckRollup) -> &'static str {
  match checks {
    | CheckRollup::Success => "success",
    | CheckRollup::Pending => "pending",
    | CheckRollup::Failure => "failure",
  }
}

pub(crate) fn line_order(pulls: &[Pull]) -> Vec<Pull> {
  let mut ordered = pulls.to_vec();
  ordered.sort_by(|a, b| {
    (!a.bug)
      .cmp(&(!b.bug))
      .then_with(|| b.lines.cmp(&a.lines))
      .then_with(|| a.created_at.cmp(&b.created_at))
      .then_with(|| a.number.cmp(&b.number))
  });
  ordered
}

pub(crate) fn owner_must_act_reason(p: &Pull) -> Option<String> {
  if p.checks == CheckRollup::Failure {
    return Some("a required check failed".into());
  }
  if p.unresolved > 0 {
    return Some(format!("{} unresolved review thread(s)", p.unresolved));
  }
  if p.mergeable == MergeableState::Conflicting {
    return Some("conflicts with main".into());
  }
  if p.hold {
    return Some(format!("carries the `{HOLD_LABEL}` label"));
  }
  None
}

pub(crate) fn ejected_reason(p: &Pull, stage: Stage) -> Option<String> {
  let ejection = p.ejection.as_ref().filter(|_| stage == Stage::Parallel)?;
  Some(format!("{ejection}; waits for a new push"))
}

fn skip_reason(p: &Pull, stage: Stage) -> Option<String> {
  owner_must_act_reason(p).or_else(|| ejected_reason(p, stage))
}

/// PR numbers whose `contains_main` status must be checked via GitHub compare API.
pub(crate) fn base_candidates(pulls: &[Pull], queued_outside: &[u64], stage: Stage) -> Vec<u64> {
  let order = line_order(pulls);
  if stage == Stage::Parallel || order.iter().any(|p| p.in_queue) || !queued_outside.is_empty() {
    return Vec::new();
  }
  order
    .into_iter()
    .filter(|p| is_green(stage, p.checks, p.unresolved, p.mergeable, p.hold, p.ejection.is_some(), p.in_queue))
    .map(|p| p.number)
    .collect()
}

/// Pure line-level decision assembling actions and wait explanations via `merge_line_domain`.
pub(crate) fn decide(pulls: &[Pull], queued_outside: &[u64], stage: Stage) -> Decision {
  let order = line_order(pulls);
  let numbers: Vec<u64> = order.iter().map(|p| p.number).collect();
  let mut queued: Vec<u64> = order.iter().filter(|p| p.in_queue).map(|p| p.number).collect();
  let mut outside_sorted = queued_outside.to_vec();
  outside_sorted.sort_unstable();
  queued.extend(outside_sorted);
  let any_in_queue = !queued.is_empty();

  if stage == Stage::Serial && any_in_queue {
    let list = queued.iter().map(|n| format!("#{n}")).collect::<Vec<_>>().join(", ");
    return Decision {
      order: numbers,
      actions: Vec::new(),
      waits: vec![format!("merge queue holds {list}: nothing moves")],
    };
  }

  let mut waits = Vec::new();
  for p in &order {
    if p.in_queue {
      waits.push(format!("#{} is in the merge queue", p.number));
    }
  }
  for p in &order {
    if let Some(reason) = skip_reason(p, stage) {
      waits.push(format!("#{} skipped: {reason}", p.number));
    }
  }
  for p in &order {
    let skipped = is_skipped(stage, p.checks, p.unresolved, p.mergeable, p.hold, p.ejection.is_some());
    if !skipped && p.checks != CheckRollup::Success {
      waits.push(format!("#{} skipped: required checks are {}", p.number, checks_str(p.checks)));
    }
  }

  let green: Vec<&Pull> = order
    .iter()
    .filter(|p| is_green(stage, p.checks, p.unresolved, p.mergeable, p.hold, p.ejection.is_some(), p.in_queue))
    .collect();

  let mut ready: Vec<&Pull> = Vec::new();
  for p in &green {
    if !is_ready(stage, p.current, p.mergeable, p.merge_state) {
      continue;
    }
    if !p.review.wait.is_empty() && !p.auto_merge {
      waits.push(format!("#{} skipped: {}", p.number, p.review.wait));
    } else {
      ready.push(p);
    }
  }
  if stage == Stage::Serial {
    ready.truncate(1);
  }

  let mut actions = Vec::new();
  for p in &ready {
    let pd = decide_pull(p.evidence, p.to_facts(stage, any_in_queue));
    if p.auto_merge {
      let since = if p.armed_at.is_empty() { "unknown" } else { &p.armed_at };
      waits.push(format!("#{} already carries auto-merge (since {since})", p.number));
    } else if pd.should_arm {
      actions.push(Action {
        kind: ActionKind::Arm,
        pr: p.number,
        head: p.head.clone(),
        reason: p.review.override_reason.clone(),
      });
    }
  }

  for p in &green {
    if (p.current || stage == Stage::Parallel) && !is_ready(stage, p.current, p.mergeable, p.merge_state) {
      waits.push(format!("#{} waits: GitHub reports it {}/{}", p.number, p.mergeable_raw, p.merge_state_raw));
    }
  }

  if stage == Stage::Serial {
    let mut updated = 0usize;
    for p in &green {
      if updated >= UPDATE_LIMIT {
        break;
      }
      let pd = decide_pull(p.evidence, p.to_facts(stage, any_in_queue));
      if pd.should_update_branch {
        actions.push(Action {
          kind: ActionKind::UpdateBranch,
          pr: p.number,
          head: p.head.clone(),
          reason: String::new(),
        });
        updated += 1;
      }
    }
  } else {
    for p in &order {
      if decide_pull(p.evidence, p.to_facts(stage, any_in_queue)).should_label_ejected {
        actions.push(Action {
          kind: ActionKind::LabelEjected,
          pr: p.number,
          head: p.head.clone(),
          reason: String::new(),
        });
      }
    }
    for p in &order {
      if decide_pull(p.evidence, p.to_facts(stage, any_in_queue)).should_unlabel_ejected {
        actions.push(Action {
          kind: ActionKind::UnlabelEjected,
          pr: p.number,
          head: p.head.clone(),
          reason: String::new(),
        });
      }
    }
    for p in &order {
      if decide_pull(p.evidence, p.to_facts(stage, any_in_queue)).should_comment_conflict {
        actions.push(Action {
          kind: ActionKind::CommentConflict,
          pr: p.number,
          head: p.head.clone(),
          reason: String::new(),
        });
      }
    }
  }

  Decision { order: numbers, actions, waits }
}

/// Each pair of PRs (lower number first) that touch a common path, with the sorted shared paths.
pub(crate) fn overlaps(files: &BTreeMap<u64, Vec<String>>) -> Vec<(u64, u64, Vec<String>)> {
  let sets: Vec<(u64, BTreeSet<&str>)> =
    files.iter().map(|(&n, paths)| (n, paths.iter().map(String::as_str).collect())).collect();
  let mut result = Vec::new();
  for (i, (a, set_a)) in sets.iter().enumerate() {
    for (b, set_b) in &sets[i + 1..] {
      let shared: Vec<String> = set_a.intersection(set_b).map(|s| (*s).to_owned()).collect();
      if !shared.is_empty() {
        result.push((*a, *b, shared));
      }
    }
  }
  result
}

pub(crate) fn conflict_comment(head: &str) -> String {
  format!(
    "The merge line skips this PR because it conflicts with `main`. Merge `main` into it or rebase it; the merge \
     line arms it once it is green and mergeable again.\n\n<!-- merge-line:conflict {head} -->"
  )
}

fn short_head(head: &str) -> &str {
  let end = head.len().min(8);
  &head[..end]
}

fn yes(flag: bool) -> &'static str {
  if flag {
    "yes"
  } else {
    ""
  }
}

/// Renders the job summary Markdown table, actions, waits, and overlapping armed files.
pub(crate) fn summary(
  mode: Mode,
  stage: Stage,
  now: &str,
  pulls: &[Pull],
  decision: &Decision,
  shared: &[(u64, u64, Vec<String>)],
) -> String {
  let by_number: BTreeMap<u64, &Pull> = pulls.iter().map(|p| (p.number, p)).collect();
  let mode_str = match mode {
    | Mode::Shadow => "shadow",
    | Mode::Act => "act",
  };
  let stage_num = match stage {
    | Stage::Serial => 1,
    | Stage::Parallel => 2,
  };
  let mut rows = vec![
    format!("## Merge line ({mode_str}, stage {stage_num}, {now})"),
    String::new(),
    "| # | PR | head | bug | lines | checks | contains main | unresolved | auto-merge since | in queue |".into(),
    "|---|---|---|---|---|---|---|---|---|---|".into(),
  ];
  for (idx, n) in decision.order.iter().enumerate() {
    let p = by_number[n];
    let armed = if p.auto_merge { p.armed_at.as_str() } else { "" };
    let cells = [
      (idx + 1).to_string(),
      format!("#{n}"),
      format!("`{}`", short_head(&p.head)),
      yes(p.bug).into(),
      p.lines.to_string(),
      checks_str(p.checks).into(),
      yes(p.current).into(),
      p.unresolved.to_string(),
      armed.into(),
      yes(p.in_queue).into(),
    ];
    rows.push(format!("| {} |", cells.join(" | ")));
  }
  let verb = if mode == Mode::Act { "Applied" } else { "Would apply" };
  rows.push(String::new());
  rows.push(format!("### {verb} at {now}"));
  rows.push(String::new());
  for action in &decision.actions {
    let reason = if action.reason.is_empty() { String::new() } else { format!(" ({})", action.reason) };
    rows.push(format!("- {} #{} at `{}`{reason}", action.kind.as_str(), action.pr, short_head(&action.head)));
  }
  rows.push(String::new());
  rows.push("### Waiting".into());
  rows.push(String::new());
  for wait in &decision.waits {
    rows.push(format!("- {wait}"));
  }
  rows.push(String::new());
  rows.push("### Armed PRs touching the same files".into());
  rows.push(String::new());
  if shared.is_empty() {
    rows.push("- none".into());
  } else {
    for (a, b, paths) in shared {
      let joined = paths.iter().map(|path| format!("`{path}`")).collect::<Vec<_>>().join(", ");
      rows.push(format!("- #{a} and #{b}: {joined}"));
    }
  }
  format!("{}\n", rows.join("\n"))
}
