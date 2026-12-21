// SPDX-License-Identifier: Apache-2.0
// Replays tools/xtask/specs/pr_readiness_merge_group.qnt through the `pr-readiness merge-group`
// binary. Each action is one merge group run; the state is what the run published on the group
// head and how it exited.
use std::{
  cell::RefCell,
  collections::BTreeMap,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
  },
  thread,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::{json, Value};

use crate::{block, graph, pr, sha, Run};

const SPEC: &str = "../specs/pr_readiness_merge_group.qnt";
const ACTIONS: [&str; 9] = [
  "invalidEvent",
  "unreadableEvidence",
  "clearQueued",
  "unknownMergeableQueued",
  "unknownMergeableBlockedQueued",
  "settledQueued",
  "blockedQueued",
  "pendingQueued",
  "errorQueued",
];
const REFRESH_ACTIONS: [&str; 4] = [
  "reviewOpenedAfterPublish",
  "conflictAfterPublish",
  "incompleteEvidenceAfterPublish",
  "unknownMergeableAfterPublish",
];
const CLEAR: &str = "refs/heads/gh-readonly-queue/main/pr-1-";
const UNREADABLE: &str = "Readiness unavailable: PR evidence could not be read";
const STILL_PENDING: &str = "Readiness unavailable: still pending after";

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
  outcome:       String,
  status:        String,
  exit_ok:       bool,
  posted:        bool,
  event_valid:   bool,
  evidence_read: bool,
  verdict:       String,
  reads:         u64,
  read_step:     String,
}

impl Wire {
  fn idle() -> Self {
    Self {
      outcome:       "none".into(),
      status:        "none".into(),
      exit_ok:       true,
      posted:        false,
      event_valid:   false,
      evidence_read: false,
      verdict:       "none".into(),
      reads:         0,
      read_step:     "none".into(),
    }
  }
}

/// The queued PR as each read sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Queued {
  Clear,
  /// Stale `pullRequest.mergeable == UNKNOWN` on a synthesized `merge_group` commit (#2085).
  UnknownMergeable,
  /// Stale `pullRequest.mergeable == UNKNOWN` with an unresolved review thread (#2085).
  UnknownMergeableBlocked,
  Blocked,
  /// Transient incomplete evidence (base OID mismatch) on the first read only.
  PendingOnce,
  /// Transient incomplete evidence (base OID mismatch) on every read.
  PendingThroughout,
  /// Mergeability is a value the readiness verdict treats as an error.
  Broken,
}

/// How the queued PR changed before a later `pr-readiness reconcile` refresh (#1811, #2085).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refresh {
  ReviewOpened,
  Conflict,
  IncompleteEvidence,
  UnknownMergeable,
  Cleared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  /// An invalid event writes a status instead of publishing nothing.
  RefuseWrites,
  /// Unreadable evidence publishes `error` and still exits successfully.
  ErrorSucceeds,
  /// A blocked queued PR publishes `success` instead of `failure`.
  BlockedSucceeds,
  /// A readable queued PR exits successfully without publishing.
  ClearFails,
  /// A PR with incomplete evidence after every re-read leaves `pending` on the group head.
  PendingPublished,
  /// An error verdict is published and the run still exits successfully.
  ErrorVerdictSucceeds,
  /// A later reconcile run updates only PR heads and leaves the group head at `success` (#1811).
  RefreshSkipsGroupHead,
  /// Stale `pullRequest.mergeable == UNKNOWN` blocks the `merge_group` head (#2085 regression).
  UnknownBlocksMergeGroup,
}

struct Cli {
  wire:   Wire,
  mutant: Option<Mutant>,
  seen:   Rc<RefCell<Wire>>,
}

impl Default for Cli {
  fn default() -> Self {
    Self { wire: Wire::idle(), mutant: None, seen: Rc::default() }
  }
}

fn field(line: &str, key: &str) -> String {
  line.split(" -f ").find_map(|part| part.strip_prefix(key)).expect("status field").to_owned()
}

fn event() -> Value {
  json!({
    "merge_group": {
      "head_sha": format!("{:040x}", 777),
      "base_sha": format!("{:040x}", 999),
      "head_ref": format!("{CLEAR}{}", "b".repeat(40)),
    }
  })
}

impl Cli {
  /// Runs one merge group command. `event_valid` chooses between an event that names the queued
  /// PR and an unrelated payload; `evidence_read` chooses between readable PR evidence and a
  /// GraphQL error; `queued` is the PR as each read sees it.
  fn observe(&mut self, event_valid: bool, evidence_read: bool, queued: Queued) {
    let r = Run::new(1);
    if event_valid && evidence_read {
      let mut body = graph(1);
      if matches!(queued, Queued::Blocked | Queued::UnknownMergeableBlocked) {
        block(&mut body, 1);
      }
      if matches!(queued, Queued::UnknownMergeable | Queued::UnknownMergeableBlocked) {
        body["data"]["repository"]["p1"]["mergeable"] = json!("UNKNOWN");
      }
      let mut incomplete = body.clone();
      incomplete["data"]["repository"]["p1"]["baseRef"]["target"]["oid"] = json!(sha(888));
      match queued {
        | Queued::Clear | Queued::UnknownMergeable | Queued::UnknownMergeableBlocked | Queued::Blocked => {
          r.set("graph-default", body)
        },
        | Queued::PendingOnce => {
          r.set("graph0", incomplete);
          r.set("graph-default", body);
        },
        | Queued::PendingThroughout => r.set("graph-default", incomplete),
        | Queued::Broken => {
          body["data"]["repository"]["p1"]["mergeable"] = json!("BOGUS");
          r.set("graph-default", body);
        },
      }
    } else if event_valid {
      r.set("graph-default", json!({"errors": [{"message": "partial response"}]}));
    }
    let event = if event_valid { event() } else { json!({}) };
    let code = r.exit_code_of("merge-group", "merge_group", event);
    let log = r.log("post");
    let line = log.lines().last();
    let status = line.map_or_else(|| "none".to_owned(), |line| field(line, "state="));
    let description = line.map_or_else(String::new, |line| field(line, "description="));
    let outcome = match line {
      | None => "refuse",
      | Some(_) if description.starts_with(UNREADABLE) => "publishError",
      | Some(_) => "publish",
    };
    let published = outcome == "publish";
    let verdict = match outcome {
      | "publish" if description.starts_with(STILL_PENDING) => "pending".to_owned(),
      | "publish" => status.clone(),
      | _ => "none".to_owned(),
    };
    let mut wire = Wire {
      outcome: outcome.into(),
      status,
      exit_ok: code == 0,
      posted: line.is_some(),
      event_valid,
      evidence_read,
      verdict,
      reads: if published { r.log("graph").lines().count() as u64 } else { 0 },
      read_step: match (published, code == 0) {
        | (false, _) => "none",
        | (true, true) => "publish",
        | (true, false) => "fail",
      }
      .into(),
    };
    match (self.mutant, queued, outcome) {
      | (Some(Mutant::RefuseWrites), _, "refuse") => {
        wire.status = "error".into();
        wire.posted = true;
      },
      | (Some(Mutant::ErrorSucceeds), _, "publishError") => wire.exit_ok = true,
      | (Some(Mutant::BlockedSucceeds), Queued::Blocked | Queued::UnknownMergeableBlocked, "publish") => {
        wire.status = "success".into()
      },
      | (Some(Mutant::ClearFails), Queued::Clear, "publish") => wire.exit_ok = false,
      | (Some(Mutant::PendingPublished), Queued::PendingThroughout, "publish") => wire.status = "pending".into(),
      | (Some(Mutant::ErrorVerdictSucceeds), Queued::Broken, "publish") => wire.exit_ok = true,
      | (Some(Mutant::UnknownBlocksMergeGroup), Queued::UnknownMergeable, "publish") => {
        wire.status = "error".into();
        wire.exit_ok = false;
        wire.read_step = "fail".into();
      },
      | _ => {},
    }
    self.wire = wire;
    self.seen.replace(self.wire.clone());
  }

  /// Runs a later `pr-readiness reconcile` after the group head was already published (#1811).
  fn refresh(&mut self, change: Refresh) {
    let r = Run::new(1);
    let group_head = sha(777);
    let prior_state = self.wire.status.to_ascii_uppercase();
    let prior_desc = match self.wire.status.as_str() {
      | "failure" => "#1 No conflict, 1 unresolved review thread",
      | "pending" => "#1 Readiness pending, awaiting fresh evidence",
      | _ => "#1 No conflict, 0 unresolved review threads",
    };
    let mut body = graph(1);
    let expected_verdict = match change {
      | Refresh::ReviewOpened => {
        block(&mut body, 1);
        "failure"
      },
      | Refresh::Conflict => {
        pr(&mut body, 1)["mergeable"] = json!("CONFLICTING");
        "failure"
      },
      | Refresh::IncompleteEvidence => {
        pr(&mut body, 1)["baseRef"]["target"]["oid"] = json!(sha(888));
        "pending"
      },
      | Refresh::UnknownMergeable => {
        pr(&mut body, 1)["mergeable"] = json!("UNKNOWN");
        "success"
      },
      | Refresh::Cleared => "success",
    };
    body["data"]["repository"]["mergeQueue"] = json!({
      "entries": {
        "totalCount": 1,
        "nodes": [{
          "headCommit": {
            "oid": group_head,
            "status": {
              "contexts": [{
                "context": "PR readiness",
                "state": prior_state,
                "description": prior_desc,
              }]
            }
          },
          "pullRequest": { "number": 1 }
        }]
      }
    });
    r.set("graph-default", body);
    let trigger = match change {
      | Refresh::ReviewOpened | Refresh::Cleared => "workflow_run",
      | Refresh::Conflict | Refresh::IncompleteEvidence | Refresh::UnknownMergeable => "push",
    };
    let code = r.exit_code_of("reconcile", trigger, json!({"action": "completed"}));
    let log = r.log("post");
    if change == Refresh::UnknownMergeable {
      let pr_marker = format!("/statuses/{} -f context=PR readiness -f state=pending", sha(1));
      assert!(
        log.contains(&pr_marker),
        "reconcile with UNKNOWN mergeable must keep PR head pending while keeping group head success: {log}"
      );
    }
    let group_marker = format!("/statuses/{group_head} ");
    let line = log.lines().rfind(|l| l.contains(&group_marker));
    let status = line.map_or_else(|| self.wire.status.clone(), |l| field(l, "state="));
    let mut wire = Wire {
      outcome: "refresh".into(),
      status,
      exit_ok: code == 0,
      posted: line.is_some(),
      event_valid: true,
      evidence_read: true,
      verdict: expected_verdict.into(),
      reads: 0,
      read_step: "none".into(),
    };
    if matches!(self.mutant, Some(Mutant::RefreshSkipsGroupHead)) && change != Refresh::Cleared {
      wire.status = "success".into();
      wire.posted = false;
    }
    if matches!(self.mutant, Some(Mutant::UnknownBlocksMergeGroup)) && change == Refresh::UnknownMergeable {
      wire.status = "pending".into();
    }
    self.wire = wire;
    self.seen.replace(self.wire.clone());
  }
}

impl State<Cli> for Wire {
  fn from_driver(driver: &Cli) -> Result<Self> {
    Ok(driver.wire.clone())
  }
}

impl Driver for Cli {
  type State = Wire;

  fn step(&mut self, step: &Step) -> Result {
    switch!(step {
      init => self.wire = Wire::idle(),
      invalidEvent => self.observe(false, false, Queued::Clear),
      unreadableEvidence => self.observe(true, false, Queued::Clear),
      clearQueued => self.observe(true, true, Queued::Clear),
      unknownMergeableQueued => self.observe(true, true, Queued::UnknownMergeable),
      unknownMergeableBlockedQueued => self.observe(true, true, Queued::UnknownMergeableBlocked),
      settledQueued => self.observe(true, true, Queued::PendingOnce),
      blockedQueued => self.observe(true, true, Queued::Blocked),
      pendingQueued => self.observe(true, true, Queued::PendingThroughout),
      errorQueued => self.observe(true, true, Queued::Broken),
      reviewOpenedAfterPublish => self.refresh(Refresh::ReviewOpened),
      conflictAfterPublish => self.refresh(Refresh::Conflict),
      incompleteEvidenceAfterPublish => self.refresh(Refresh::IncompleteEvidence),
      unknownMergeableAfterPublish => self.refresh(Refresh::UnknownMergeable),
      clearedAfterRefresh => self.refresh(Refresh::Cleared),
    })
  }
}

fn config_with(init: Option<&str>, action: &str, max_steps: usize, mutant: Option<Mutant>) -> Config<RunConfig> {
  Config {
    test_name:  format!("merge group {init:?}->{action} {mutant:?}"),
    gen_config: RunConfig {
      spec:        SPEC.into(),
      main:        None,
      init:        init.map(str::to_owned),
      step:        Some(action.into()),
      max_samples: Some(1),
      max_steps:   Some(max_steps),
      seed:        "0x1708".into(),
    },
  }
}

fn replay(action: &str, mutant: Option<Mutant>, seen: Rc<RefCell<Wire>>) -> Result<()> {
  run_test(Cli { mutant, seen, ..Cli::default() }, config_with(None, action, 1, mutant))
}

fn replay_from(
  init: &str,
  action: &str,
  max_steps: usize,
  mutant: Option<Mutant>,
  seen: Rc<RefCell<Wire>>,
) -> Result<()> {
  run_test(Cli { mutant, seen, ..Cli::default() }, config_with(Some(init), action, max_steps, mutant))
}

type BaselineKey = (Option<String>, String, usize);
type BaselineCache = Mutex<BTreeMap<BaselineKey, Arc<OnceLock<Wire>>>>;

fn baseline_wire(init: Option<&str>, action: &str, max_steps: usize) -> Wire {
  static BASELINE: OnceLock<BaselineCache> = OnceLock::new();
  let key = (init.map(str::to_owned), action.to_owned(), max_steps);
  let cell = {
    let mut map = BASELINE.get_or_init(|| Mutex::new(BTreeMap::new())).lock().unwrap();
    Arc::clone(map.entry(key).or_insert_with(|| Arc::new(OnceLock::new())))
  };
  cell
    .get_or_init(|| {
      let seen = Rc::default();
      let result = match init {
        | Some(from) => replay_from(from, action, max_steps, None, Rc::clone(&seen)),
        | None => replay(action, None, Rc::clone(&seen)),
      };
      result.unwrap_or_else(|err| panic!("{init:?}->{action} baseline: {err:#}"));
      let wire = seen.borrow().clone();
      wire
    })
    .clone()
}

fn run_parallel<T: Sync>(items: &[T], f: impl Fn(&T) + Sync) {
  let next = AtomicUsize::new(0);
  let workers = thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8)).min(items.len().max(1));
  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| loop {
        let idx = next.fetch_add(1, Ordering::Relaxed);
        let Some(item) = items.get(idx) else {
          break;
        };
        f(item);
      });
    }
  });
}

#[test]
fn replays_merge_group_decisions() {
  // Schedule pendingQueued first so its real 14s backoff overlaps with the other replays.
  let mut cases: Vec<(Option<&str>, &str, usize)> = vec![(None, "pendingQueued", 1)];
  for action in ACTIONS {
    if action != "pendingQueued" {
      cases.push((None, action, 1));
    }
  }
  for action in REFRESH_ACTIONS {
    cases.push((Some("clearQueued"), action, 1));
  }
  cases.push((Some("clearQueued"), "refreshCycle", 2));
  run_parallel(&cases, |&(init, action, max_steps)| {
    let _ = baseline_wire(init, action, max_steps);
  });
}

/// The state of a run that read the queued PR and published on the group head.
fn published(status: &str, verdict: &str, reads: u64, read_step: &str, exit_ok: bool) -> Wire {
  Wire {
    outcome: "publish".into(),
    status: status.into(),
    exit_ok,
    posted: true,
    event_valid: true,
    evidence_read: true,
    verdict: verdict.into(),
    reads,
    read_step: read_step.into(),
  }
}

/// The state of a reconcile refresh run on the merge group head.
fn refreshed(status: &str, verdict: &str, posted: bool) -> Wire {
  Wire {
    outcome: "refresh".into(),
    status: status.into(),
    exit_ok: true,
    posted,
    event_valid: true,
    evidence_read: true,
    verdict: verdict.into(),
    reads: 0,
    read_step: "none".into(),
  }
}

/// Each mutant must change the observed state on its named field and fail the model's `safe`
/// invariant, while the unmutated replay of the same action matches the model.
#[test]
fn rejects_merge_group_mutants() {
  // Schedule pendingQueued first so its real 14s backoff overlaps with the other mutant checks.
  let cases: Vec<(Option<&str>, &str, Mutant, &str, Wire)> = vec![
    (None, "pendingQueued", Mutant::PendingPublished, "status", published("pending", "pending", 4, "fail", false)),
    (None, "invalidEvent", Mutant::RefuseWrites, "status and posted", Wire {
      outcome: "refuse".into(),
      status: "error".into(),
      exit_ok: false,
      posted: true,
      ..Wire::idle()
    }),
    (None, "unreadableEvidence", Mutant::ErrorSucceeds, "exitOk", Wire {
      outcome: "publishError".into(),
      status: "error".into(),
      posted: true,
      event_valid: true,
      ..Wire::idle()
    }),
    (None, "blockedQueued", Mutant::BlockedSucceeds, "status", published("success", "failure", 1, "publish", true)),
    (
      None,
      "unknownMergeableQueued",
      Mutant::UnknownBlocksMergeGroup,
      "status and exitOk",
      published("error", "success", 1, "fail", false),
    ),
    (
      None,
      "unknownMergeableBlockedQueued",
      Mutant::BlockedSucceeds,
      "status",
      published("success", "failure", 1, "publish", true),
    ),
    (None, "clearQueued", Mutant::ClearFails, "exitOk", published("success", "success", 1, "publish", false)),
    (None, "errorQueued", Mutant::ErrorVerdictSucceeds, "exitOk", published("error", "error", 1, "fail", true)),
    (
      Some("clearQueued"),
      "reviewOpenedAfterPublish",
      Mutant::RefreshSkipsGroupHead,
      "status and posted",
      refreshed("success", "failure", false),
    ),
    (
      Some("clearQueued"),
      "conflictAfterPublish",
      Mutant::RefreshSkipsGroupHead,
      "status and posted",
      refreshed("success", "failure", false),
    ),
    (
      Some("clearQueued"),
      "incompleteEvidenceAfterPublish",
      Mutant::RefreshSkipsGroupHead,
      "status and posted",
      refreshed("success", "pending", false),
    ),
    (
      Some("clearQueued"),
      "unknownMergeableAfterPublish",
      Mutant::UnknownBlocksMergeGroup,
      "status",
      refreshed("pending", "success", true),
    ),
  ];
  run_parallel(&cases, |(init, action, mutant, changed, expected)| {
    let (clean, (err, seen_wire)) = thread::scope(|scope| {
      let base = scope.spawn(|| baseline_wire(*init, action, 1));
      let seen = Rc::default();
      let err = match init {
        | Some(from) => replay_from(from, action, 1, Some(*mutant), Rc::clone(&seen)),
        | None => replay(action, Some(*mutant), Rc::clone(&seen)),
      }
      .expect_err("mutant survived");
      let seen_wire = seen.borrow().clone();
      (base.join().unwrap(), (err, seen_wire))
    });
    let text = err.to_string();
    assert!(
      text.contains("State invariant failed"),
      "{init:?}->{action} mutant {mutant:?} must fail the safe invariant at field {changed}: {err:#}"
    );
    assert_ne!(
      clean, *expected,
      "{init:?}->{action} mutant {mutant:?} must change field {changed} from the clean state"
    );
    assert_eq!(
      seen_wire, *expected,
      "{init:?}->{action} mutant {mutant:?} reached {seen_wire:?}, expected {expected:?} at field {changed}",
    );
  });
}
