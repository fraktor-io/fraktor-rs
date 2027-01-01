// SPDX-License-Identifier: Apache-2.0
use draft_ready::{
  count_queued_heavy_runs, reconcile, Failure, Limits, Nodes, PrRunnerCounts, ReviewConfig, RunnerPages, Snapshot,
};
use draft_ready_domain::admission::{
  parse_backpressure_limit, parse_runner_headroom_limit, BackpressureLimit, RunnerHeadroomLimit,
};
use serde_json::{json, Value};

fn static_limits<'a>(raw_cap: &'a str) -> Limits<'a> {
  Limits {
    raw_cap,
    raw_boost_max_ready: "",
    raw_target_mq_depth: "",
    raw_hard_max_ready: "",
    mq_depth: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    pr_runners: None,
    raw_required_reviewers: "",
  }
}

fn job(name: &str, workflow: &str) -> Value {
  json!({"__typename":"CheckRun","name":name,"status":"COMPLETED","conclusion":"SUCCESS",
        "checkSuite":{"app":{"slug":"github-actions"},"workflowRun":{
            "event":"pull_request","workflow":{"name":workflow}}}})
}

fn snapshot(v: &Value) -> Snapshot {
  let mut s = Snapshot {
    pr: json!({"state":if v["open"]==true {"OPEN"} else {"CLOSED"}, "isDraft":v["draft"],
            "baseRefName":if v["main"]==true {"main"} else {"release"},
            "headRepository":{"nameWithOwner":if v["local"]==true {"fraktor-io/fraktor-rs"} else {"fork/repo"}},
            "headRefOid":"live", "commits":{"nodes":[{"commit":{"oid":"live"}}]},
            "timelineItems":{"nodes":[]}}),
    labels: Nodes::new(),
    checks: Nodes::new(),
    threads: Nodes::new(),
  };
  if v["merge"] != "MISSING" {
    s.pr["mergeable"] = v["merge"].clone();
  }
  if v["held"] == true {
    s.labels.insert("hold".into(), json!({"name":"Merge-Hold"}));
  }
  if v["returned"] == true {
    s.pr["timelineItems"]["nodes"] = json!([{"__typename":"ConvertToDraftEvent"}]);
  }
  if v["current"] == false {
    s.pr["headRefOid"] = json!("new");
  }
  for (key, name, wf) in [
    ("fraktor", "Fraktor CI Gate", "Main PR CI"),
    ("quint", "Quint Verify Gate", "Quint Verify"),
    ("lean", "Lean Verify Gate", "Lean Verify"),
    ("docs", "Docs CI Gate", "Docs CI"),
    ("bug", "Bug PR MBT evidence", "Bug PR MBT"),
    ("select", "Run CI / pr-ci-jobs", "Main PR CI"),
    ("detect", "Detect Lean Changes", "Lean Verify"),
    ("spec", "Detect Quint Changes", "Quint Verify"),
    ("doc", "Detect doc changes", "Docs CI"),
    ("fast", "Run CI / fast-gates", "Main PR CI"),
    ("windows", "Run CI / windows", "Main PR CI"),
    ("id", "Run CI / id-allocator", "Main PR CI"),
  ] {
    if v[key] != false {
      s.checks.insert(key.into(), job(name, wf));
    }
  }
  if v["optional"] != "ABSENT" {
    let mut scan = job("Trivy", "Security");
    scan["conclusion"] = v["optional"].clone();
    s.checks.insert("scan".into(), scan);
  }
  if v["external"] != "ABSENT" {
    s.checks.insert("status".into(), json!({"__typename":"StatusContext","context":"external","state":v["external"]}));
  }
  if v["prior"] == false || v["latest"] == false {
    let current = s.checks.get_mut("fraktor").unwrap();
    let mut prior = current.clone();
    prior["databaseId"] = json!(1);
    current["databaseId"] = json!(if v["tied"] == true { 1 } else { 2 });
    if v["prior"] == false {
      prior["conclusion"] = json!("FAILURE");
    }
    if v["latest"] == false {
      current["conclusion"] = json!("FAILURE");
    }
    s.checks.insert("prior".into(), prior);
  }
  if v["light"] == false {
    s.checks.get_mut("fast").unwrap()["conclusion"] = json!("FAILURE");
  }
  match v["readyOnly"].as_str() {
    | Some("SKIPPED_MAIN") => {
      for name in [
        "Run CI / check-tests",
        "Run CI / check-loom",
        "Run CI / check-lints",
        "Run CI / check-lints-build",
        "Run CI / check-tools",
        "Run CI / check-tools-gate",
        "Run CI / check-tests-workspace",
        "Run CI / matrix-plan",
        "Run CI / itf-mbt",
        "Run CI / itf-mbt-gate",
        "Run CI / itf-cache-verify",
        "Run CI / merge-group-preflight",
        "Run CI / merge-group-tests",
        "Run CI / merge-group-tests-gate",
      ] {
        let mut c = job(name, "Main PR CI");
        c["conclusion"] = json!("SKIPPED");
        s.checks.insert(name.into(), c);
      }
    },
    | Some("SKIPPED_OTHER") => {
      let mut c = job("Run CI / check-tests", "other");
      c["conclusion"] = json!("SKIPPED");
      s.checks.insert("ready-only-other".into(), c);
    },
    | Some("FAILED") => {
      let mut c = job("Run CI / check-tests", "Main PR CI");
      c["conclusion"] = json!("FAILURE");
      s.checks.insert("ready-only-failed".into(), c);
    },
    | _ => (),
  }
  if let Some(conclusion) = v["veil"].as_str().filter(|c| *c != "ABSENT") {
    let mut idx = 0usize;
    for (field, wf) in [("veilLean", "Lean Verify"), ("veilOther", "PR readiness tests")] {
      let n = v[field].as_u64().unwrap();
      for _ in 0..n {
        let mut c = job("Veil spec checks", wf);
        c["conclusion"] = json!(conclusion);
        s.checks.insert(format!("veil-{idx}"), c);
        idx += 1;
      }
    }
  }
  if let Some(kind) = v["ciTagKind"].as_str().filter(|k| *k != "ABSENT") {
    let name = match kind {
      | "UNEXPANDED" => workflows_domain::contract::CI_SUCCESS_TAG_NAME,
      | "EXPANDED" => "CI Success tag #42",
      | other => panic!("unknown ciTagKind {other}"),
    };
    let mut idx = 0usize;
    for (field, wf) in
      [("ciTagLean", "Lean Verify"), ("ciTagReadiness", "PR readiness tests"), ("ciTagOther", "Main PR CI")]
    {
      let n = v[field].as_u64().unwrap();
      for _ in 0..n {
        let mut c = job(name, wf);
        c["conclusion"] = json!("SKIPPED");
        s.checks.insert(format!("ci-tag-{idx}"), c);
        idx += 1;
      }
    }
  }
  match v["reviewerState"].as_str().unwrap_or("SUCCESS") {
    | "ABSENT" => (),
    | "PENDING" => {
      s.checks.insert(
        "coderabbit".into(),
        json!({"__typename":"CheckRun","name":"CodeRabbit","status":"IN_PROGRESS","conclusion":null,
          "checkSuite":{"createdAt":"2026-01-01T00:00:00Z","workflowRun":null}}),
      );
    },
    | "FAILED" => {
      s.checks.insert(
        "coderabbit".into(),
        json!({"__typename":"CheckRun","name":"CodeRabbit","status":"COMPLETED","conclusion":"FAILURE",
          "checkSuite":{"createdAt":"2026-01-01T00:00:00Z","workflowRun":null}}),
      );
    },
    | conclusion @ ("SUCCESS" | "NEUTRAL" | "SKIPPED") => {
      s.checks.insert(
        "coderabbit".into(),
        json!({"__typename":"CheckRun","name":"CodeRabbit","status":"COMPLETED","conclusion":conclusion,
          "checkSuite":{"createdAt":"2026-01-01T00:00:00Z","workflowRun":null}}),
      );
    },
    | other => panic!("unknown reviewerState {other}"),
  }
  if v["threadsComplete"] == false {
    s.threads.insert("thread-bad".into(), json!({"id": "thread-bad"}));
  } else {
    let unresolved = v["unresolvedThreads"].as_u64().unwrap_or(0);
    for idx in 0..unresolved {
      s.threads.insert(format!("thread-{idx}"), json!({"id": format!("thread-{idx}"), "isResolved": false}));
    }
  }
  s
}

fn trace(input: &str) -> Vec<Value> {
  serde_json::from_str(input).unwrap()
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Step {
  reads: usize,
  writes: usize,
  stopped: bool,
}

fn listing(ids: impl IntoIterator<Item = String>) -> Nodes {
  ids
    .into_iter()
    .enumerate()
    .map(|(i, id)| {
      let pr = json!({
        "number": i + 1, "createdAt": "2026-01-01T00:00:00Z",
        "isDraft": true, "isInMergeQueue": false, "labels": {"totalCount": 0, "nodes": []},
        "reviewThreads": {"totalCount": 0, "pageInfo": {"hasNextPage": false}, "nodes": []}
      });
      (id, pr)
    })
    .collect()
}

fn replay(rows: &[Value]) -> Vec<Step> {
  let mut reads = vec![0; rows.len()];
  let mut writes = vec![0; rows.len()];
  let mut stopped_at = None;
  let mut offset = 0;
  for batch in rows.chunk_by(|a, b| {
    a["view"]["act"] == b["view"]["act"] && a["view"]["reviewerConfigValid"] == b["view"]["reviewerConfigValid"]
  }) {
    let mut last = None;
    let cap = batch.len().to_string();
    let mut limits = static_limits(&cap);
    if batch[0]["view"]["reviewerConfigValid"] == false {
      limits.raw_required_reviewers = "CodeRabbit,";
    }
    let outcome = reconcile(
      listing((offset..offset + batch.len()).map(|i| i.to_string())),
      limits,
      batch[0]["view"]["act"].as_bool().unwrap(),
      |id| {
        let i = id.parse::<usize>().unwrap();
        last = Some(i);
        reads[i] += 1;
        let v = &rows[i]["view"];
        if v["fatal"] == true {
          return Err(Failure::Stop("read", "FORBIDDEN"));
        }
        if v["readable"] == false || v["complete"] == false {
          return Err(Failure::Skip);
        }
        let mut s = snapshot(v);
        if v["unchanged"] == false && reads[i] == 2 {
          s.pr["headRefOid"] = json!("fresh");
          s.pr["commits"]["nodes"][0]["commit"]["oid"] = json!("fresh");
        }
        Ok(s)
      },
      |id| {
        let i = id.parse::<usize>().unwrap();
        writes[i] += 1;
        if rows[i]["view"]["ambiguous"] == true {
          return Err(Failure::Skip);
        }
        Ok(())
      },
    );
    if matches!(outcome, Err(Failure::Stop(..))) {
      stopped_at = Some(last.unwrap());
      break;
    }
    outcome.unwrap();
    offset += batch.len();
  }
  (0..rows.len())
    .map(|i| Step { reads: reads[i], writes: writes[i], stopped: stopped_at.is_some_and(|stop| i >= stop) })
    .collect()
}

fn expected(rows: &[Value], i: usize) -> Step {
  let row = &rows[i];
  let write = row["write"].as_bool().unwrap();
  let reads = if i > 0 && rows[i - 1]["stopped"] == true {
    0
  } else if write || row["view"]["unchanged"] == false || row["view"]["act"] == false {
    2
  } else {
    1
  };
  Step { reads, writes: usize::from(write), stopped: row["stopped"].as_bool().unwrap() }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DetailStep {
  aborted: bool,
  reads: usize,
  promoted: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueueMutant {
  None,
  IgnoreBackpressure,
  FailOpenInvalidBackpressure,
  FailOpenIncompleteQueuedRuns,
  IgnoreRunnerHeadroom,
  FailOpenInvalidRunnerHeadroom,
  FailOpenIncompletePrRunners,
}

#[derive(Debug, PartialEq, Eq)]
struct QueueDivergence {
  step: usize,
  action: &'static str,
  fault: &'static str,
  field: &'static str,
  expected: DetailStep,
  actual: DetailStep,
}

/// The first page of the queued runs of one workflow.
fn queued_fixture(fault: &str, workflow: &str) -> Value {
  match (fault, workflow) {
    | ("backpressure", ".github/workflows/main-pr-ci.yml" | ".github/workflows/lean-verify.yml") => {
      json!({"total_count": 1, "workflow_runs": [{"id": workflow.len(), "path": workflow}]})
    },
    | ("bad-queued", _) => json!({"total_count": "unknown", "workflow_runs": []}),
    | _ => json!({"total_count": 0, "workflow_runs": []}),
  }
}

fn runners_fixture(fault: &str) -> Value {
  match fault {
    | "runner-headroom" => json!({
      "total_count": 2,
      "runners": [
        {"id": 1, "status": "online", "busy": true, "labels": [{"name": "fraktor-pr"}]},
        {"id": 2, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}
      ]
    }),
    | "bad-runners" => json!({"total_count": 3, "runners": []}),
    | _ => json!({
      "total_count": 2,
      "runners": [
        {"id": 1, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]},
        {"id": 2, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}
      ]
    }),
  }
}

fn max_queued_setting(fault: &str) -> &'static str {
  match fault {
    | "backpressure" | "bad-queued" => "1",
    | "bad-bp" => "bad",
    | _ => "",
  }
}

fn min_free_setting(fault: &str) -> &'static str {
  match fault {
    | "runner-headroom" | "bad-runners" => "2",
    | "bad-min-free" => "bad",
    | _ => "",
  }
}

fn run_detail_case(fault: &str, mutant: QueueMutant) -> DetailStep {
  let raw_cap = if fault == "zero" { "0" } else { "1" };
  let raw_max_queued = max_queued_setting(fault);
  let raw_min_free = min_free_setting(fault);
  let runners_body = runners_fixture(fault);
  let effective_raw_max_queued = match (mutant, parse_backpressure_limit(raw_max_queued)) {
    | (QueueMutant::FailOpenInvalidBackpressure, BackpressureLimit::Invalid) => "",
    | _ => raw_max_queued,
  };
  let effective_raw_min_free = match (mutant, parse_runner_headroom_limit(raw_min_free)) {
    | (QueueMutant::FailOpenInvalidRunnerHeadroom, RunnerHeadroomLimit::Invalid) => "",
    | _ => raw_min_free,
  };
  let queued_result = match parse_backpressure_limit(effective_raw_max_queued) {
    | BackpressureLimit::Max(_) => count_queued_heavy_runs(|workflow, _| Ok(queued_fixture(fault, workflow))),
    | BackpressureLimit::Unlimited | BackpressureLimit::Unavailable | BackpressureLimit::Invalid => Ok(Some(0)),
  };
  let (queued_heavy_runs, queued_error) = match (mutant, queued_result) {
    | (QueueMutant::IgnoreBackpressure, Ok(_)) => (Some(0), None),
    | (QueueMutant::FailOpenIncompleteQueuedRuns, Err(Failure::Stop("queued-runs", _))) => (Some(0), None),
    | (_, Ok(count)) => (count, None),
    | (_, Err(err)) => (None, Some(err)),
  };
  let runners_result = match parse_runner_headroom_limit(effective_raw_min_free) {
    | RunnerHeadroomLimit::MinFree(_) => {
      let mut pages = RunnerPages::default();
      pages.append(&runners_body).map(|_| pages.counts())
    },
    | RunnerHeadroomLimit::Disabled | RunnerHeadroomLimit::Unavailable | RunnerHeadroomLimit::Invalid => {
      Ok(PrRunnerCounts::default())
    },
  };
  let (pr_runners, runners_error) = match (mutant, parse_runner_headroom_limit(effective_raw_min_free), runners_result)
  {
    | (QueueMutant::IgnoreRunnerHeadroom, RunnerHeadroomLimit::MinFree(_), Ok(_)) => {
      (Some(PrRunnerCounts { online: 4, busy: 0 }), None)
    },
    | (
      QueueMutant::FailOpenIncompletePrRunners,
      RunnerHeadroomLimit::MinFree(_),
      Err(Failure::Stop("pr-runners", _)),
    ) => (Some(PrRunnerCounts { online: 4, busy: 0 }), None),
    | (_, RunnerHeadroomLimit::MinFree(_), Ok(counts)) => (Some(counts), None),
    | (_, RunnerHeadroomLimit::MinFree(_), Err(err)) => (None, Some(err)),
    | _ => (None, None),
  };
  let mut reads = 0usize;
  let mut writes = Vec::new();
  let outcome = reconcile(
    listing(["1".into(), "2".into()]),
    Limits {
      raw_cap,
      raw_boost_max_ready: "",
      raw_target_mq_depth: "",
      raw_hard_max_ready: "",
      mq_depth: 0,
      raw_max_queued: effective_raw_max_queued,
      queued_heavy_runs,
      raw_min_free_pr_runners: effective_raw_min_free,
      pr_runners,
      raw_required_reviewers: "",
    },
    true,
    |id| {
      reads += 1;
      if id == "1" {
        match fault {
          | "partial" | "path" => return Err(Failure::Skip),
          | "global" => return Err(Failure::Stop("read", "FORBIDDEN")),
          | _ => (),
        }
      }
      Ok(clean())
    },
    |id| {
      writes.push(id.parse::<usize>().unwrap());
      Ok(())
    },
  )
  .and(match queued_error.or(runners_error) {
    | Some(err) => Err(err),
    | None => Ok(()),
  });
  DetailStep {
    aborted: matches!(outcome, Err(Failure::Stop(..))),
    reads,
    promoted: writes.first().copied().unwrap_or(0),
  }
}

fn replay_queue_detail(rows: &[Value], mutant: QueueMutant) -> Result<(), QueueDivergence> {
  for (step, row) in rows.iter().enumerate() {
    let detail = &row["detail"];
    let fault = match detail["fault"].as_str().unwrap() {
      | "zero" => "zero",
      | "partial" => "partial",
      | "path" => "path",
      | "global" => "global",
      | "clean" => "clean",
      | "backpressure" => "backpressure",
      | "bad-bp" => "bad-bp",
      | "bad-queued" => "bad-queued",
      | "runner-headroom" => "runner-headroom",
      | "bad-min-free" => "bad-min-free",
      | "bad-runners" => "bad-runners",
      | other => panic!("unknown detail fault {other}"),
    };
    let expected = DetailStep {
      aborted: detail["aborted"].as_bool().unwrap(),
      reads: detail["reads"].as_u64().unwrap() as usize,
      promoted: detail["promoted"].as_u64().unwrap() as usize,
    };
    let actual = run_detail_case(fault, mutant);
    if actual != expected {
      let field = if actual.aborted != expected.aborted {
        "aborted"
      } else if actual.reads != expected.reads {
        "reads"
      } else {
        "promoted"
      };
      let action = if step == 0 { "init" } else { "replay" };
      return Err(QueueDivergence { step, action, fault, field, expected, actual });
    }
  }
  Ok(())
}

#[test]
fn draft_ready_replays() {
  #[cfg(unix)]
  cli::check(false);
  let rows = trace(include_str!("decisions.json"));
  assert_eq!(rows.len(), 59);
  assert_eq!(replay_queue_detail(&rows, QueueMutant::None), Ok(()));
  assert_eq!(replay_scan_admission(&rows, ScanMutant::None), Ok(()));
  for run in [&rows[..], &rows[57..]] {
    let observed = replay(run);
    for (i, step) in observed.iter().enumerate() {
      if i > 0 && run[i - 1]["stopped"] == true {
        assert_eq!(step.reads, 0, "read after Stop at row {i}");
      }
      assert_eq!(*step, expected(run, i), "row {i}");
    }
  }
}

#[test]
fn rejects_ignored_hold_and_retry_after_timeout() {
  #[cfg(unix)]
  cli::check(true);
  let rows = trace(include_str!("decisions.json"));
  assert_eq!(
    replay_scan_admission(&rows, ScanMutant::ExceedHardMaxReady),
    Err(ScanDivergence {
      step: 37,
      action: "replay",
      field: "hard_max_ready",
      expected: vec!["2".into(), "3".into()],
      actual: vec!["2".into(), "3".into(), "1".into(), "4".into()],
    })
  );
  assert_eq!(
    replay_scan_admission(&rows, ScanMutant::StarveBehindBlockedReady),
    Err(ScanDivergence {
      step: 34,
      action: "replay",
      field: "blocked_ready",
      expected: vec!["2".into(), "3".into(), "1".into()],
      actual: vec!["2".into(), "3".into()],
    })
  );
  assert_eq!(
    replay_scan_admission(&rows, ScanMutant::IgnoreMinFreePrRunners),
    Err(ScanDivergence {
      step: 19,
      action: "replay",
      field: "min_free_pr_runners",
      expected: vec!["2".into(), "3".into()],
      actual: vec!["2".into(), "3".into(), "1".into(), "4".into()],
    })
  );
  assert_eq!(
    replay_scan_admission(&rows, ScanMutant::IgnoreOverlapPreference),
    Err(ScanDivergence {
      step: 43,
      action: "replay",
      field: "overlap_mode",
      expected: vec!["2".into(), "3".into(), "4".into()],
      actual: vec!["2".into(), "3".into(), "1".into()],
    })
  );
  assert_eq!(
    replay_queue_detail(&rows, QueueMutant::IgnoreBackpressure),
    Err(QueueDivergence {
      step: 5,
      action: "replay",
      fault: "backpressure",
      field: "reads",
      expected: DetailStep { aborted: false, reads: 0, promoted: 0 },
      actual: DetailStep { aborted: false, reads: 2, promoted: 1 },
    })
  );
  assert_eq!(
    replay_queue_detail(&rows, QueueMutant::FailOpenInvalidBackpressure),
    Err(QueueDivergence {
      step: 6,
      action: "replay",
      fault: "bad-bp",
      field: "reads",
      expected: DetailStep { aborted: false, reads: 0, promoted: 0 },
      actual: DetailStep { aborted: false, reads: 2, promoted: 1 },
    })
  );
  assert_eq!(
    replay_queue_detail(&rows, QueueMutant::FailOpenIncompleteQueuedRuns),
    Err(QueueDivergence {
      step: 7,
      action: "replay",
      fault: "bad-queued",
      field: "aborted",
      expected: DetailStep { aborted: true, reads: 0, promoted: 0 },
      actual: DetailStep { aborted: false, reads: 2, promoted: 1 },
    })
  );
  assert_eq!(
    replay_queue_detail(&rows, QueueMutant::IgnoreRunnerHeadroom),
    Err(QueueDivergence {
      step: 8,
      action: "replay",
      fault: "runner-headroom",
      field: "reads",
      expected: DetailStep { aborted: false, reads: 0, promoted: 0 },
      actual: DetailStep { aborted: false, reads: 2, promoted: 1 },
    })
  );
  assert_eq!(
    replay_queue_detail(&rows, QueueMutant::FailOpenInvalidRunnerHeadroom),
    Err(QueueDivergence {
      step: 9,
      action: "replay",
      fault: "bad-min-free",
      field: "reads",
      expected: DetailStep { aborted: false, reads: 0, promoted: 0 },
      actual: DetailStep { aborted: false, reads: 2, promoted: 1 },
    })
  );
  assert_eq!(
    replay_queue_detail(&rows, QueueMutant::FailOpenIncompletePrRunners),
    Err(QueueDivergence {
      step: 10,
      action: "replay",
      fault: "bad-runners",
      field: "aborted",
      expected: DetailStep { aborted: true, reads: 0, promoted: 0 },
      actual: DetailStep { aborted: false, reads: 2, promoted: 1 },
    })
  );
  for (i, field) in [
    (0, "first"),
    (0, "bug"),
    (0, "security"),
    (1, "first"),
    (2, "first"),
    (3, "first"),
    (4, "first"),
    (5, "first"),
    (6, "second"),
    (9, "second"),
    (10, "first"),
    (10, "second"),
    (11, "first"),
    (11, "bug"),
    (12, "first"),
    (12, "second"),
    (13, "first"),
    (14, "first"),
    (15, "first"),
    (15, "bug"),
    (15, "security"),
    (16, "first"),
    (16, "second"),
    (17, "first"),
    (18, "first"),
    (18, "second"),
    (19, "first"),
    (19, "bug"),
    (20, "first"),
    (20, "bug"),
    (21, "first"),
    (21, "second"),
    (22, "first"),
    (22, "bug"),
    (23, "first"),
    (24, "first"),
    (25, "first"),
    (26, "first"),
    (27, "first"),
    (27, "bug"),
    (28, "first"),
    (28, "bug"),
    (29, "first"),
    (29, "second"),
    (30, "first"),
    (31, "first"),
    (32, "first"),
    (33, "first"),
    (34, "first"),
    (35, "first"),
    (36, "first"),
    (37, "first"),
    (37, "bug"),
    (38, "first"),
    (38, "second"),
    (39, "first"),
    (40, "first"),
    (40, "bug"),
    (41, "first"),
    (42, "first"),
    (43, "first"),
    (43, "second"),
    (44, "first"),
    (44, "second"),
    (45, "first"),
    (46, "first"),
  ] {
    let mut changed = rows[i]["admission"].clone();
    changed[field] = json!(!changed[field].as_bool().unwrap());
    assert!(!matches_scan(&changed), "accepted altered row {i} field {field}");
  }
  for (step_idx, field, mutate) in [
    (4usize, "held", (|v: &mut Value| v["held"] = json!(false)) as fn(&mut Value)),
    (36usize, "ciTagLean", (|v: &mut Value| v["ciTagLean"] = json!(1)) as fn(&mut Value)),
    (41usize, "ciTagReadiness", (|v: &mut Value| v["ciTagReadiness"] = json!(0)) as fn(&mut Value)),
    (
      44usize,
      "veilOther",
      (|v: &mut Value| {
        v["veilLean"] = json!(1);
        v["veilOther"] = json!(0);
      }) as fn(&mut Value),
    ),
    (49usize, "reviewerState", (|v: &mut Value| v["reviewerState"] = json!("NEUTRAL")) as fn(&mut Value)),
    (52usize, "unresolvedThreads", (|v: &mut Value| v["unresolvedThreads"] = json!(0)) as fn(&mut Value)),
    (53usize, "threadsComplete", (|v: &mut Value| v["threadsComplete"] = json!(true)) as fn(&mut Value)),
    (54usize, "reviewerConfigValid", (|v: &mut Value| v["reviewerConfigValid"] = json!(true)) as fn(&mut Value)),
  ] {
    let mut mutated = rows.clone();
    mutate(&mut mutated[step_idx]["view"]);
    let divergence = replay(&mutated).into_iter().enumerate().find_map(|(i, actual)| {
      let model = expected(&rows, i);
      (actual != model).then_some((i, field, model, actual))
    });
    assert_eq!(
      divergence,
      Some((
        step_idx,
        field,
        Step { reads: 1, writes: 0, stopped: false },
        Step { reads: 2, writes: 1, stopped: false },
      ))
    );
  }
  let observed = replay(&rows);
  assert_eq!(observed[55], Step { reads: 2, writes: 1, stopped: true });
  assert_eq!(observed[56], Step { reads: 0, writes: 0, stopped: true });
}

#[test]
fn only_completed_trusted_gates_and_successful_light_jobs_pass() {
  let rows = trace(include_str!("decisions.json"));
  let clean = snapshot(&rows[5]["view"]);
  assert!(clean.eligible());
  // Quint Verify runs hourly on main, not on a pull request, so a head without its checks is
  // eligible.
  let mut s = snapshot(&rows[5]["view"]);
  s.checks.remove("quint");
  s.checks.remove("spec");
  assert!(s.eligible());
  for key in clean.checks.keys() {
    for (field, bad) in [
      ("status", "QUEUED"),
      ("conclusion", "CANCELLED"),
      ("conclusion", "TIMED_OUT"),
      ("conclusion", "FAILURE"),
      ("conclusion", "SKIPPED"),
      ("conclusion", "NEUTRAL"),
    ] {
      // A check no gate requires, as Quint Verify's now, may end neutral like any other.
      // Automated reviewers (CodeRabbit) may end NEUTRAL (rate-limited) or SKIPPED without deadlocking.
      if bad == "NEUTRAL" && matches!(key.as_str(), "quint" | "spec" | "coderabbit") {
        continue;
      }
      if bad == "SKIPPED" && key == "coderabbit" {
        continue;
      }
      let mut s = snapshot(&rows[5]["view"]);
      s.checks.get_mut(key).unwrap()[field] = json!(bad);
      assert!(!s.eligible(), "{key} {bad}");
    }
  }
  let mut s = clean;
  s.checks.get_mut("lean").unwrap()["checkSuite"]["app"]["slug"] = json!("other");
  assert!(!s.eligible());
}

#[test]
fn docs_and_expected_skips_still_require_successful_statuses() {
  let rows = trace(include_str!("decisions.json"));
  let mut s = snapshot(&rows[5]["view"]);
  for k in ["fast", "windows", "id"] {
    s.checks.get_mut(k).unwrap()["conclusion"] = json!("SKIPPED");
  }
  insert_check(&mut s, "Run CI / fast-gates-aislop", "SKIPPED");
  assert!(!s.eligible());
  s.checks.insert("docs-check".into(), job("Run CI / docs-check", "Main PR CI"));
  for (name, result) in [("Lean proofs", "SKIPPED"), ("CodeQL", "NEUTRAL")] {
    let mut c = job(name, "optional");
    c["conclusion"] = json!(result);
    s.checks.insert(name.into(), c);
  }
  assert!(s.eligible());
  s.checks.insert("commit".into(), json!({"__typename":"StatusContext","state":"PENDING"}));
  assert!(!s.eligible());
}

#[test]
fn changed_second_read_never_writes_and_auth_failure_stops() {
  let rows = trace(include_str!("decisions.json"));
  for key in ["held", "returned", "draft", "fraktor", "light", "merge"] {
    let mut reads = 0;
    reconcile(
      listing(["a".into()]),
      static_limits(""),
      true,
      |_| {
        reads += 1;
        let mut v = rows[5]["view"].clone();
        if reads == 2 {
          v[key] = if key == "merge" { json!("CONFLICTING") } else { json!(v[key] == false) };
        }
        Ok(snapshot(&v))
      },
      |_| panic!("changed {key}"),
    )
    .unwrap();
    assert_eq!(reads, 2);
  }
  let result = reconcile(
    listing(["a".into(), "b".into()]),
    static_limits(""),
    true,
    |id| {
      assert_eq!(id, "a");
      Err(Failure::Stop("read", "FORBIDDEN"))
    },
    |_| panic!(),
  );
  assert_eq!(result, Err(Failure::Stop("read", "FORBIDDEN")));
}

fn clean() -> Snapshot {
  snapshot(&trace(include_str!("decisions.json"))[5]["view"])
}

#[test]
fn draft_only_skips_are_optional_but_unsuccessful_runs_block() {
  assert!(clean().eligible());
  for name in [
    "Trivy",
    "cargo-audit",
    "CodSpeed benchmarks",
    "select",
    "Analyze (rust)",
    "Analyze (${{ matrix.language }})",
    "Claude review gate",
    "Claude review",
    "Claude review post",
  ] {
    let mut s = clean();
    for result in ["SKIPPED", "SUCCESS", "FAILURE", "TIMED_OUT", "CANCELLED", "ACTION_REQUIRED"] {
      let mut c = job(name, "optional");
      c["conclusion"] = json!(result);
      s.checks.insert("optional".into(), c);
      assert_eq!(s.eligible(), matches!(result, "SKIPPED" | "SUCCESS"), "{name} {result}");
    }
    s.checks.get_mut("optional").unwrap()["status"] = json!("IN_PROGRESS");
    assert!(!s.eligible());
  }
}

#[test]
fn latest_run_wins_even_when_an_older_tie_disagrees() {
  let mut s = clean();
  let mut old = s.checks["lean"].clone();
  old["databaseId"] = json!(1);
  old["conclusion"] = json!("FAILURE");
  s.checks.insert("old".into(), old.clone());
  let current = s.checks.get_mut("lean").unwrap();
  current["databaseId"] = json!(2);
  assert!(s.eligible());
  old["databaseId"] = json!(2);
  s.checks.insert("tie".into(), old.clone());
  assert!(!s.eligible());
  old["databaseId"] = json!(3);
  s.checks.insert("latest".into(), old);
  assert!(!s.eligible());
  let latest = s.checks.get_mut("latest").unwrap();
  latest["conclusion"] = json!("SUCCESS");
  assert!(s.eligible());
  s.checks.get_mut("latest").unwrap()["status"] = json!("QUEUED");
  assert!(!s.eligible());
}

#[test]
fn tied_ids_use_run_and_suite_times() {
  for path in ["/startedAt", "/completedAt", "/checkSuite/createdAt"] {
    let mut s = clean();
    let mut bad = s.checks["lean"].clone();
    bad["conclusion"] = json!("FAILURE");
    let mut good = s.checks["lean"].clone();
    for (c, t) in [(&mut bad, "2026-01-01T00:00:00Z"), (&mut good, "2026-01-02T00:00:00Z")] {
      if path.starts_with("/checkSuite") {
        c["checkSuite"]["createdAt"] = json!(t);
      } else {
        c[&path[1..]] = json!(t);
      }
    }
    s.checks.insert("lean".into(), good);
    s.checks.insert("old".into(), bad);
    assert!(s.eligible(), "{path}");
  }
}

#[test]
fn status_context_and_mergeability_are_independent_vetoes() {
  for state in ["SUCCESS", "FAILURE", "ERROR", "PENDING"] {
    let mut s = clean();
    s.checks.insert("external".into(), json!({"__typename":"StatusContext","context":"external","state":state}));
    assert_eq!(s.eligible(), state == "SUCCESS");
  }
  let mut s = clean();
  for state in ["CONFLICTING", "UNKNOWN", "MERGEABLE"] {
    s.pr["mergeable"] = json!(state);
    assert_eq!(s.eligible(), state == "MERGEABLE");
  }
  s.pr.as_object_mut().unwrap().remove("mergeable");
  assert!(!s.eligible());
}

#[test]
fn draft_allows_pending_ci_success_and_skipped_ci_success_tags() {
  for state in ["SUCCESS", "PENDING", "FAILURE", "ERROR"] {
    let mut s = clean();
    s.checks.insert("ci".into(), json!({"__typename":"StatusContext","context":"CI Success","state":state}));
    assert_eq!(s.eligible(), matches!(state, "SUCCESS" | "PENDING"), "CI Success {state}");
  }
  for name in ["CI Success tag #42", workflows_domain::contract::CI_SUCCESS_TAG_NAME] {
    for workflow in ["Lean Verify", "PR readiness tests"] {
      let mut s = clean();
      let mut tag = job(name, workflow);
      tag["conclusion"] = json!("SKIPPED");
      s.checks.insert("tag".into(), tag);
      assert!(s.eligible(), "{name} {workflow}");
    }
    let mut wrong_wf = clean();
    let mut tag = job(name, "Main PR CI");
    tag["conclusion"] = json!("SKIPPED");
    wrong_wf.checks.insert("tag".into(), tag);
    assert!(!wrong_wf.eligible(), "{name} from Main PR CI");

    // Expanded `#<N>` tags remain strictly single-workflow-only; unexpanded Draft-time tags
    // allow the legitimate 1-each pair from Lean Verify and PR readiness tests.
    let mut mixed = clean();
    for (key, wf) in [("tag-lean", "Lean Verify"), ("tag-readiness", "PR readiness tests")] {
      let mut tag = job(name, wf);
      tag["conclusion"] = json!("SKIPPED");
      mixed.checks.insert(key.into(), tag);
    }
    let expect_mixed = name == workflows_domain::contract::CI_SUCCESS_TAG_NAME;
    assert_eq!(mixed.eligible(), expect_mixed, "{name} mixed Lean Verify + PR readiness tests");
  }

  // Unexpanded CI Success tag negative controls: duplicate origin from the same workflow or any
  // third/unknown workflow alongside trusted workflows must still be rejected.
  for dup_wf in ["Lean Verify", "PR readiness tests"] {
    let mut dup = clean();
    for key in ["tag-1", "tag-2"] {
      let mut tag = job(workflows_domain::contract::CI_SUCCESS_TAG_NAME, dup_wf);
      tag["conclusion"] = json!("SKIPPED");
      dup.checks.insert(key.into(), tag);
    }
    assert!(!dup.eligible(), "duplicate unexpanded CI Success tag from {dup_wf} must be rejected");
  }
  for workflows in [
    vec!["Lean Verify", "Main PR CI"],
    vec!["PR readiness tests", "Main PR CI"],
    vec!["Lean Verify", "PR readiness tests", "Main PR CI"],
  ] {
    let mut forged = clean();
    for (idx, wf) in workflows.iter().enumerate() {
      let mut tag = job(workflows_domain::contract::CI_SUCCESS_TAG_NAME, wf);
      tag["conclusion"] = json!("SKIPPED");
      forged.checks.insert(format!("tag-{idx}"), tag);
    }
    assert!(!forged.eligible(), "unexpanded CI Success tag with unknown workflow {workflows:?} must be rejected");
  }
}

fn ready_pr_releases_slot(mut customize_ready: impl FnMut(&mut Snapshot)) -> bool {
  let mut writes = vec![];
  let mut prs = listing(["1".into(), "2".into()]);
  prs.get_mut("1").unwrap()["isDraft"] = json!(false);
  // With a hard maximum of one, a blocked (failed) Ready PR keeps its slot too, so only a green
  // Ready PR lets the Draft through.
  let mut limits = static_limits("1");
  limits.raw_hard_max_ready = "1";
  reconcile(
    prs,
    limits,
    true,
    |id| {
      let mut s = clean();
      if id == "1" {
        s.pr["isDraft"] = json!(false);
        s.pr["isInMergeQueue"] = json!(false);
        s.checks.insert("check".into(), job("Run CI / check", "Main PR CI"));
        customize_ready(&mut s);
      }
      Ok(s)
    },
    |id| {
      writes.push(id.to_owned());
      Ok(())
    },
  )
  .unwrap();
  writes == vec!["2"]
}

#[test]
fn pr_2114_exact_rollup_and_veil_spec_checks_skip_rules() {
  // Reproduce PR #2114's exact Draft check rollup: Veil spec checks SKIPPED (from Lean Verify) +
  // paired unexpanded CI Success tag SKIPPED (from Lean Verify and PR readiness tests) + standard
  // Draft skips and third-party checks.
  for tied_tag_age in [false, true] {
    let mut s = clean();
    s.labels.insert("bug".into(), json!({"name": "bug"}));
    s.labels.insert("ci".into(), json!({"name": "ci"}));
    for (key, name, wf) in [
      ("veil", "Veil spec checks", "Lean Verify"),
      ("lean-proofs", "Lean proofs", "Lean Verify"),
      ("docs-hygiene", "Docs public hygiene", "Docs CI"),
      ("website", "Website check", "Docs CI"),
      ("doc-semantic", "Doc semantic verify", "Docs CI"),
      ("trivy", "Trivy", "Security"),
      ("audit", "cargo-audit", "Security"),
      ("codeql-select", "select", "CodeQL"),
      ("codeql-analyze", "Analyze (${{ matrix.language }})", "CodeQL"),
      ("readiness", "readiness-tests", "PR readiness tests"),
      ("check", "Run CI / check", "Main PR CI"),
      ("check-tests", "Run CI / check-tests", "Main PR CI"),
      ("check-tests-ws", "Run CI / check-tests-workspace", "Main PR CI"),
      ("matrix-plan", "Run CI / matrix-plan", "Main PR CI"),
      ("itf-mbt", "Run CI / itf-mbt", "Main PR CI"),
      ("itf-mbt-gate", "Run CI / itf-mbt-gate", "Main PR CI"),
      ("itf-cache", "Run CI / itf-cache-verify", "Main PR CI"),
      ("check-loom", "Run CI / check-loom", "Main PR CI"),
      ("check-lints", "Run CI / check-lints", "Main PR CI"),
      ("check-lints-build", "Run CI / check-lints-build", "Main PR CI"),
      ("check-tools", "Run CI / check-tools", "Main PR CI"),
      ("check-tools-gate", "Run CI / check-tools-gate", "Main PR CI"),
      ("mg-pre", "Run CI / merge-group-preflight", "Main PR CI"),
      ("mg-tests", "Run CI / merge-group-tests", "Main PR CI"),
      ("mg-tests-gate", "Run CI / merge-group-tests-gate", "Main PR CI"),
      ("quint-parts", "Run CI / quint-parts", "Main PR CI"),
      ("quint", "Run CI / quint (${{ matrix.label }})", "Main PR CI"),
      ("docs-check", "Run CI / docs-check", "Main PR CI"),
      ("no-std", "Run CI / no-std-reentry", "Main PR CI"),
      ("wasm-browser", "Run CI / wasm-browser-runtime", "Main PR CI"),
      ("kernel-no-std", "Run CI / kernel-no-std", "Main PR CI"),
      ("host-link", "Run CI / execution-host-link-check", "Main PR CI"),
      ("bug-mbt", "Run CI / bug-pr-mbt", "Main PR CI"),
      ("ignored", "Run CI / ignored-tests", "Main PR CI"),
    ] {
      let mut c = job(name, wf);
      c["conclusion"] = json!("SKIPPED");
      s.checks.insert(key.into(), c);
    }
    for (key, wf, db_id) in
      [("tag-lean", "Lean Verify", 156_583_305_378u64), ("tag-readiness", "PR readiness tests", 156_583_306_404u64)]
    {
      let mut c = job(workflows_domain::contract::CI_SUCCESS_TAG_NAME, wf);
      c["conclusion"] = json!("SKIPPED");
      if !tied_tag_age {
        c["databaseId"] = json!(db_id);
      }
      s.checks.insert(key.into(), c);
    }
    s.checks
      .insert("ci-status".into(), json!({"__typename": "StatusContext", "context": "CI Success", "state": "PENDING"}));
    s.checks.insert(
      "readiness-status".into(),
      json!({"__typename": "StatusContext", "context": "PR readiness", "state": "SUCCESS"}),
    );
    s.checks.insert(
      "coderabbit".into(),
      json!({"__typename": "CheckRun", "name": "CodeRabbit", "status": "COMPLETED", "conclusion": "NEUTRAL",
        "checkSuite": {"createdAt": "2026-12-21T06:29:23Z", "workflowRun": null}}),
    );
    s.checks.insert(
      "bugbot".into(),
      json!({"__typename": "CheckRun", "name": "Cursor Bugbot", "status": "COMPLETED", "conclusion": "SUCCESS",
        "checkSuite": {"createdAt": "2026-12-21T06:29:23Z", "workflowRun": null}}),
    );
    assert!(s.eligible(), "PR #2114 rollup (tied_tag_age={tied_tag_age}) must be eligible");
  }

  // Veil spec checks negative controls: wrong workflow and unsuccessful conclusions must be rejected.
  for wrong_wf in ["Main PR CI", "PR readiness tests", "other"] {
    let mut s = clean();
    let mut c = job("Veil spec checks", wrong_wf);
    c["conclusion"] = json!("SKIPPED");
    s.checks.insert("veil".into(), c);
    assert!(!s.eligible(), "Veil spec checks from {wrong_wf} must be rejected");
  }
  for result in ["SKIPPED", "SUCCESS", "NEUTRAL", "FAILURE", "TIMED_OUT", "CANCELLED", "ACTION_REQUIRED"] {
    let mut s = clean();
    let mut c = job("Veil spec checks", "Lean Verify");
    c["conclusion"] = json!(result);
    s.checks.insert("veil".into(), c);
    assert_eq!(s.eligible(), matches!(result, "SKIPPED" | "SUCCESS" | "NEUTRAL"), "Veil spec checks {result}");
  }
  let mut in_progress = clean();
  let mut c = job("Veil spec checks", "Lean Verify");
  c["status"] = json!("IN_PROGRESS");
  in_progress.checks.insert("veil".into(), c);
  assert!(!in_progress.eligible(), "IN_PROGRESS Veil spec checks must block");

  // Ready PR with skipped Veil spec checks + tied paired unexpanded CI Success tag must release
  // its WIP slot, while a skipped expanded CI Success tag on a Ready PR keeps the slot occupied.
  assert!(
    ready_pr_releases_slot(|s| {
      let mut veil = job("Veil spec checks", "Lean Verify");
      veil["conclusion"] = json!("SKIPPED");
      s.checks.insert("veil".into(), veil);
      for (key, wf) in [("tag-lean", "Lean Verify"), ("tag-readiness", "PR readiness tests")] {
        let mut tag = job(workflows_domain::contract::CI_SUCCESS_TAG_NAME, wf);
        tag["conclusion"] = json!("SKIPPED");
        s.checks.insert(key.into(), tag);
      }
    }),
    "green Ready PR with skipped Veil spec checks and paired unexpanded CI Success tag must release WIP slot"
  );
  assert!(
    !ready_pr_releases_slot(|s| {
      let mut tag = job("CI Success tag #2114", "Lean Verify");
      tag["conclusion"] = json!("SKIPPED");
      s.checks.insert("tag-num".into(), tag);
    }),
    "Ready PR with skipped expanded CI Success tag must remain active"
  );
  assert!(
    !ready_pr_releases_slot(|s| {
      for (key, wf) in [("tag-lean", "Lean Verify"), ("tag-readiness", "PR readiness tests")] {
        let mut tag = job("CI Success tag #2114", wf);
        tag["conclusion"] = json!("SKIPPED");
        s.checks.insert(key.into(), tag);
      }
    }),
    "Ready PR with mixed-provenance skipped expanded CI Success tag must remain active"
  );
}

fn parse_workflow_jobs(yaml: &str) -> Vec<(String, String, Option<String>)> {
  let mut in_jobs = false;
  let mut jobs: Vec<(String, Option<String>, Option<String>)> = Vec::new();
  for line in yaml.lines() {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
      continue;
    }
    if !line.starts_with(' ') {
      in_jobs = trimmed == "jobs:";
      continue;
    }
    if !in_jobs {
      continue;
    }
    let indent = line.bytes().take_while(|b| *b == b' ').count();
    if indent == 2 {
      if let Some(id) = trimmed.strip_suffix(':') {
        jobs.push((id.to_owned(), None, None));
      }
    } else if indent == 4 {
      if let Some(current) = jobs.last_mut() {
        if let Some(raw) = trimmed.strip_prefix("name:") {
          let name = raw.trim().trim_matches('"').trim_matches('\'');
          current.1 = Some(name.to_owned());
        } else if let Some(raw) = trimmed.strip_prefix("if:") {
          current.2 = Some(raw.trim().to_owned());
        }
      }
    }
  }
  jobs.into_iter().map(|(id, name, cond)| (id.clone(), name.unwrap_or(id), cond)).collect()
}

#[test]
fn lean_verify_conditional_jobs_are_recognized_by_draft_ready() {
  let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.github/workflows/lean-verify.yml");
  let yaml = std::fs::read_to_string(&path).expect("read .github/workflows/lean-verify.yml");
  let jobs = parse_workflow_jobs(&yaml);
  assert!(jobs.iter().any(|(id, _, _)| id == "veil-verify"), "expected veil-verify job in lean-verify.yml");
  assert!(jobs.iter().any(|(id, _, _)| id == "ci-success-tag"), "expected ci-success-tag job in lean-verify.yml");

  let mut checked_conditional = 0usize;
  for (id, name, cond) in &jobs {
    let Some(expr) = cond else { continue };
    // These two say how the whole run ended, so neither may skip alone (`draft_workflow_end`).
    if ["changes", "gate"].contains(&id.as_str()) {
      continue;
    }
    checked_conditional += 1;
    let mut draft = clean();
    let mut skipped = job(name, "Lean Verify");
    skipped["conclusion"] = json!("SKIPPED");
    draft.checks.insert(format!("lean-job-{id}"), skipped);
    assert!(
      draft.eligible(),
      "conditional job `{id}` (`{name}`) in .github/workflows/lean-verify.yml can skip on Draft PRs \
       but is rejected by draft-ready"
    );

    // Jobs whose condition never runs on pull_request (e.g. schedule/workflow_dispatch only) also
    // skip on Ready PRs and must not hold a WIP slot open.
    if !expr.contains("pull_request") {
      assert!(
        ready_pr_releases_slot(|s| {
          let mut ready_skipped = job(name, "Lean Verify");
          ready_skipped["conclusion"] = json!("SKIPPED");
          s.checks.insert(format!("lean-job-{id}"), ready_skipped);
        }),
        "non-PR conditional job `{id}` (`{name}`) in .github/workflows/lean-verify.yml skips on Ready PRs \
         and must not block WIP slot release in draft-ready"
      );
    }
  }
  assert!(checked_conditional >= 3, "expected verify, veil-verify, and ci-success-tag conditional jobs");

  // Negative control: an unregistered skipped Lean Verify job must still fail eligibility.
  let mut unregistered = clean();
  let mut unknown = job("Unregistered Lean job", "Lean Verify");
  unknown["conclusion"] = json!("SKIPPED");
  unregistered.checks.insert("unknown-lean".into(), unknown);
  assert!(!unregistered.eligible(), "unregistered skipped Lean Verify job must be rejected");
}

/// The three workflows that a Draft skips, with every check that their skipped runs list.
fn skipped_draft_checks() -> Vec<(&'static str, String)> {
  let mut checks = Vec::new();
  for (file, workflow) in
    [("main-pr-ci.yml", "Main PR CI"), ("lean-verify.yml", "Lean Verify"), ("docs-ci.yml", "Docs CI")]
  {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.github/workflows").join(file);
    let jobs = parse_workflow_jobs(&std::fs::read_to_string(&path).unwrap());
    assert!(!jobs.is_empty(), "{file} must have jobs");
    checks.extend(jobs.into_iter().map(|(_, name, _)| (workflow, name)));
  }
  checks
}

/// A Draft head on which the three workflows skipped every job. `Bug PR MBT` and the reviewer
/// passed.
fn idle_draft() -> Snapshot {
  let mut s = clean();
  s.checks.retain(|_, c| ["Bug PR MBT evidence", "CodeRabbit"].contains(&c["name"].as_str().unwrap_or_default()));
  for (workflow, name) in skipped_draft_checks() {
    let mut c = job(&name, workflow);
    c["conclusion"] = json!("SKIPPED");
    s.checks.insert(format!("idle {name}"), c);
  }
  s
}

#[test]
fn draft_that_skipped_every_heavy_job_is_promoted() {
  let s = idle_draft();
  for name in ["Run CI", "Fraktor CI Gate", "Lean Verify Gate", "Docs CI Gate"] {
    assert_eq!(s.checks[&format!("idle {name}")]["conclusion"], "SKIPPED", "{name}");
  }
  assert!(s.eligible());
}

#[test]
fn draft_needs_the_gate_and_the_first_job_of_each_skipped_workflow() {
  type Change = fn(&mut Value);
  for name in [
    "Run CI",
    "Fraktor CI Gate",
    "Lean Verify Gate",
    "Detect Lean Changes",
    "Docs CI Gate",
    "Detect doc changes",
    "Bug PR MBT evidence",
  ] {
    let changes: [(&str, Change); 5] = [
      ("in progress", |c| c["status"] = json!("IN_PROGRESS")),
      ("failed", |c| c["conclusion"] = json!("FAILURE")),
      ("cancelled", |c| c["conclusion"] = json!("CANCELLED")),
      ("skipped by another workflow", |c| {
        c["conclusion"] = json!("SKIPPED");
        c["checkSuite"]["workflowRun"]["workflow"]["name"] = json!("other");
      }),
      ("skipped on another event", |c| {
        c["conclusion"] = json!("SKIPPED");
        c["checkSuite"]["workflowRun"]["event"] = json!("push");
      }),
    ];
    for (what, change) in changes {
      let mut s = idle_draft();
      change(s.checks.values_mut().find(|c| c["name"] == name).unwrap());
      assert!(!s.eligible(), "{name} {what}");
    }
    let mut s = idle_draft();
    s.checks.retain(|_, c| c["name"] != name);
    assert!(!s.eligible(), "{name} absent");
  }
  let mut s = idle_draft();
  assert!(s.eligible(), "the cases above must differ from a head that passes");
  s.checks.get_mut("bug").unwrap()["conclusion"] = json!("SKIPPED");
  assert!(!s.eligible(), "Bug PR MBT runs on a Draft, so its skip is no evidence");
}

/// A gate that skipped beside a first job that ran, as after a cancelled run, says nothing.
#[test]
fn draft_with_half_a_run_is_not_promoted() {
  for name in ["Fraktor CI Gate", "Lean Verify Gate", "Docs CI Gate", "Detect Lean Changes", "Detect doc changes"] {
    let mut s = clean();
    s.checks.values_mut().find(|c| c["name"] == name).unwrap()["conclusion"] = json!("SKIPPED");
    assert!(!s.eligible(), "{name} skipped alone");
  }
}

/// The names and ends of the checks of `s` as the list of pull requests carries them.
fn rollup(s: &Snapshot) -> Value {
  let nodes: Vec<_> =
    s.checks.values().map(|c| json!({"name": c["name"], "conclusion": c["conclusion"], "state": c["state"]})).collect();
  json!({"nodes": [{"commit": {"statusCheckRollup": {"contexts": {"totalCount": nodes.len(), "nodes": nodes}}}}]})
}

/// The list of pull requests names no job of ci.yml for a Draft that took no runner. That must not
/// drop the Draft before its checks are read, and a Ready head in the same shape keeps its slot
/// until its own run reports.
#[test]
fn reconcile_promotes_an_idle_draft_and_waits_for_the_run_of_a_ready_head() {
  for (first_is_draft, wanted) in [(true, vec!["1"]), (false, vec![])] {
    let mut prs = listing(["1".into(), "2".into()]);
    for pr in prs.values_mut() {
      pr["commits"] = rollup(&idle_draft());
    }
    prs.get_mut("1").unwrap()["isDraft"] = json!(first_is_draft);
    let mut writes = Vec::new();
    reconcile(
      prs,
      static_limits("1"),
      true,
      |id| {
        let mut s = idle_draft();
        s.pr["isDraft"] = json!(id != "1" || first_is_draft);
        s.pr["isInMergeQueue"] = json!(false);
        Ok(s)
      },
      |id| {
        writes.push(id.to_owned());
        Ok(())
      },
    )
    .unwrap();
    assert_eq!(writes, wanted, "first pull request is a Draft: {first_is_draft}");
  }
}

/// A head that became Ready keeps the checks of its Draft run until the jobs of the Ready run
/// report. The Ready run decides, and skipped checks alone never make a Ready head green.
#[test]
fn ready_head_needs_its_own_run_beside_the_skipped_draft_run() {
  assert!(ready_pr_releases_slot(|s| {
    for (workflow, name) in skipped_draft_checks() {
      let mut c = job(&name, workflow);
      c["conclusion"] = json!("SKIPPED");
      c["databaseId"] = json!(1);
      s.checks.insert(format!("idle {name}"), c);
    }
    for (key, c) in &mut s.checks {
      if !key.starts_with("idle ") {
        c["databaseId"] = json!(2);
      }
    }
  }));
  assert!(!ready_pr_releases_slot(|s| s.checks = idle_draft().checks));
}

fn insert_check(s: &mut Snapshot, name: &str, conclusion: &str) {
  let mut c = job(name, "Main PR CI");
  c["conclusion"] = json!(conclusion);
  s.checks.insert(name.into(), c);
}

/// Whether the first clause of a job's `if` limits the job to events other than `pull_request`.
fn never_runs_on_pull_request(condition: &str) -> bool {
  let clause = condition.trim_start_matches("${{ ").trim_start_matches("!cancelled() && ");
  clause.starts_with("github.event_name != 'pull_request' &&")
    || ["merge_group", "schedule", "workflow_dispatch"].iter().any(|event| {
      let only = format!("github.event_name == '{event}'");
      clause.strip_prefix(&only).is_some_and(|rest| rest == " }}" || rest.starts_with(" &&"))
    })
}

#[test]
fn main_ci_conditional_jobs_are_recognized_by_draft_ready() {
  let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.github/workflows/ci.yml");
  let yaml = std::fs::read_to_string(&path).expect("read .github/workflows/ci.yml");
  let mut skipped_on_ready = Vec::new();
  let mut unrecognized = Vec::new();
  for (id, name, condition) in parse_workflow_jobs(&yaml) {
    // These jobs run on every Draft code PR, so their skip must keep blocking the promotion.
    let runs_on_draft =
      ["pr-ci-jobs", "fast-gates", "fast-gates-aislop", "windows", "id-allocator"].contains(&id.as_str());
    let check = format!("Run CI / {name}");
    let mut draft = clean();
    draft.checks.retain(|_, c| c["name"] != check);
    insert_check(&mut draft, &check, "SKIPPED");
    if draft.eligible() == runs_on_draft {
      unrecognized.push(format!("Draft: {check}"));
    }
    if condition.as_deref().is_some_and(never_runs_on_pull_request) {
      if !ready_pr_releases_slot(|s| insert_check(s, &check, "SKIPPED")) {
        unrecognized.push(format!("Ready: {check}"));
      }
      skipped_on_ready.push(id);
    }
  }
  assert!(unrecognized.is_empty(), "draft-ready misclassifies skipped ci.yml jobs: {unrecognized:?}");
  for id in ["merge-group-tests", "merge-group-tests-gate", "quint-parts", "quint", "schedule-gate", "bug-pr-mbt"] {
    assert!(skipped_on_ready.iter().any(|job| job == id), "{id} must be read as skipped on Ready PRs");
  }

  let mut unregistered = clean();
  insert_check(&mut unregistered, "Run CI / unregistered", "SKIPPED");
  assert!(!unregistered.eligible(), "an unregistered skipped ci.yml job must be rejected");
}

#[test]
fn cached_replay_and_quint_checks_follow_draft_docs_and_ready_code_rules() {
  // GitHub reports a matrix job that it skips once, without a shard.
  const ITF: &str = "Run CI / itf-mbt";
  const ITF_SHARDS: [&str; 4] =
    ["Run CI / itf-mbt (1)", "Run CI / itf-mbt (2)", "Run CI / itf-mbt (3)", "Run CI / itf-mbt (4)"];
  const PLAN: &str = "Run CI / matrix-plan";
  const GATE: &str = "Run CI / itf-mbt-gate";
  const CACHE: &str = "Run CI / itf-cache-verify";
  const QUINT: &str = "Run CI / quint-pr-checks";

  let mut draft = clean();
  for name in [PLAN, ITF, GATE, CACHE, QUINT] {
    insert_check(&mut draft, name, "SKIPPED");
  }
  assert!(draft.eligible(), "a Draft PR skips the five jobs");

  for name in [PLAN, ITF, GATE, CACHE, QUINT].into_iter().chain(ITF_SHARDS) {
    let mut failed = clean();
    insert_check(&mut failed, name, "FAILURE");
    assert!(!failed.eligible(), "a failed {name} blocks a Draft PR");
    let mut foreign = clean();
    let mut c = job(name, "other");
    c["conclusion"] = json!("SKIPPED");
    foreign.checks.insert("foreign".into(), c);
    assert!(!foreign.eligible(), "a skipped {name} from another workflow blocks a Draft PR");
  }

  // The Ready run reports the four shards beside the skip that the Draft run left on the same head,
  // and one check that does not pass keeps the slot, whichever shard or job it is.
  let ready_run = |changed: &str, conclusion: &str| {
    ready_pr_releases_slot(|s| {
      insert_check(s, ITF, "SKIPPED");
      for name in ITF_SHARDS.into_iter().chain([PLAN, GATE, CACHE, QUINT]) {
        insert_check(s, name, if name == changed { conclusion } else { "SUCCESS" });
      }
    })
  };
  assert!(ready_run("", ""), "a Ready code PR whose checks all passed releases its slot");
  assert!(ready_run(QUINT, "SKIPPED"), "a Ready code PR may skip {QUINT}");
  assert!(!ready_run(QUINT, "FAILURE"), "a failed {QUINT} keeps the slot");
  for name in ITF_SHARDS.into_iter().chain([PLAN, GATE, CACHE]) {
    for conclusion in ["SKIPPED", "FAILURE", "CANCELLED"] {
      assert!(!ready_run(name, conclusion), "{name} with {conclusion} keeps the slot");
    }
  }
  // A run from before the split reported two shards and no job for the cache.
  let two_shards = ready_pr_releases_slot(|s| {
    insert_check(s, ITF, "SKIPPED");
    insert_check(s, ITF_SHARDS[0], "SUCCESS");
    insert_check(s, ITF_SHARDS[1], "SUCCESS");
  });
  assert!(two_shards, "a Ready code PR with a run from before the split releases its slot");
  // The same holds for the shards of check-tools next to the unexpanded check of the Draft skip.
  for (shards, gate, green) in [
    (["SUCCESS", "SUCCESS"], "SUCCESS", true),
    (["SUCCESS", "SUCCESS"], "FAILURE", false),
    (["SUCCESS", "FAILURE"], "SKIPPED", false),
    (["FAILURE", "SUCCESS"], "SKIPPED", false),
    (["SUCCESS", "CANCELLED"], "SKIPPED", false),
  ] {
    let released = ready_pr_releases_slot(|s| {
      insert_check(s, "Run CI / check-tools", "SKIPPED");
      for (shard, conclusion) in ["Run CI / check-tools (1)", "Run CI / check-tools (2)"].into_iter().zip(shards) {
        insert_check(s, shard, conclusion);
      }
      insert_check(s, "Run CI / check-tools-gate", gate);
      for shard in ITF_SHARDS {
        insert_check(s, shard, "SUCCESS");
      }
    });
    assert_eq!(released, green, "Ready code PR with check-tools shards {shards:?} and gate {gate}");
  }
  // A Ready run that skips the job itself leaves the same check. Fraktor CI Gate fails then, and
  // that keeps the slot.
  assert!(!ready_pr_releases_slot(|s| {
    insert_check(s, ITF, "SKIPPED");
    s.checks.get_mut("fraktor").unwrap()["conclusion"] = json!("FAILURE");
  }));

  let docs_only = |s: &mut Snapshot| {
    for key in ["fast", "windows", "id"] {
      s.checks.get_mut(key).unwrap()["conclusion"] = json!("SKIPPED");
    }
    s.checks.remove("check");
    insert_check(s, "Run CI / docs-check", "SUCCESS");
    for name in [
      "Run CI / check",
      "Run CI / check-tests",
      "Run CI / check-loom",
      "Run CI / check-lints",
      "Run CI / check-lints-build",
      "Run CI / check-tools",
      "Run CI / fast-gates-aislop",
      ITF,
      CACHE,
      QUINT,
    ] {
      insert_check(s, name, "SKIPPED");
    }
  };
  let mut docs_draft = clean();
  docs_only(&mut docs_draft);
  assert!(docs_draft.eligible(), "a docs-only Draft PR skips the three jobs");
  assert!(ready_pr_releases_slot(docs_only), "a docs-only Ready PR skips the three jobs");
}

#[test]
fn ready_only_main_ci_skips_allowed_on_draft_and_docs_but_blocked_on_ready_code() {
  for name in [
    "Run CI / check",
    "Run CI / check-tests",
    "Run CI / check-loom",
    "Run CI / check-lints",
    "Run CI / check-lints-build",
    "Run CI / itf-cache-verify",
  ] {
    let mut draft = clean();
    let mut c = job(name, "Main PR CI");
    c["conclusion"] = json!("SKIPPED");
    draft.checks.insert("split".into(), c);
    assert!(draft.eligible(), "draft skip {name}");

    let mut wrong_wf = clean();
    let mut c = job(name, "other");
    c["conclusion"] = json!("SKIPPED");
    wrong_wf.checks.insert("split".into(), c);
    assert!(!wrong_wf.eligible(), "wrong workflow {name}");

    // On a Ready code PR, a skipped scalar Ready-only Main PR CI job must keep the Ready PR active
    // (not green).
    let mut writes = vec![];
    let mut prs = listing(["1".into(), "2".into()]);
    prs.get_mut("1").unwrap()["isDraft"] = json!(false);
    reconcile(
      prs,
      static_limits("1"),
      true,
      |id| {
        let mut s = clean();
        if id == "1" {
          s.pr["isDraft"] = json!(false);
          s.pr["isInMergeQueue"] = json!(false);
          s.checks.insert("check".into(), job("Run CI / check", "Main PR CI"));
          let mut skipped = job(name, "Main PR CI");
          skipped["conclusion"] = json!("SKIPPED");
          s.checks.insert(if name == "Run CI / check" { "check" } else { "split" }.into(), skipped);
        }
        Ok(s)
      },
      |id| {
        writes.push(id.to_owned());
        Ok(())
      },
    )
    .unwrap();
    assert!(writes.is_empty(), "ready code PR with skipped {name} must occupy a WIP slot");
  }
  // Matrix jobs and unexpanded CI Success tags leave Draft-time SKIPPED remnants under different
  // check names after Ready runs succeed on the same head; once Run CI / check succeeds, they must
  // not occupy a WIP slot.
  for (name, wf) in [
    ("Run CI / check-tests-workspace", "Main PR CI"),
    ("Run CI / itf-mbt", "Main PR CI"),
    ("Run CI / quint (${{ matrix.label }})", "Main PR CI"),
    (workflows_domain::contract::CI_SUCCESS_TAG_NAME, "Lean Verify"),
    (workflows_domain::contract::CI_SUCCESS_TAG_NAME, "PR readiness tests"),
  ] {
    let mut draft = clean();
    let mut c = job(name, wf);
    c["conclusion"] = json!("SKIPPED");
    draft.checks.insert("remnant".into(), c);
    assert!(draft.eligible(), "draft skip {name}");

    let mut wrong_wf = clean();
    let mut c = job(name, "other");
    c["conclusion"] = json!("SKIPPED");
    wrong_wf.checks.insert("remnant".into(), c);
    assert!(!wrong_wf.eligible(), "wrong workflow {name}");

    let mut writes = vec![];
    let mut prs = listing(["1".into(), "2".into()]);
    prs.get_mut("1").unwrap()["isDraft"] = json!(false);
    reconcile(
      prs,
      static_limits("1"),
      true,
      |id| {
        let mut s = clean();
        if id == "1" {
          s.pr["isDraft"] = json!(false);
          s.pr["isInMergeQueue"] = json!(false);
          s.checks.insert("check".into(), job("Run CI / check", "Main PR CI"));
          let mut skipped = job(name, wf);
          skipped["conclusion"] = json!("SKIPPED");
          s.checks.insert("remnant".into(), skipped);
        }
        Ok(s)
      },
      |id| {
        writes.push(id.to_owned());
        Ok(())
      },
    )
    .unwrap();
    assert_eq!(writes, vec!["2"], "green ready PR with Draft-skip remnant {name} must release its WIP slot");
  }
  // Third-party checks without app.slug (matching the READ query) pass when green, but cannot spoof
  // a required gate.
  let mut third_party = clean();
  third_party.checks.insert(
    "cursor".into(),
    json!({"__typename":"CheckRun","name":"Cursor Bugbot","status":"COMPLETED","conclusion":"SUCCESS",
      "checkSuite":{"createdAt":"2026-01-01T00:00:00Z","workflowRun":null}}),
  );
  assert!(third_party.eligible());
  let mut spoofed = clean();
  spoofed.checks.insert(
    "lean".into(),
    json!({"__typename":"CheckRun","name":"Lean Verify Gate","status":"COMPLETED","conclusion":"SUCCESS",
      "checkSuite":{"createdAt":"2026-01-01T00:00:00Z","workflowRun":null}}),
  );
  assert!(!spoofed.eligible());
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScanMutant {
  None,
  ExceedHardMaxReady,
  StarveBehindBlockedReady,
  IgnoreMinFreePrRunners,
  IgnoreOverlapPreference,
}

#[derive(Debug, PartialEq, Eq)]
struct ScanDivergence {
  step: usize,
  action: &'static str,
  field: &'static str,
  expected: Vec<String>,
  actual: Vec<String>,
}

fn expected_scan_writes(scan: &Value) -> Vec<String> {
  let regular_order =
    if scan["overlapMode"] == "first" { [("second", "4"), ("first", "1")] } else { [("first", "1"), ("second", "4")] };
  [("bug", "2"), ("security", "3")]
    .into_iter()
    .chain(regular_order)
    .filter(|(field, _)| scan[*field] == true)
    .map(|(_, id)| id.to_owned())
    .collect()
}

fn run_scan(scan: &Value, mutant: ScanMutant) -> Vec<String> {
  let queued = if scan["queuedOk"].as_bool().unwrap() { Some(scan["queued"].as_u64().unwrap() as u32) } else { None };
  let pr_runners = if scan["runnersOk"].as_bool().unwrap() {
    Some(PrRunnerCounts { online: scan["freeRunners"].as_u64().unwrap() as u32, busy: 0 })
  } else {
    None
  };
  let raw_hard_max_ready =
    if mutant == ScanMutant::ExceedHardMaxReady { "99" } else { scan["hardRaw"].as_str().unwrap() };
  let raw_min_free_pr_runners =
    if mutant == ScanMutant::IgnoreMinFreePrRunners { "" } else { scan["minFreeRaw"].as_str().unwrap() };
  let limits = Limits {
    raw_cap: scan["raw"].as_str().unwrap(),
    raw_boost_max_ready: scan["boostRaw"].as_str().unwrap(),
    raw_target_mq_depth: scan["targetRaw"].as_str().unwrap(),
    raw_hard_max_ready,
    mq_depth: scan["mqDepth"].as_u64().unwrap() as u32,
    raw_max_queued: scan["bpRaw"].as_str().unwrap(),
    queued_heavy_runs: queued,
    raw_min_free_pr_runners,
    pr_runners: if mutant == ScanMutant::IgnoreMinFreePrRunners { None } else { pr_runners },
    raw_required_reviewers: "",
  };
  let ready = match (mutant, scan["ready"].as_str().unwrap()) {
    | (ScanMutant::StarveBehindBlockedReady, "conflicting" | "unresolved" | "failed") => "pending",
    | (_, r) => r,
  };
  let overlap_mode =
    if mutant == ScanMutant::IgnoreOverlapPreference { "none" } else { scan["overlapMode"].as_str().unwrap() };
  let extra_blocked = scan["extraBlocked"].as_u64().unwrap() as usize;
  admissions_with_scenario(limits, ready, extra_blocked, overlap_mode, false)
}

fn matches_scan(scan: &Value) -> bool {
  run_scan(scan, ScanMutant::None) == expected_scan_writes(scan)
}

fn replay_scan_admission(rows: &[Value], mutant: ScanMutant) -> Result<(), ScanDivergence> {
  let field = match mutant {
    | ScanMutant::None => "admission",
    | ScanMutant::ExceedHardMaxReady => "hard_max_ready",
    | ScanMutant::StarveBehindBlockedReady => "blocked_ready",
    | ScanMutant::IgnoreMinFreePrRunners => "min_free_pr_runners",
    | ScanMutant::IgnoreOverlapPreference => "overlap_mode",
  };
  for (step, row) in rows.iter().enumerate() {
    let scan = &row["admission"];
    let expected = expected_scan_writes(scan);
    let actual = run_scan(scan, mutant);
    if actual != expected {
      let action = if step == 0 { "init" } else { "replay" };
      return Err(ScanDivergence { step, action, field, expected, actual });
    }
  }
  Ok(())
}

fn admissions(raw: &str, ready: &str, older_four: bool) -> Vec<String> {
  admissions_with_scenario(static_limits(raw), ready, 0, "none", older_four)
}

fn files_json(paths: &[&str]) -> Value {
  let nodes: Vec<_> = paths.iter().map(|p| json!({"path": p})).collect();
  json!({"totalCount": nodes.len(), "nodes": nodes})
}

fn admissions_with_scenario(
  limits: Limits<'_>,
  ready: &str,
  extra_blocked: usize,
  overlap_mode: &str,
  older_four: bool,
) -> Vec<String> {
  let labels = ["regular", "Bug", "SECURITY", "regular"];
  let mut writes = vec![];
  let mut ids: Vec<String> = ["4", "3", "2", "1", "5"].into_iter().map(String::from).collect();
  for idx in 0..extra_blocked {
    ids.push((100 + idx).to_string());
  }
  let mut prs = listing(ids);
  for (id, p) in &mut prs {
    let i = id.parse::<usize>().unwrap();
    p["number"] = json!(i);
    if older_four && i == 4 {
      p["createdAt"] = json!("2025-01-01T00:00:00Z");
    }
    if i >= 100 {
      p["isDraft"] = json!(false);
      p["isInMergeQueue"] = json!(false);
      p["mergeable"] = json!("CONFLICTING");
      p["labels"] = json!({"totalCount": 1, "nodes": [{"name": "regular"}]});
      p["files"] = files_json(&["extra-blocked.rs"]);
    } else if i == 5 {
      p["isDraft"] = json!(false);
      p["isInMergeQueue"] = json!(ready == "queue");
      p["labels"] = json!({"totalCount": 1, "nodes": [{"name": ready}]});
      if ready == "conflicting" {
        p["mergeable"] = json!("CONFLICTING");
      } else if ready == "unresolved" {
        p["reviewThreads"] = json!({"totalCount": 1, "nodes": [{"isResolved": false}]});
      } else if ready == "failed" {
        p["commits"] = json!({"nodes":[{"commit":{"statusCheckRollup":{"contexts":{
          "totalCount": 1, "nodes": [{"__typename": "CheckRun", "name": "Run CI / check", "conclusion": "FAILURE"}]
        }}}}]});
      }
      p["files"] = match overlap_mode {
        | "first" | "both" => files_json(&["shared.rs"]),
        | "truncated" => json!({"totalCount": 101, "nodes": [{"path": "shared.rs"}]}),
        | _ => files_json(&["ready-only.rs"]),
      };
    } else {
      p["labels"] = json!({"totalCount": 1, "nodes": [{"name": labels[i - 1]}]});
      p["files"] = match (overlap_mode, i) {
        | ("first", 1) => files_json(&["shared.rs"]),
        | ("first", 4) => files_json(&["disjoint.rs"]),
        | ("both", 1 | 4) => files_json(&["shared.rs"]),
        | ("truncated", 1 | 4) => files_json(&["disjoint.rs"]),
        | (_, n) => files_json(&[match n {
          | 1 => "draft-1.rs",
          | 2 => "draft-2.rs",
          | 3 => "draft-3.rs",
          | _ => "draft-4.rs",
        }]),
      };
    }
  }
  reconcile(
    prs,
    limits,
    true,
    |id| {
      let mut s = clean();
      if id == "5" {
        assert!(!matches!(ready, "queue" | "bug" | "security"));
        if ready == "incomplete" {
          return Err(Failure::Skip);
        }
        s.pr["isDraft"] = json!(false);
        s.pr["isInMergeQueue"] = json!(false);
        let mut check = job("Run CI / check", "Main PR CI");
        match ready {
          | "docs" => {
            s.checks.insert("docs-check".into(), job("Run CI / docs-check", "Main PR CI"));
            check["conclusion"] = json!("SKIPPED");
          },
          | "pending" => check["status"] = json!("IN_PROGRESS"),
          | "skipped" => check["conclusion"] = json!("SKIPPED"),
          | "stale" => s.pr["headRefOid"] = json!("other"),
          | "conflicting" => s.pr["mergeable"] = json!("CONFLICTING"),
          | "unresolved" => {
            s.threads.insert("t1".into(), json!({"id": "t1", "isResolved": false}));
          },
          | "failed" => check["conclusion"] = json!("FAILURE"),
          | "ready-veil-paired" => {
            let mut veil = job("Veil spec checks", "Lean Verify");
            veil["conclusion"] = json!("SKIPPED");
            s.checks.insert("veil".into(), veil);
            for (key, wf) in [("tag-lean", "Lean Verify"), ("tag-readiness", "PR readiness tests")] {
              let mut tag = job(workflows_domain::contract::CI_SUCCESS_TAG_NAME, wf);
              tag["conclusion"] = json!("SKIPPED");
              s.checks.insert(key.into(), tag);
            }
          },
          | "ready-expanded-tag" => {
            let mut tag = job("CI Success tag #42", "Lean Verify");
            tag["conclusion"] = json!("SKIPPED");
            s.checks.insert("tag-expanded".into(), tag);
          },
          | "ready-veil-wrong-wf" => {
            let mut veil = job("Veil spec checks", "PR readiness tests");
            veil["conclusion"] = json!("SKIPPED");
            s.checks.insert("veil".into(), veil);
          },
          | "ready-unexpanded-dup" => {
            for key in ["tag-1", "tag-2"] {
              let mut tag = job(workflows_domain::contract::CI_SUCCESS_TAG_NAME, "Lean Verify");
              tag["conclusion"] = json!("SKIPPED");
              s.checks.insert(key.into(), tag);
            }
          },
          | _ => (),
        }
        s.checks.insert("check".into(), check);
        return Ok(s);
      }
      let label = labels[id.parse::<usize>().unwrap() - 1];
      s.labels.insert("label".into(), json!({"name": label}));
      Ok(s)
    },
    |id| {
      writes.push(id.to_owned());
      Ok(())
    },
  )
  .unwrap();
  writes
}

#[test]
fn admission_limits() {
  for raw in ["0", "bad", "-1", "+1", "1.5", " 1", "4294967296"] {
    assert_eq!(admissions(raw, "clean", false), ["2", "3"], "{raw}");
  }
  for ready in ["incomplete", "skipped", "stale", "pending"] {
    assert_eq!(admissions("1", ready, false), ["2", "3"], "{ready}");
  }
  assert_eq!(admissions("1", "docs", false), ["2", "3", "1"]);
  assert_eq!(admissions("1", "clean", true), ["2", "3", "4"]);
}

#[test]
fn incomplete_inventory_prevents_writes_and_shadow_never_mutates() {
  let mut prs = listing(["1".into(), "2".into()]);
  prs.get_mut("2").unwrap()["labels"]["totalCount"] = json!(2);
  assert_eq!(
    reconcile(prs, static_limits("1"), true, |_| Ok(clean()), |_| panic!()),
    Err(Failure::Stop("inventory", "incomplete labels"))
  );
  let prs = listing(["1".into(), "2".into()]);
  let mut reads = 0;
  reconcile(
    prs,
    static_limits("1"),
    false,
    |_| {
      reads += 1;
      Ok(clean())
    },
    |_| panic!(),
  )
  .unwrap();
  assert_eq!(reads, 2);
}

#[test]
fn incomplete_label_pages_isolate_drafts_and_reserve_ready_slots() {
  for draft in [false, true] {
    let mut prs = listing(["1".into(), "2".into(), "3".into()]);
    let large = prs.get_mut("1").unwrap();
    large["isDraft"] = json!(draft);
    large["labels"] = json!({"totalCount":101,"nodes":vec![json!({"name":"other"});100]});
    let mut writes = Vec::new();
    let result = reconcile(
      prs,
      static_limits("2"),
      true,
      |id| if id == "1" { Err(Failure::Skip) } else { Ok(clean()) },
      |id| {
        writes.push(id.to_owned());
        Ok(())
      },
    );
    assert_eq!(result, Ok(()), "draft={draft}");
    assert_eq!(writes, if draft { vec!["2", "3"] } else { vec!["2"] });
  }
}

#[test]
fn missing_required_gate_reserves_capacity_without_a_detail_request() {
  let mut prs = listing(["1".into(), "2".into()]);
  let ready = prs.get_mut("1").unwrap();
  ready["isDraft"] = json!(false);
  ready["commits"] = json!({"nodes":[{"commit":{"statusCheckRollup":{"contexts":{
    "totalCount":2,"nodes":[{"name":"Run CI / check"},{"name":"Docs CI Gate"}]
  }}}}]});
  let mut reads = Vec::new();
  reconcile(
    prs,
    static_limits("1"),
    true,
    |id| {
      reads.push(id.to_owned());
      Ok(clean())
    },
    |_| panic!("busy Ready PR must reserve the slot"),
  )
  .unwrap();
  assert!(reads.is_empty());
}

#[test]
fn partial_or_potentially_green_inventory_retains_fatal_detail_errors() {
  let names: Vec<_> = clean().checks.into_values().map(|c| json!({"name":c["name"]})).collect();
  for contexts in [
    json!({"totalCount":names.len(),"nodes":names}),
    json!({"totalCount":101,"nodes":vec![json!({"name":"other"});100]}),
  ] {
    let mut prs = listing(["1".into()]);
    let ready = prs.get_mut("1").unwrap();
    ready["isDraft"] = json!(false);
    ready["commits"] = json!({"nodes":[{"commit":{"statusCheckRollup":{"contexts":contexts}}}]});
    let result = reconcile(prs, static_limits("1"), false, |_| Err(Failure::Stop("read", "FORBIDDEN")), |_| panic!());
    assert_eq!(result, Err(Failure::Stop("read", "FORBIDDEN")));
  }
}

#[test]
fn shadow_stop_identifies_missing_credentials_without_echoing_input() {
  let out = std::process::Command::new(env!("CARGO_BIN_EXE_draft-ready"))
    .env("AUTO_READY_MODE", "shadow")
    .env_remove("DRAFT_READY_READ_TOKEN")
    .env_remove("DRAFT_READY_WRITE_TOKEN")
    .env("DRAFT_READY_MAX_ACTIVE_READY", "sentinel-never-print")
    .output()
    .unwrap();
  assert!(!out.status.success());
  assert_eq!(String::from_utf8(out.stderr).unwrap().trim(), "draft-ready: credentials: missing read credential");
}

#[cfg(unix)]
mod cli {
  use std::{env::temp_dir, fs, path::Path, process::Command};

  use serde_json::{json, Value};

  use draft_ready::HEAVY_WORKFLOW_PATHS;

  use super::{clean, listing, max_queued_setting, min_free_setting, queued_fixture, runners_fixture, trace};

  /// The committed stand-in for `timeout`, which starts `gh`. A test must not run a file it has
  /// just written: a child that another test forks at that moment can hold it open for writing
  /// (`ETXTBSY`, #2255). The answers of one test are data files in its working directory.
  const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/draft-ready-stubs");

  fn page(nodes: Vec<Value>) -> Value {
    json!({"totalCount":nodes.len(),"nodes":nodes,"pageInfo":{"hasNextPage":false}})
  }

  fn fixtures(dir: &Path, fault: &str) {
    let mut prs = listing(["1".into(), "2".into()]);
    for (id, pr) in &mut prs {
      pr["id"] = json!(id);
      let snapshot = clean();
      let mut detail = snapshot.pr;
      detail["id"] = json!(id);
      detail["labels"] = page(vec![]);
      detail["reviewThreads"] = page(vec![]);
      let checks = snapshot
        .checks
        .into_iter()
        .map(|(key, mut check)| {
          check["id"] = json!(key);
          check
        })
        .collect();
      detail["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"] = page(checks);
      let mut response = json!({"data":{"node":detail}});
      if id == "1" {
        match fault {
          | "partial" => response["errors"] = json!([{"type":"FORBIDDEN"}]),
          | "path" => {
            response = json!({"data":{"node":null},"errors":[{"extensions":{"code":"FORBIDDEN"},"path":["node","timelineItems"]}]})
          },
          | "global" | "zero" | "backpressure" | "bad-bp" | "bad-queued" | "runner-headroom" | "bad-min-free"
          | "bad-runners" => response = json!({"errors":[{"type":"FORBIDDEN"}]}),
          | "clean" => (),
          | _ => panic!("unknown fault"),
        }
      }
      fs::write(dir.join(id), response.to_string()).unwrap();
    }
    let list = json!({"data":{"repository":{
      "mergeQueue":{"entries":{"totalCount":0}},
      "pullRequests":page(prs.into_values().collect())
    }}});
    fs::write(dir.join("list"), list.to_string()).unwrap();
    write_queued(dir, fault);
    fs::write(dir.join("runners-1"), runners_fixture(fault).to_string()).unwrap();
  }

  fn write_queued(dir: &Path, fault: &str) {
    for workflow in HEAVY_WORKFLOW_PATHS {
      let file = workflow.rsplit('/').next().unwrap();
      fs::write(dir.join(format!("queued-{file}-1")), queued_fixture(fault, workflow).to_string()).unwrap();
    }
  }

  /// The first page of a workflow with `total` queued runs, `listed` of them on the page.
  fn queued_runs(file: &str, listed: u64, total: u64) -> String {
    let path = format!(".github/workflows/{file}");
    let runs: Vec<_> = (0..listed).map(|id| json!({"id": id, "path": path, "event": "pull_request"})).collect();
    json!({"total_count": total, "workflow_runs": runs}).to_string()
  }

  fn queued_calls(calls: &str) -> Vec<&str> {
    calls.lines().filter_map(|line| line.strip_prefix("queued ")).collect()
  }

  /// One poll that finds at most one page of queued runs per workflow.
  const ONE_POLL: [&str; 4] = ["main-pr-ci.yml 1", "ci.yml 1", "lean-verify.yml 1", "quint-verify.yml 1"];

  fn label_pr_2_as_bug(dir: &Path) {
    let mut list: Value = serde_json::from_str(&fs::read_to_string(dir.join("list")).unwrap()).unwrap();
    for node in list["data"]["repository"]["pullRequests"]["nodes"].as_array_mut().unwrap() {
      if node["id"] == "2" {
        node["labels"] = json!({"totalCount": 1, "nodes": [{"name": "bug"}]});
      }
    }
    fs::write(dir.join("list"), list.to_string()).unwrap();
    let mut pr2: Value = serde_json::from_str(&fs::read_to_string(dir.join("2")).unwrap()).unwrap();
    pr2["data"]["node"]["labels"] = page(vec![json!({"id": "bug", "name": "bug"})]);
    fs::write(dir.join("2"), pr2.to_string()).unwrap();
  }

  fn reset_calls(dir: &Path) {
    if dir.join("written").exists() {
      fs::remove_file(dir.join("written")).unwrap();
    }
    fs::write(dir.join("calls"), "").unwrap();
  }

  fn observe(dir: &Path, fault: &str, response: &str) -> Value {
    fixtures(dir, response);
    reset_calls(dir);
    let max_queued = max_queued_setting(response);
    let min_free = min_free_setting(response);
    let out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", if response == "zero" { "0" } else { "1" })
      .env("DRAFT_READY_MAX_QUEUED_RUNS", max_queued)
      .env("DRAFT_READY_MIN_FREE_PR_RUNNERS", min_free)
      .output()
      .unwrap();
    let calls = fs::read_to_string(dir.join("calls")).unwrap();
    let polled = match response {
      | "backpressure" => &ONE_POLL[..],
      | "bad-queued" => &ONE_POLL[..1],
      | _ => &[],
    };
    assert_eq!(queued_calls(&calls), polled);
    let runner_calls = calls.lines().filter(|s| s.starts_with("runners ")).count();
    assert_eq!(runner_calls, usize::from(matches!(response, "runner-headroom" | "bad-runners")));
    let writes: Vec<_> = calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert!(writes.len() <= 1);
    let expect_fail = matches!(response, "global" | "bad-queued" | "bad-runners");
    assert_eq!(out.status.code(), Some(if expect_fail { 1 } else { 0 }), "{out:?}");
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    if matches!(response, "backpressure" | "runner-headroom") {
      assert!(stdout.contains(r#""verdict":"defer:backpressure""#), "missing backpressure verdict: {stdout}");
    } else if matches!(response, "bad-bp" | "bad-min-free") {
      assert!(stdout.contains(r#""verdict":"defer:invalid-cap""#), "missing invalid-cap verdict: {stdout}");
    } else if response == "bad-queued" {
      assert!(
        stderr.contains("draft-ready: queued-runs: invalid total_count"),
        "unexpected stderr for bad-queued: {stderr}"
      );
    } else if response == "bad-runners" {
      assert!(
        stderr.contains("draft-ready: pr-runners: incomplete runner pages"),
        "unexpected stderr for bad-runners: {stderr}"
      );
    }
    json!({"fault":fault,"aborted":!out.status.success(),"reads":calls.lines().filter(|s| *s=="read").count(),
    "promoted":writes.first().map_or(0,|id|id.parse::<usize>().unwrap())})
  }

  pub(super) fn check(negative: bool) {
    let dir = temp_dir().join(format!("draft-ready-{}-{negative}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    for row in trace(include_str!("decisions.json")) {
      let expected = &row["detail"];
      let fault = expected["fault"].as_str().unwrap();
      let actual = observe(&dir, fault, fault);
      assert_eq!(&actual, expected);
      if negative && matches!(fault, "zero" | "partial" | "path") {
        // Simulate accepting a denied snapshot or spending a nonexistent slot.
        let promoted = observe(&dir, fault, "clean");
        assert_eq!(promoted["promoted"], 1);
        assert_ne!(&promoted, expected);
        let aborted = observe(&dir, fault, "global");
        assert_eq!(aborted["aborted"], true);
        assert_ne!(&aborted, expected);
      }
    }
    fs::remove_dir_all(dir).unwrap();
  }

  #[test]
  fn cli_retries_an_empty_queued_page_and_promotes_from_the_fresh_count() {
    let dir = temp_dir().join(format!("draft-ready-queued-retry-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");
    reset_calls(&dir);
    fs::write(dir.join("queued-ci.yml-1-first"), r#"{"total_count":19,"workflow_runs":[]}"#).unwrap();
    fs::write(dir.join("queued-ci.yml-1"), queued_runs("ci.yml", 1, 1)).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
      .env("DRAFT_READY_MAX_QUEUED_RUNS", "1")
      .output()
      .unwrap();
    let calls = fs::read_to_string(dir.join("calls")).unwrap();
    fs::remove_dir_all(dir).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(0), "queued-runs recovery should exit successfully: {stderr}");
    assert!(stderr.contains("queued-runs: retrying incomplete queued runs after 1000 ms"), "{stderr}");
    assert_eq!(
      queued_calls(&calls),
      ["main-pr-ci.yml 1", "ci.yml 1", "ci.yml 1", "lean-verify.yml 1", "quint-verify.yml 1"],
      "only the inconsistent page is read again"
    );
    assert!(calls.lines().any(|line| line == "write 1"), "the fresh count should allow the first promotion");
  }

  #[test]
  fn disabled_or_invalid_backpressure_bypasses_queued_runs_even_on_bad_queue_payload() {
    let dir = temp_dir().join(format!("draft-ready-disabled-bp-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");
    // Override PR 2 to carry the exempt `bug` label and poison the queued-runs payload.
    label_pr_2_as_bug(&dir);
    write_queued(&dir, "bad-queued");

    for (mode_name, env_val, expected_writes) in
      [("unset", None, vec!["2", "1"]), ("empty", Some(""), vec!["2", "1"]), ("invalid", Some("bad"), vec!["2"])]
    {
      fs::write(dir.join("calls"), "").unwrap();
      let mut cmd = Command::new(env!("CARGO_BIN_EXE_draft-ready"));
      cmd
        .current_dir(&dir)
        .env_clear()
        .env("PATH", STUBS)
        .env("DRAFT_READY_READ_TOKEN", "reader")
        .env("DRAFT_READY_WRITE_TOKEN", "writer")
        .env("AUTO_READY_MODE", "act")
        .env("DRAFT_READY_MAX_ACTIVE_READY", "1");
      if let Some(val) = env_val {
        cmd.env("DRAFT_READY_MAX_QUEUED_RUNS", val);
      }
      let out = cmd.output().unwrap();
      assert_eq!(out.status.code(), Some(0), "{mode_name}: {out:?}");
      let calls = fs::read_to_string(dir.join("calls")).unwrap();
      assert!(queued_calls(&calls).is_empty(), "{mode_name} must bypass queued-runs");
      let writes: Vec<_> = calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
      assert_eq!(writes, expected_writes, "{mode_name}");
      if mode_name == "invalid" {
        let stdout = String::from_utf8(out.stdout).unwrap();
        assert!(stdout.contains(r#""verdict":"defer:invalid-cap""#), "{stdout}");
      }
    }
    fs::remove_dir_all(dir).unwrap();
  }
  #[test]
  fn exempt_draft_promotes_and_regular_defers_when_queued_runs_fails() {
    let dir = temp_dir().join(format!("draft-ready-exempt-queued-err-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");
    // Give PR 2 the exempt `bug` label while PR 1 stays regular, and poison queued-runs payload.
    label_pr_2_as_bug(&dir);
    write_queued(&dir, "bad-queued");
    fs::write(dir.join("calls"), "").unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "2")
      .env("DRAFT_READY_MAX_QUEUED_RUNS", "1")
      .output()
      .unwrap();
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert_eq!(queued_calls(&calls), ONE_POLL[..1]);
    let writes: Vec<_> = calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(writes, vec!["2"], "exempt bug draft must promote even when queued-runs fails");
    assert_eq!(calls.lines().filter(|s| *s == "read").count(), 2, "regular draft must not spend detail reads");
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains(r#""verdict":"promote:out-of-quota""#), "{stdout}");
    assert!(stdout.contains(r#""verdict":"defer:backpressure""#), "{stdout}");
    assert!(stdout.contains(r#""queued_heavy_runs":null"#), "{stdout}");
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("draft-ready: queued-runs: invalid total_count"), "{stderr}");
    fs::remove_dir_all(dir).unwrap();
  }

  /// Runs one tick on clean Drafts, of which PR 2 is exempt, and returns the exit code, the writes,
  /// the calls, stdout and stderr.
  fn tick_with_queue(name: &str, prepare: impl FnOnce(&Path)) -> (Option<i32>, Vec<String>, String, String, String) {
    let dir = temp_dir().join(format!("draft-ready-{name}-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");
    label_pr_2_as_bug(&dir);
    reset_calls(&dir);
    prepare(&dir);
    let out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "5")
      .env("DRAFT_READY_MAX_QUEUED_RUNS", "139")
      .output()
      .unwrap();
    let calls = fs::read_to_string(dir.join("calls")).unwrap();
    fs::remove_dir_all(dir).unwrap();
    let writes = calls.lines().filter_map(|line| line.strip_prefix("write ")).map(String::from).collect();
    let stdout = String::from_utf8(out.stdout).unwrap();
    (out.status.code(), writes, calls, stdout, String::from_utf8(out.stderr).unwrap())
  }

  #[test]
  fn queued_runs_on_later_pages_count_against_the_limit() {
    for (left, writes) in [(39, vec!["2", "1"]), (40, vec!["2"])] {
      let (code, promoted, calls, stdout, stderr) = tick_with_queue(&format!("pages-{left}"), |dir| {
        fs::write(dir.join("queued-ci.yml-1"), queued_runs("ci.yml", 100, 100 + left)).unwrap();
        let mut second: Value = serde_json::from_str(&queued_runs("ci.yml", left, 100 + left)).unwrap();
        for run in second["workflow_runs"].as_array_mut().unwrap() {
          run["id"] = json!(run["id"].as_u64().unwrap() + 100);
        }
        fs::write(dir.join("queued-ci.yml-2"), second.to_string()).unwrap();
      });
      assert_eq!(code, Some(0), "{stderr}");
      assert_eq!(promoted, writes, "{} queued runs against a limit of 139", 100 + left);
      assert!(stdout.contains(&format!(r#""queued_heavy_runs":{}"#, 100 + left)), "{stdout}");
      let polled = queued_calls(&calls);
      assert_eq!(polled[..5], ["main-pr-ci.yml 1", "ci.yml 1", "ci.yml 2", "lean-verify.yml 1", "quint-verify.yml 1"]);
    }
  }

  #[test]
  fn a_queue_beyond_the_page_bound_holds_regular_drafts_and_exits_successfully() {
    let (code, promoted, calls, stdout, stderr) = tick_with_queue("congestion", |dir| {
      fs::write(dir.join("queued-ci.yml-1"), queued_runs("ci.yml", 100, 501)).unwrap();
    });
    assert_eq!(code, Some(0), "congestion is no failure: {stderr}");
    assert_eq!(promoted, ["2"], "only the exempt Draft may pass");
    assert_eq!(queued_calls(&calls), ONE_POLL[..2]);
    assert!(stdout.contains(r#""backpressured":true"#), "{stdout}");
    assert!(stdout.contains(r#""queued_heavy_runs":null"#), "{stdout}");
    assert!(stdout.contains(r#""verdict":"defer:backpressure""#), "{stdout}");
    assert!(stderr.contains("holding regular promotions: cannot count the queued runs of .github/workflows/ci.yml"));
  }

  #[test]
  fn a_failed_or_broken_read_of_the_queued_runs_still_fails_the_run() {
    for (name, file, body, reason) in [
      ("auth", "queued-err", "gh: Bad credentials (HTTP 401)", "HTTP 401"),
      ("missing", "queued-err", "gh: Not Found (HTTP 404)", "REST request failed"),
      ("json", "queued-ci.yml-1", "<html>", "invalid JSON response"),
      ("count", "queued-ci.yml-1", r#"{"workflow_runs":[]}"#, "invalid total_count"),
    ] {
      let (code, promoted, _, stdout, stderr) = tick_with_queue(name, |dir| fs::write(dir.join(file), body).unwrap());
      assert_eq!(code, Some(1), "{name}: {stderr}");
      assert_eq!(promoted, ["2"], "{name}: only the exempt Draft may pass");
      assert!(stdout.contains(r#""verdict":"defer:backpressure""#), "{name}: {stdout}");
      assert!(stderr.contains(&format!("draft-ready: queued-runs: {reason}")), "{name}: {stderr}");
    }
  }

  #[test]
  fn max_queued_zero_promotes_at_most_one_regular_draft_per_reconcile_tick() {
    let dir = temp_dir().join(format!("draft-ready-bp-pacing-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");
    fs::write(dir.join("calls"), "").unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "5")
      .env("DRAFT_READY_MAX_QUEUED_RUNS", "0")
      .output()
      .unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let calls = fs::read_to_string(dir.join("calls")).unwrap();
    let writes: Vec<_> = calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(writes, vec!["1"], "max_queued=0 must promote at most 1 regular draft per tick");
    assert_eq!(
      calls.lines().filter(|s| *s == "read").count(),
      2,
      "second regular draft must defer without detail reads"
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains(r#""verdict":"promote:within-cap""#), "{stdout}");
    assert!(stdout.contains(r#""verdict":"defer:backpressure""#), "{stdout}");
    fs::remove_dir_all(dir).unwrap();
  }

  #[test]
  fn pull_boost_expands_ready_cap_on_empty_mq_and_cruises_at_target() {
    let dir = temp_dir().join(format!("draft-ready-pull-boost-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");
    for (case_name, mq_json, expected_writes, expected_cap) in [
      ("null_mq_boosts", json!(null), vec!["1", "2"], r#""effective_cap":3"#),
      ("low_mq_boosts", json!({"entries": {"totalCount": 0}}), vec!["1", "2"], r#""effective_cap":3"#),
      ("target_mq_cruises", json!({"entries": {"totalCount": 2}}), vec!["1"], r#""effective_cap":1"#),
    ] {
      let mut list: Value = serde_json::from_str(&fs::read_to_string(dir.join("list")).unwrap()).unwrap();
      list["data"]["repository"]["mergeQueue"] = mq_json;
      fs::write(dir.join("list"), list.to_string()).unwrap();
      fs::write(dir.join("calls"), "").unwrap();

      let out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
        .current_dir(&dir)
        .env_clear()
        .env("PATH", STUBS)
        .env("DRAFT_READY_READ_TOKEN", "reader")
        .env("DRAFT_READY_WRITE_TOKEN", "writer")
        .env("AUTO_READY_MODE", "act")
        .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
        .env("DRAFT_READY_BOOST_MAX_READY", "3")
        .env("DRAFT_READY_TARGET_MQ_DEPTH", "2")
        .output()
        .unwrap();
      assert_eq!(out.status.code(), Some(0), "{case_name}: {out:?}");
      let calls = fs::read_to_string(dir.join("calls")).unwrap();
      let writes: Vec<_> = calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
      assert_eq!(writes, expected_writes, "{case_name}");
      let stdout = String::from_utf8(out.stdout).unwrap();
      assert!(stdout.contains(expected_cap), "{case_name}: {stdout}");
    }
    fs::remove_dir_all(dir).unwrap();
  }

  #[test]
  fn runner_headroom_paginates_paces_and_preserves_exempt_on_403() {
    let dir = temp_dir().join(format!("draft-ready-runner-headroom-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");

    // Build 2 pages: 100 runners on page 1 (1 online free fraktor-pr + 99 fraktor-mq) and
    // 1 online free fraktor-pr runner on page 2 -> total 2 free fraktor-pr runners.
    let mut p1 = Vec::with_capacity(100);
    for id in 1..=100u64 {
      let label = if id == 1 { "fraktor-pr" } else { "fraktor-mq" };
      p1.push(json!({"id": id, "status": "online", "busy": false, "labels": [{"name": label}]}));
    }
    let p2 = vec![json!({"id": 101, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]})];
    fs::write(dir.join("runners-1"), json!({"total_count": 101, "runners": p1}).to_string()).unwrap();
    fs::write(dir.join("runners-2"), json!({"total_count": 101, "runners": p2}).to_string()).unwrap();
    reset_calls(&dir);

    // At threshold: min_free=2 with free=2 defers all regular drafts so reserve is never breached.
    let at_threshold = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("DRAFT_READY_RUNNERS_TOKEN", "runners-reader")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
      .env("DRAFT_READY_BOOST_MAX_READY", "4")
      .env("DRAFT_READY_TARGET_MQ_DEPTH", "3")
      .env("DRAFT_READY_MIN_FREE_PR_RUNNERS", "2")
      .output()
      .unwrap();
    assert_eq!(at_threshold.status.code(), Some(0), "{at_threshold:?}");
    let threshold_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert_eq!(
      threshold_calls.lines().filter(|s| s.starts_with("runners ")).collect::<Vec<_>>(),
      vec!["runners 1", "runners 2"]
    );
    let threshold_writes: Vec<_> = threshold_calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert!(threshold_writes.is_empty(), "free=2 with min_free=2 must not breach reserve: {threshold_writes:?}");
    assert_eq!(threshold_calls.lines().filter(|s| *s == "read").count(), 0);
    let threshold_stdout = String::from_utf8(at_threshold.stdout).unwrap();
    assert!(threshold_stdout.contains(r#""online_pr_runners":2"#), "{threshold_stdout}");
    assert!(threshold_stdout.contains(r#""free_pr_runners":2"#), "{threshold_stdout}");
    assert!(threshold_stdout.contains(r#""verdict":"defer:backpressure""#), "{threshold_stdout}");

    // Above threshold: 3 free fraktor-pr runners with min_free=2 promotes at most 1 regular draft
    // per reconcile pass and defers the 2nd with Backpressure without oversubscribing.
    let p2_three = vec![
      json!({"id": 101, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}),
      json!({"id": 102, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}),
    ];
    fs::write(dir.join("runners-1"), json!({"total_count": 102, "runners": p1}).to_string()).unwrap();
    fs::write(dir.join("runners-2"), json!({"total_count": 102, "runners": p2_three}).to_string()).unwrap();
    reset_calls(&dir);

    let out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("DRAFT_READY_RUNNERS_TOKEN", "runners-reader")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
      .env("DRAFT_READY_BOOST_MAX_READY", "4")
      .env("DRAFT_READY_TARGET_MQ_DEPTH", "3")
      .env("DRAFT_READY_MIN_FREE_PR_RUNNERS", "2")
      .output()
      .unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert_eq!(calls.lines().filter(|s| s.starts_with("runners ")).collect::<Vec<_>>(), vec!["runners 1", "runners 2"]);
    let writes: Vec<_> = calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(writes, vec!["1"], "free=3 with min_free=2 must promote 1 regular draft and pace 2nd");
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains(r#""online_pr_runners":3"#), "{stdout}");
    assert!(stdout.contains(r#""free_pr_runners":3"#), "{stdout}");
    assert!(stdout.contains(r#""verdict":"promote:within-cap""#), "{stdout}");
    assert!(stdout.contains(r#""verdict":"defer:backpressure""#), "{stdout}");

    // Now simulate HTTP 403 on /actions/runners with PR 2 marked `bug` (exempt):
    // exempt PR 2 still promotes, regular PR 1 defers with backpressure, exit code 1.
    let mut list: Value = serde_json::from_str(&fs::read_to_string(dir.join("list")).unwrap()).unwrap();
    for node in list["data"]["repository"]["pullRequests"]["nodes"].as_array_mut().unwrap() {
      if node["id"] == "2" {
        node["labels"] = json!({"totalCount": 1, "nodes": [{"name": "bug"}]});
      }
    }
    fs::write(dir.join("list"), list.to_string()).unwrap();
    let mut pr2: Value = serde_json::from_str(&fs::read_to_string(dir.join("2")).unwrap()).unwrap();
    pr2["data"]["node"]["labels"] = page(vec![json!({"id": "bug", "name": "bug"})]);
    fs::write(dir.join("2"), pr2.to_string()).unwrap();
    fs::write(dir.join("runners-err"), "gh: Resource not accessible by integration (HTTP 403)\n").unwrap();
    fs::write(dir.join("calls"), "").unwrap();

    let denied = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "2")
      .env("DRAFT_READY_MIN_FREE_PR_RUNNERS", "2")
      .output()
      .unwrap();
    assert_eq!(denied.status.code(), Some(1), "{denied:?}");
    let denied_calls = fs::read_to_string(dir.join("calls")).unwrap();
    let denied_writes: Vec<_> = denied_calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(denied_writes, vec!["2"], "exempt bug draft must promote when /actions/runners returns 403");
    assert_eq!(denied_calls.lines().filter(|s| *s == "read").count(), 2, "regular draft must spend 0 detail reads");
    let denied_stdout = String::from_utf8(denied.stdout).unwrap();
    assert!(denied_stdout.contains(r#""verdict":"promote:out-of-quota""#), "{denied_stdout}");
    assert!(denied_stdout.contains(r#""verdict":"defer:backpressure""#), "{denied_stdout}");
    assert!(denied_stdout.contains(r#""free_pr_runners":null"#), "{denied_stdout}");
    let denied_stderr = String::from_utf8(denied.stderr).unwrap();
    assert!(denied_stderr.contains("draft-ready: pr-runners: HTTP 403"), "{denied_stderr}");

    // Unset/empty/invalid DRAFT_READY_MIN_FREE_PR_RUNNERS must bypass /actions/runners entirely.
    for (mode_name, env_val, expected_writes) in
      [("unset", None, vec!["2", "1"]), ("empty", Some(""), vec!["2", "1"]), ("invalid", Some("bad"), vec!["2"])]
    {
      fs::write(dir.join("calls"), "").unwrap();
      let mut cmd = Command::new(env!("CARGO_BIN_EXE_draft-ready"));
      cmd
        .current_dir(&dir)
        .env_clear()
        .env("PATH", STUBS)
        .env("DRAFT_READY_READ_TOKEN", "reader")
        .env("DRAFT_READY_WRITE_TOKEN", "writer")
        .env("AUTO_READY_MODE", "act")
        .env("DRAFT_READY_MAX_ACTIVE_READY", "1");
      if let Some(val) = env_val {
        cmd.env("DRAFT_READY_MIN_FREE_PR_RUNNERS", val);
      }
      let out = cmd.output().unwrap();
      assert_eq!(out.status.code(), Some(0), "{mode_name}: {out:?}");
      let calls = fs::read_to_string(dir.join("calls")).unwrap();
      assert_eq!(
        calls.lines().filter(|s| s.starts_with("runners ")).count(),
        0,
        "{mode_name} must bypass /actions/runners"
      );
      let writes: Vec<_> = calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
      assert_eq!(writes, expected_writes, "{mode_name}");
    }
    fs::remove_dir_all(dir).unwrap();
  }

  #[test]
  fn mid_reconcile_refresh_defers_remaining_drafts_on_mq_recovery_queue_spike_or_runner_drop() {
    let dir = temp_dir().join(format!("draft-ready-live-refresh-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");

    // 1) MQ depth rises from 0 to target=2 after PR 1 promotes: live refresh shrinks cap from 3 to 1
    //    and defers PR 2 with defer:wip-cap without spending detail reads.
    fs::write(
      dir.join("mq-after-write"),
      json!({"data":{"repository":{"mergeQueue":{"entries":{"totalCount":2}}}}}).to_string(),
    )
    .unwrap();
    reset_calls(&dir);
    let mq_out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
      .env("DRAFT_READY_BOOST_MAX_READY", "3")
      .env("DRAFT_READY_TARGET_MQ_DEPTH", "2")
      .output()
      .unwrap();
    assert_eq!(mq_out.status.code(), Some(0), "{mq_out:?}");
    let mq_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert_eq!(mq_calls.lines().filter(|s| *s == "mq-depth").count(), 1);
    let mq_writes: Vec<_> = mq_calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(mq_writes, vec!["1"], "MQ recovery mid-tick must stop PR 2 promotion");
    assert_eq!(mq_calls.lines().filter(|s| *s == "read").count(), 2);
    let mq_stdout = String::from_utf8(mq_out.stdout).unwrap();
    assert!(mq_stdout.contains(r#""verdict":"defer:wip-cap""#), "{mq_stdout}");
    fs::remove_file(dir.join("mq-after-write")).unwrap();

    // 2) External queued runs spike from 0 to 3 (> max_queued=2) after PR 1 promotes: live refresh
    //    defers PR 2 with defer:backpressure.
    fs::write(dir.join("queued-main-pr-ci.yml-1-after-write"), queued_runs("main-pr-ci.yml", 1, 1)).unwrap();
    fs::write(dir.join("queued-lean-verify.yml-1-after-write"), queued_runs("lean-verify.yml", 2, 2)).unwrap();
    reset_calls(&dir);
    let queued_out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "3")
      .env("DRAFT_READY_MAX_QUEUED_RUNS", "2")
      .output()
      .unwrap();
    assert_eq!(queued_out.status.code(), Some(0), "{queued_out:?}");
    let spike_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert_eq!(queued_calls(&spike_calls), [ONE_POLL, ONE_POLL].concat());
    let queued_writes: Vec<_> = spike_calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(queued_writes, vec!["1"], "external queued spike mid-tick must defer PR 2");
    let queued_stdout = String::from_utf8(queued_out.stdout).unwrap();
    assert!(queued_stdout.contains(r#""verdict":"defer:backpressure""#), "{queued_stdout}");
    fs::remove_file(dir.join("queued-main-pr-ci.yml-1-after-write")).unwrap();
    fs::remove_file(dir.join("queued-lean-verify.yml-1-after-write")).unwrap();

    // 3) Exempt PR 2 promotes first while free=3 > min_free=2, then external work drops free runners
    //    to 2 == min_free before regular PR 1 is inspected: live refresh defers PR 1.
    let mut list: Value = serde_json::from_str(&fs::read_to_string(dir.join("list")).unwrap()).unwrap();
    for node in list["data"]["repository"]["pullRequests"]["nodes"].as_array_mut().unwrap() {
      if node["id"] == "2" {
        node["labels"] = json!({"totalCount": 1, "nodes": [{"name": "bug"}]});
      }
    }
    fs::write(dir.join("list"), list.to_string()).unwrap();
    let mut pr2: Value = serde_json::from_str(&fs::read_to_string(dir.join("2")).unwrap()).unwrap();
    pr2["data"]["node"]["labels"] = page(vec![json!({"id": "bug", "name": "bug"})]);
    fs::write(dir.join("2"), pr2.to_string()).unwrap();
    fs::write(
      dir.join("runners-1"),
      json!({
        "total_count": 3,
        "runners": [
          {"id": 1, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]},
          {"id": 2, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]},
          {"id": 3, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}
        ]
      })
      .to_string(),
    )
    .unwrap();
    fs::write(
      dir.join("runners-after-write-1"),
      json!({
        "total_count": 3,
        "runners": [
          {"id": 1, "status": "online", "busy": true, "labels": [{"name": "fraktor-pr"}]},
          {"id": 2, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]},
          {"id": 3, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}
        ]
      })
      .to_string(),
    )
    .unwrap();
    reset_calls(&dir);
    let runner_out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "2")
      .env("DRAFT_READY_MIN_FREE_PR_RUNNERS", "2")
      .output()
      .unwrap();
    assert_eq!(runner_out.status.code(), Some(0), "{runner_out:?}");
    let runner_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert_eq!(runner_calls.lines().filter(|s| s.starts_with("runners ")).count(), 2);
    let runner_writes: Vec<_> = runner_calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(runner_writes, vec!["2"], "runner drop after exempt promotion must defer regular PR 1");
    assert_eq!(runner_calls.lines().filter(|s| *s == "read").count(), 2);
    let runner_stdout = String::from_utf8(runner_out.stdout).unwrap();
    assert!(runner_stdout.contains(r#""verdict":"promote:out-of-quota""#), "{runner_stdout}");
    assert!(runner_stdout.contains(r#""verdict":"defer:backpressure""#), "{runner_stdout}");
    fs::remove_dir_all(dir).unwrap();
  }

  #[test]
  fn mid_reconcile_mq_refresh_failure_defers_regular_and_preserves_exempt() {
    let dir = temp_dir().join(format!("draft-ready-mq-refresh-err-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");
    fs::write(dir.join("mq-err"), "gh: Resource not accessible by integration (HTTP 403)\n").unwrap();

    // base=3, boost=5, target=2: PR 1 promotes, then MQ refresh fails before PR 2.
    // Even though base_cap=3 still has 2 slots left, PR 2 must defer fail-closed with 0 detail reads.
    reset_calls(&dir);
    let regular_out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "3")
      .env("DRAFT_READY_BOOST_MAX_READY", "5")
      .env("DRAFT_READY_TARGET_MQ_DEPTH", "2")
      .output()
      .unwrap();
    assert_eq!(regular_out.status.code(), Some(1), "{regular_out:?}");
    let regular_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert_eq!(regular_calls.lines().filter(|s| *s == "mq-depth").count(), 1);
    let regular_writes: Vec<_> = regular_calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(regular_writes, vec!["1"], "MQ refresh failure must block PR 2 even when base_cap has slots");
    assert_eq!(regular_calls.lines().filter(|s| *s == "read").count(), 2);
    let regular_stdout = String::from_utf8(regular_out.stdout).unwrap();
    assert!(regular_stdout.contains(r#""verdict":"promote:within-cap""#), "{regular_stdout}");
    assert!(regular_stdout.contains(r#""verdict":"defer:backpressure""#), "{regular_stdout}");
    assert!(regular_stdout.contains(r#""remaining_budget":0"#), "{regular_stdout}");
    let regular_stderr = String::from_utf8(regular_out.stderr).unwrap();
    assert!(regular_stderr.contains("draft-ready: mq-depth: HTTP 403"), "{regular_stderr}");

    // With PR 2 marked `bug` (exempt), PR 2 promotes first, MQ refresh fails before regular PR 1,
    // and PR 1 defers fail-closed while PR 2 promotion succeeds.
    let mut list: Value = serde_json::from_str(&fs::read_to_string(dir.join("list")).unwrap()).unwrap();
    for node in list["data"]["repository"]["pullRequests"]["nodes"].as_array_mut().unwrap() {
      if node["id"] == "2" {
        node["labels"] = json!({"totalCount": 1, "nodes": [{"name": "bug"}]});
      }
    }
    fs::write(dir.join("list"), list.to_string()).unwrap();
    let mut pr2: Value = serde_json::from_str(&fs::read_to_string(dir.join("2")).unwrap()).unwrap();
    pr2["data"]["node"]["labels"] = page(vec![json!({"id": "bug", "name": "bug"})]);
    fs::write(dir.join("2"), pr2.to_string()).unwrap();

    reset_calls(&dir);
    let exempt_out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "3")
      .env("DRAFT_READY_BOOST_MAX_READY", "5")
      .env("DRAFT_READY_TARGET_MQ_DEPTH", "2")
      .output()
      .unwrap();
    assert_eq!(exempt_out.status.code(), Some(1), "{exempt_out:?}");
    let exempt_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert_eq!(exempt_calls.lines().filter(|s| *s == "mq-depth").count(), 1);
    let exempt_writes: Vec<_> = exempt_calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(
      exempt_writes,
      vec!["2"],
      "exempt bug draft must promote while regular PR 1 defers on MQ refresh failure"
    );
    assert_eq!(exempt_calls.lines().filter(|s| *s == "read").count(), 2);
    let exempt_stdout = String::from_utf8(exempt_out.stdout).unwrap();
    assert!(exempt_stdout.contains(r#""verdict":"promote:out-of-quota""#), "{exempt_stdout}");
    assert!(exempt_stdout.contains(r#""verdict":"defer:backpressure""#), "{exempt_stdout}");
    let exempt_stderr = String::from_utf8(exempt_out.stderr).unwrap();
    assert!(exempt_stderr.contains("draft-ready: mq-depth: HTTP 403"), "{exempt_stderr}");
    fs::remove_dir_all(dir).unwrap();
  }

  #[test]
  fn cli_separates_blocked_ready_respects_hard_max_and_prefers_non_overlapping_drafts() {
    let dir = temp_dir().join(format!("draft-ready-blocked-overlap-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();
    fixtures(&dir, "clean");

    // Add conflicting Ready PR "3" touching shared.rs; Draft "1" (older) touches shared.rs,
    // Draft "2" (newer) touches disjoint.rs. With base_cap=1 and hard_max_ready=2,
    // blocked Ready PR "3" does not starve Draft "2", and disjoint Draft "2" promotes before "1".
    let mut list: Value = serde_json::from_str(&fs::read_to_string(dir.join("list")).unwrap()).unwrap();
    let nodes = list["data"]["repository"]["pullRequests"]["nodes"].as_array_mut().unwrap();
    for node in nodes.iter_mut() {
      if node["id"] == "1" {
        node["createdAt"] = json!("2026-01-01T00:00:00Z");
        node["files"] = json!({"totalCount": 1, "nodes": [{"path": "shared.rs"}]});
      } else if node["id"] == "2" {
        node["createdAt"] = json!("2026-01-02T00:00:00Z");
        node["files"] = json!({"totalCount": 1, "nodes": [{"path": "disjoint.rs"}]});
      }
    }
    nodes.push(json!({
      "id": "3",
      "number": 3,
      "createdAt": "2025-12-01T00:00:00Z",
      "isDraft": false,
      "isInMergeQueue": false,
      "mergeable": "CONFLICTING",
      "labels": {"totalCount": 0, "nodes": []},
      "reviewThreads": {"totalCount": 0, "pageInfo": {"hasNextPage": false}, "nodes": []},
      "files": {"totalCount": 1, "nodes": [{"path": "shared.rs"}]}
    }));
    list["data"]["repository"]["pullRequests"]["totalCount"] = json!(3);
    fs::write(dir.join("list"), list.to_string()).unwrap();
    reset_calls(&dir);

    let out = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
      .env("DRAFT_READY_HARD_MAX_READY", "2")
      .output()
      .unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let calls = fs::read_to_string(dir.join("calls")).unwrap();
    let writes: Vec<_> = calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert_eq!(writes, vec!["2"], "disjoint Draft 2 must promote past blocked Ready PR 3 and overlapping Draft 1");
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains(r#""hard_max_ready":2"#), "{stdout}");
    assert!(stdout.contains(r#""healthy_regular_ready_count":0"#), "{stdout}");
    assert!(stdout.contains(r#""blocked_regular_ready_count":1"#), "{stdout}");
    assert!(stdout.contains(r#""overlaps_ready":false"#), "{stdout}");
    assert!(stdout.contains(r#""verdict":"promote:within-cap""#), "{stdout}");
    assert!(stdout.contains(r#""verdict":"defer:wip-cap""#), "{stdout}");

    // With hard_max_ready=1, blocked Ready PR 3 fills the hard ceiling -> 0 regular promotions.
    reset_calls(&dir);
    let capped = Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(&dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
      .env("DRAFT_READY_HARD_MAX_READY", "1")
      .output()
      .unwrap();
    assert_eq!(capped.status.code(), Some(0), "{capped:?}");
    let capped_calls = fs::read_to_string(dir.join("calls")).unwrap();
    let capped_writes: Vec<_> = capped_calls.lines().filter_map(|line| line.strip_prefix("write ")).collect();
    assert!(capped_writes.is_empty(), "hard_max_ready=1 with 1 blocked Ready PR must defer all regular drafts");
    assert_eq!(capped_calls.lines().filter(|s| *s == "read").count(), 0);
    fs::remove_dir_all(dir).unwrap();
  }

  fn write_paginated_ready_fixture(dir: &Path, page2_unresolved: bool, truncated_read: bool) {
    fixtures(dir, "clean");
    let p1_list: Vec<_> = (0..100).map(|_| json!({"isResolved": true})).collect();
    let p1_read: Vec<_> = (0..100).map(|i| json!({"id": format!("t{i}"), "isResolved": true})).collect();
    let mut list: Value = serde_json::from_str(&fs::read_to_string(dir.join("list")).unwrap()).unwrap();
    let nodes = list["data"]["repository"]["pullRequests"]["nodes"].as_array_mut().unwrap();
    nodes.retain(|node| node["id"] == "1");
    nodes.push(json!({
      "id": "3",
      "number": 3,
      "createdAt": "2025-12-01T00:00:00Z",
      "isDraft": false,
      "isInMergeQueue": false,
      "mergeable": "MERGEABLE",
      "labels": {"totalCount": 0, "nodes": []},
      "reviewThreads": {
        "totalCount": 101,
        "pageInfo": {"hasNextPage": true, "endCursor": "p2"},
        "nodes": p1_list
      },
      "files": {"totalCount": 1, "nodes": [{"path": "ready-only.rs"}]},
      "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {
        "totalCount": 1,
        "nodes": [{"__typename": "CheckRun", "name": "Run CI / fast-gates", "conclusion": "SUCCESS"}]
      }}}}]}
    }));
    list["data"]["repository"]["pullRequests"]["totalCount"] = json!(2);
    fs::write(dir.join("list"), list.to_string()).unwrap();

    let mut pr3_base: Value = serde_json::from_str(&fs::read_to_string(dir.join("1")).unwrap()).unwrap();
    pr3_base["data"]["node"]["id"] = json!("3");
    pr3_base["data"]["node"]["number"] = json!(3);
    pr3_base["data"]["node"]["isDraft"] = json!(false);
    pr3_base["data"]["node"]["isInMergeQueue"] = json!(false);
    pr3_base["data"]["node"]["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"] = page(vec![json!({
      "id": "c1",
      "__typename": "CheckRun",
      "name": "Run CI / check",
      "status": "IN_PROGRESS",
      "conclusion": null,
      "checkSuite": {"workflowRun": {"event": "pull_request", "workflow": {"name": "Main PR CI"}}}
    })]);
    let mut pr3_p1 = pr3_base.clone();
    pr3_p1["data"]["node"]["reviewThreads"] = if truncated_read {
      json!({"totalCount": 101, "nodes": p1_read})
    } else {
      json!({"totalCount": 101, "pageInfo": {"hasNextPage": true, "endCursor": "p2"}, "nodes": p1_read})
    };
    fs::write(dir.join("3"), pr3_p1.to_string()).unwrap();

    let mut pr3_p2 = pr3_base;
    pr3_p2["data"]["node"]["reviewThreads"] = json!({
      "totalCount": 101,
      "pageInfo": {"hasNextPage": false, "endCursor": "p3"},
      "nodes": [{"id": "t100", "isResolved": !page2_unresolved}]
    });
    fs::write(dir.join("3-threads-p2"), pr3_p2.to_string()).unwrap();
    reset_calls(dir);
  }

  fn run_act(dir: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_draft-ready"))
      .current_dir(dir)
      .env_clear()
      .env("PATH", STUBS)
      .env("DRAFT_READY_READ_TOKEN", "reader")
      .env("DRAFT_READY_WRITE_TOKEN", "writer")
      .env("AUTO_READY_MODE", "act")
      .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
      .env("DRAFT_READY_HARD_MAX_READY", "2")
      .output()
      .unwrap()
  }

  #[test]
  fn cli_paginates_ready_review_threads_across_pages_and_fails_closed() {
    let dir = temp_dir().join(format!("draft-ready-thread-pages-{}", std::process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir(&dir).unwrap();

    // 1) Page 2 has an unresolved thread: Ready PR 3 is Blocked even though checks are still pending,
    //    so Draft 1 promotes under base_cap=1, hard_max_ready=2.
    write_paginated_ready_fixture(&dir, true, false);
    let unresolved = run_act(&dir);
    assert_eq!(unresolved.status.code(), Some(0), "{unresolved:?}");
    let unresolved_stdout = String::from_utf8(unresolved.stdout).unwrap();
    assert!(unresolved_stdout.contains(r#""healthy_regular_ready_count":0"#), "{unresolved_stdout}");
    assert!(unresolved_stdout.contains(r#""blocked_regular_ready_count":1"#), "{unresolved_stdout}");
    let unresolved_calls = fs::read_to_string(dir.join("calls")).unwrap();
    let unresolved_writes: Vec<_> = unresolved_calls.lines().filter_map(|l| l.strip_prefix("write ")).collect();
    assert_eq!(unresolved_writes, vec!["1"]);

    // 2) All 101 threads across 2 pages are resolved: Ready PR 3 is Healthy (not falsely Blocked),
    //    so it fills base_cap=1 and defers Draft 1.
    write_paginated_ready_fixture(&dir, false, false);
    let resolved = run_act(&dir);
    assert_eq!(resolved.status.code(), Some(0), "{resolved:?}");
    let resolved_stdout = String::from_utf8(resolved.stdout).unwrap();
    assert!(resolved_stdout.contains(r#""healthy_regular_ready_count":1"#), "{resolved_stdout}");
    assert!(resolved_stdout.contains(r#""blocked_regular_ready_count":0"#), "{resolved_stdout}");
    let resolved_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert!(resolved_calls.lines().all(|l| !l.starts_with("write ")));

    // 3) Truncated/missing pageInfo on Ready PR 3 fails closed as Healthy (never over-promotes).
    write_paginated_ready_fixture(&dir, true, true);
    let truncated = run_act(&dir);
    assert_eq!(truncated.status.code(), Some(0), "{truncated:?}");
    let truncated_stdout = String::from_utf8(truncated.stdout).unwrap();
    assert!(truncated_stdout.contains(r#""healthy_regular_ready_count":1"#), "{truncated_stdout}");
    assert!(truncated_stdout.contains(r#""blocked_regular_ready_count":0"#), "{truncated_stdout}");
    let truncated_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert!(truncated_calls.lines().all(|l| !l.starts_with("write ")));

    // 4) Truncated/missing pageInfo on Draft PR 1 fails closed with defer:incomplete-read.
    fixtures(&dir, "clean");
    let mut pr1: Value = serde_json::from_str(&fs::read_to_string(dir.join("1")).unwrap()).unwrap();
    pr1["data"]["node"]["reviewThreads"] = json!({"totalCount": 101, "nodes": []});
    fs::write(dir.join("1"), pr1.to_string()).unwrap();
    let mut list: Value = serde_json::from_str(&fs::read_to_string(dir.join("list")).unwrap()).unwrap();
    list["data"]["repository"]["pullRequests"]["nodes"].as_array_mut().unwrap().retain(|n| n["id"] == "1");
    list["data"]["repository"]["pullRequests"]["totalCount"] = json!(1);
    fs::write(dir.join("list"), list.to_string()).unwrap();
    reset_calls(&dir);
    let draft_truncated = run_act(&dir);
    assert_eq!(draft_truncated.status.code(), Some(0), "{draft_truncated:?}");
    let draft_stdout = String::from_utf8(draft_truncated.stdout).unwrap();
    assert!(draft_stdout.contains(r#""verdict":"defer:incomplete-read""#), "{draft_stdout}");
    let draft_calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert!(draft_calls.lines().all(|l| !l.starts_with("write ")));

    fs::remove_dir_all(dir).unwrap();
  }
}

#[test]
fn deferred_jobs_only_allow_skips_from_their_own_workflow() {
  for (name, workflow) in [
    ("readiness-tests", "PR readiness tests"),
    ("Requirements trace (changed)", "Requirements trace"),
    ("Ledger domain against the ledger tools", "Ledger Domain Differential"),
  ] {
    let mut s = clean();
    let mut c = job(name, workflow);
    c["conclusion"] = json!("SKIPPED");
    s.checks.insert("deferred".into(), c);
    assert!(s.eligible(), "{name}");
    let c = s.checks.get_mut("deferred").unwrap();
    c["checkSuite"]["workflowRun"]["workflow"]["name"] = json!("other");
    assert!(!s.eligible(), "{name} from other workflow");
    let mut failed = job(name, workflow);
    failed["conclusion"] = json!("FAILURE");
    s.checks.insert("deferred".into(), failed);
    assert!(!s.eligible(), "{name} failure");
  }
}
#[test]
fn blocked_ready_classification_and_hard_max_ready_unit_coverage() {
  // 1) A Ready PR whose older run failed but whose latest rerun is IN_PROGRESS is healthy (not blocked),
  //    so with base_cap=1 it occupies the healthy slot and prevents promoting Draft 2.
  let mut prs = listing(["1".into(), "2".into()]);
  prs.get_mut("1").unwrap()["isDraft"] = json!(false);
  let mut writes = Vec::new();
  reconcile(
    prs,
    static_limits("1"),
    true,
    |id| {
      let mut s = clean();
      if id == "1" {
        s.pr["isDraft"] = json!(false);
        s.pr["isInMergeQueue"] = json!(false);
        let mut old_fail = job("Run CI / check", "Main PR CI");
        old_fail["databaseId"] = json!(1);
        old_fail["conclusion"] = json!("FAILURE");
        let mut rerun_running = job("Run CI / check", "Main PR CI");
        rerun_running["databaseId"] = json!(2);
        rerun_running["status"] = json!("IN_PROGRESS");
        rerun_running["conclusion"] = Value::Null;
        s.checks.insert("check-old".into(), old_fail);
        s.checks.insert("check-new".into(), rerun_running);
      }
      Ok(s)
    },
    |id| {
      writes.push(id.to_owned());
      Ok(())
    },
  )
  .unwrap();
  assert!(writes.is_empty(), "rerun-in-progress Ready PR must count as healthy active");

  // 2) Three blocked Ready PRs (conflicting, unresolved thread, failed StatusContext) with base_cap=2
  //    and hard_max_ready=4 allow promoting 1 clean Draft (total 3+1=4) and defer the 2nd Draft.
  let mut prs = listing(["1".into(), "2".into(), "3".into(), "4".into(), "5".into()]);
  for id in ["1", "2", "3"] {
    let p = prs.get_mut(id).unwrap();
    p["isDraft"] = json!(false);
    p["files"] = files_json(&[if id == "1" { "a.rs" } else { "b.rs" }]);
  }
  prs.get_mut("1").unwrap()["mergeable"] = json!("CONFLICTING");
  prs.get_mut("2").unwrap()["reviewThreads"] = json!({"totalCount": 1, "nodes": [{"isResolved": false}]});
  prs.get_mut("3").unwrap()["commits"] = json!({"nodes":[{"commit":{"statusCheckRollup":{"contexts":{
    "totalCount": 1, "nodes": [{"__typename": "StatusContext", "state": "ERROR"}]
  }}}}]});
  prs.get_mut("4").unwrap()["files"] = files_json(&["c.rs"]);
  prs.get_mut("5").unwrap()["files"] = files_json(&["d.rs"]);
  let mut writes = Vec::new();
  let mut limits = static_limits("2");
  limits.raw_hard_max_ready = "4";
  reconcile(
    prs,
    limits,
    true,
    |id| {
      let mut s = clean();
      if id == "3" {
        s.pr["isDraft"] = json!(false);
        s.pr["isInMergeQueue"] = json!(false);
        s.checks.insert("check".into(), job("Run CI / check", "Main PR CI"));
        s.checks.insert("ext".into(), json!({"__typename": "StatusContext", "context": "ci", "state": "ERROR"}));
      }
      Ok(s)
    },
    |id| {
      writes.push(id.to_owned());
      Ok(())
    },
  )
  .unwrap();
  assert_eq!(writes, vec!["4"], "3 blocked Ready PRs under hard_max_ready=4 must admit exactly 1 Draft");
}

#[test]
fn non_overlapping_draft_selection_respects_mq_ready_files_dynamic_promotions_and_fallbacks() {
  // 1) Even a Ready PR already inside the Merge Queue contributes to ready_files so Drafts touching
  //    its hot file defer behind disjoint Drafts.
  let mut prs = listing(["1".into(), "2".into(), "3".into(), "4".into()]);
  prs.get_mut("1").unwrap()["isDraft"] = json!(false);
  prs.get_mut("1").unwrap()["isInMergeQueue"] = json!(true);
  prs.get_mut("1").unwrap()["files"] = files_json(&["scripts/check_fast_gates.sh"]);
  // Draft 2 (oldest): overlaps MQ PR 1
  prs.get_mut("2").unwrap()["createdAt"] = json!("2026-01-01T00:00:00Z");
  prs.get_mut("2").unwrap()["files"] = files_json(&["scripts/check_fast_gates.sh"]);
  // Draft 3 (middle): disjoint from MQ PR 1, touches hot2.rs
  prs.get_mut("3").unwrap()["createdAt"] = json!("2026-01-02T00:00:00Z");
  prs.get_mut("3").unwrap()["files"] = files_json(&["hot2.rs"]);
  // Draft 4 (newest): disjoint from MQ PR 1 and Draft 3, touches other.rs
  prs.get_mut("4").unwrap()["createdAt"] = json!("2026-01-03T00:00:00Z");
  prs.get_mut("4").unwrap()["files"] = files_json(&["other.rs"]);
  // Add Draft 5 (created between 3 and 4) that also touches hot2.rs: once Draft 3 is promoted,
  // dynamic ready_files tracking must promote Draft 4 before Draft 5!
  prs.insert(
    "5".into(),
    json!({
      "number": 5, "createdAt": "2026-01-02T12:00:00Z",
      "isDraft": true, "isInMergeQueue": false,
      "labels": {"totalCount": 0, "nodes": []},
      "files": files_json(&["hot2.rs"])
    }),
  );
  let mut writes = Vec::new();
  reconcile(
    prs,
    static_limits("2"),
    true,
    |_| Ok(clean()),
    |id| {
      writes.push(id.to_owned());
      Ok(())
    },
  )
  .unwrap();
  assert_eq!(writes, vec!["3", "4"], "must skip MQ-overlapping #2 and post-promotion #3-overlapping #5");

  // 2) Draft with unavailable/truncated files is treated fail-closed as overlapping, so a known
  //    disjoint Draft beats it; when all Drafts have unavailable files, oldest-first fallback works.
  let mut prs = listing(["1".into(), "2".into(), "3".into()]);
  prs.get_mut("1").unwrap()["isDraft"] = json!(false);
  prs.get_mut("1").unwrap()["isInMergeQueue"] = json!(true);
  prs.get_mut("1").unwrap()["files"] = files_json(&["a.rs"]);
  prs.get_mut("2").unwrap()["createdAt"] = json!("2026-01-01T00:00:00Z");
  prs.get_mut("2").unwrap()["files"] = json!({"totalCount": 101, "nodes": [{"path": "b.rs"}]});
  prs.get_mut("3").unwrap()["createdAt"] = json!("2026-01-02T00:00:00Z");
  prs.get_mut("3").unwrap()["files"] = files_json(&["c.rs"]);
  let mut writes = Vec::new();
  reconcile(
    prs,
    static_limits("1"),
    true,
    |_| Ok(clean()),
    |id| {
      writes.push(id.to_owned());
      Ok(())
    },
  )
  .unwrap();
  assert_eq!(writes, vec!["3"], "known disjoint Draft #3 must beat truncated-files Draft #2");
}

#[test]
fn review_thread_pagination_in_list_bypasses_fast_path_and_classifies_accurately() {
  for list_threads in [
    json!({"totalCount": 101, "pageInfo": {"hasNextPage": true, "endCursor": "c1"}, "nodes": [{"isResolved": true}]}),
    json!({"totalCount": 101, "nodes": [{"isResolved": true}]}),
    json!({"totalCount": 101, "pageInfo": {"hasNextPage": false}, "nodes": [{"isResolved": true}]}),
  ] {
    // Even with a missing required check in LIST, truncated reviewThreads must trigger read("1").
    let mut prs = listing(["1".into(), "2".into()]);
    let ready = prs.get_mut("1").unwrap();
    ready["isDraft"] = json!(false);
    ready["reviewThreads"] = list_threads.clone();
    ready["commits"] = json!({"nodes":[{"commit":{"statusCheckRollup":{"contexts":{
      "totalCount": 1, "nodes": [{"name": "Run CI / check"}]
    }}}}]});

    // Unresolved thread returned by paginated Snapshot -> Blocked, Draft 2 promotes.
    let mut reads = Vec::new();
    let mut writes = Vec::new();
    let mut limits = static_limits("1");
    limits.raw_hard_max_ready = "2";
    reconcile(
      prs.clone(),
      limits,
      true,
      |id| {
        reads.push(id.to_owned());
        let mut s = clean();
        if id == "1" {
          s.pr["isDraft"] = json!(false);
          s.pr["isInMergeQueue"] = json!(false);
          s.checks.get_mut("fast").unwrap()["status"] = json!("IN_PROGRESS");
          s.threads.insert("t100".into(), json!({"id": "t100", "isResolved": false}));
        }
        Ok(s)
      },
      |id| {
        writes.push(id.to_owned());
        Ok(())
      },
    )
    .unwrap();
    assert!(reads.iter().any(|id| id == "1"), "must read PR 1 when LIST reviewThreads is incomplete");
    assert_eq!(writes, vec!["2"]);

    // All resolved threads in Snapshot (or malformed isResolved) -> Healthy, Draft 2 deferred.
    for thread_val in [json!({"id": "t100", "isResolved": true}), json!({"id": "t100"})] {
      let mut writes = Vec::new();
      reconcile(
        prs.clone(),
        limits,
        true,
        |id| {
          let mut s = clean();
          if id == "1" {
            s.pr["isDraft"] = json!(false);
            s.pr["isInMergeQueue"] = json!(false);
            s.checks.get_mut("fast").unwrap()["status"] = json!("IN_PROGRESS");
            s.threads.insert("t100".into(), thread_val.clone());
          }
          Ok(s)
        },
        |id| {
          writes.push(id.to_owned());
          Ok(())
        },
      )
      .unwrap();
      assert!(writes.is_empty(), "resolved or malformed threads must keep Ready PR 1 Healthy");
    }
  }
}

#[test]
fn automated_reviewers_and_unresolved_threads_gate_draft_promotion() {
  // Default config requires CodeRabbit; SUCCESS, NEUTRAL (rate-limited), and SKIPPED allow promotion.
  for conclusion in ["SUCCESS", "NEUTRAL", "SKIPPED"] {
    let mut s = clean();
    s.checks.get_mut("coderabbit").unwrap()["conclusion"] = json!(conclusion);
    assert!(s.eligible(), "CodeRabbit {conclusion} must allow promotion");
  }
  // Absent, IN_PROGRESS, or non-terminal/failed CodeRabbit blocks promotion.
  let mut absent = clean();
  absent.checks.remove("coderabbit");
  assert!(!absent.eligible(), "absent CodeRabbit must block promotion");
  for bad in ["FAILURE", "TIMED_OUT", "CANCELLED", "ACTION_REQUIRED"] {
    let mut s = clean();
    s.checks.get_mut("coderabbit").unwrap()["conclusion"] = json!(bad);
    assert!(!s.eligible(), "CodeRabbit {bad} must block promotion");
  }
  let mut in_progress = clean();
  in_progress.checks.get_mut("coderabbit").unwrap()["status"] = json!("IN_PROGRESS");
  assert!(!in_progress.eligible(), "in-progress CodeRabbit must block promotion");

  // StatusContext CodeRabbit is also recognized.
  let mut status_ok = clean();
  status_ok.checks.remove("coderabbit");
  status_ok.checks.insert(
    "cr-status".into(),
    json!({"__typename":"StatusContext","context":"CodeRabbit","state":"SUCCESS","createdAt":"2026-01-01T00:00:00Z"}),
  );
  assert!(status_ok.eligible(), "StatusContext CodeRabbit SUCCESS must allow promotion");

  // Multi-reviewer config waits for every configured reviewer and accepts NEUTRAL/SKIPPED.
  let multi = ReviewConfig::parse("CodeRabbit, Cursor Bugbot");
  assert!(multi.is_valid());
  let mut only_cr = clean();
  assert!(!only_cr.eligible_with_reviewers(&multi), "missing Cursor Bugbot must block");
  only_cr.checks.insert(
    "bugbot".into(),
    json!({"__typename":"CheckRun","name":"Cursor Bugbot","status":"COMPLETED","conclusion":"NEUTRAL",
      "checkSuite":{"createdAt":"2026-01-01T00:00:00Z","workflowRun":null}}),
  );
  assert!(only_cr.eligible_with_reviewers(&multi), "both reviewers terminal-ok must allow");

  // Known automated reviewers (Sourcery review, Codex) with SKIPPED do not block.
  for bot in ["Sourcery review", "Codex"] {
    let mut s = clean();
    s.checks.insert(
      "bot".into(),
      json!({"__typename":"CheckRun","name":bot,"status":"COMPLETED","conclusion":"SKIPPED",
        "checkSuite":{"createdAt":"2026-01-01T00:00:00Z","workflowRun":null}}),
    );
    assert!(s.eligible(), "{bot} SKIPPED must not block");
  }

  // "none" disables required-reviewer wait, but still enforces unresolved threads and present checks.
  let disabled = ReviewConfig::parse("none");
  assert!(disabled.is_valid());
  assert!(absent.eligible_with_reviewers(&disabled));
  let mut absent_with_thread = absent;
  absent_with_thread.threads.insert("t1".into(), json!({"id": "t1", "isResolved": false}));
  assert!(!absent_with_thread.eligible_with_reviewers(&disabled), "unresolved thread must still block");

  // Invalid reviewer config fails closed.
  for bad_cfg in [" ", ",", "CodeRabbit,", ",CodeRabbit", "none,CodeRabbit", "CodeRabbit\n"] {
    let parsed = ReviewConfig::parse(bad_cfg);
    assert!(!parsed.is_valid(), "expected invalid config for {bad_cfg:?}");
    assert!(!clean().eligible_with_reviewers(&parsed), "invalid config {bad_cfg:?} must fail closed");
  }

  // Resolved threads allow promotion; unresolved or malformed threads fail closed.
  let mut resolved = clean();
  resolved.threads.insert("t1".into(), json!({"id": "t1", "isResolved": true}));
  assert!(resolved.eligible(), "resolved review thread must allow promotion");
  resolved.threads.insert("t2".into(), json!({"id": "t2", "isResolved": false}));
  assert!(!resolved.eligible(), "unresolved review thread must block promotion");
  let mut malformed = clean();
  malformed.threads.insert("t1".into(), json!({"id": "t1", "isResolved": null}));
  assert!(!malformed.eligible(), "malformed review thread must fail closed");
}

#[test]
fn schedule_gate_skip_rules_for_main_pr_ci() {
  for result in ["SKIPPED", "SUCCESS", "NEUTRAL", "FAILURE", "TIMED_OUT", "CANCELLED", "ACTION_REQUIRED"] {
    let mut s = clean();
    let mut c = job("Run CI / schedule-gate", "Main PR CI");
    c["conclusion"] = json!(result);
    s.checks.insert("schedule-gate".into(), c);
    assert_eq!(
      s.eligible(),
      matches!(result, "SKIPPED" | "SUCCESS" | "NEUTRAL"),
      "Run CI / schedule-gate from Main PR CI with conclusion {result}"
    );
  }

  let mut in_progress = clean();
  let mut c = job("Run CI / schedule-gate", "Main PR CI");
  c["status"] = json!("IN_PROGRESS");
  in_progress.checks.insert("schedule-gate".into(), c);
  assert!(!in_progress.eligible(), "IN_PROGRESS Run CI / schedule-gate must block");

  for wrong_wf in ["Lean Verify", "Docs CI", "PR readiness tests", "other"] {
    let mut s = clean();
    let mut c = job("Run CI / schedule-gate", wrong_wf);
    c["conclusion"] = json!("SKIPPED");
    s.checks.insert("schedule-gate".into(), c);
    assert!(!s.eligible(), "Run CI / schedule-gate SKIPPED from {wrong_wf} must be rejected");
  }

  assert!(
    ready_pr_releases_slot(|s| {
      let mut c = job("Run CI / schedule-gate", "Main PR CI");
      c["conclusion"] = json!("SKIPPED");
      s.checks.insert("schedule-gate".into(), c);
    }),
    "Ready PR with skipped Run CI / schedule-gate from Main PR CI must release WIP slot"
  );
}
