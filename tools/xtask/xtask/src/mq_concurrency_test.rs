// SPDX-License-Identifier: Apache-2.0
use std::{cell::RefCell, time::Duration};

use super::{recount::output_within, *};
use tempfile::tempdir;

fn sample_ruleset(build: u32, merge: u32, enforcement: &str) -> Value {
  json!({
    "id": 29422058,
    "name": "main merge queue",
    "target": "branch",
    "source_type": "Repository",
    "source": "fraktor-io/fraktor-rs",
    "enforcement": enforcement,
    "updated_at": "2026-12-21T00:00:00Z",
    "conditions": {
      "ref_name": { "exclude": [], "include": ["~DEFAULT_BRANCH"] }
    },
    "bypass_actors": [
      { "actor_id": 5, "actor_type": "RepositoryRole", "bypass_mode": "pull_request" }
    ],
    "rules": [
      { "type": "non_fast_forward" },
      {
        "type": "merge_queue",
        "parameters": {
          "merge_method": "SQUASH",
          "max_entries_to_build": build,
          "min_entries_to_merge": 1,
          "max_entries_to_merge": merge,
          "min_entries_to_merge_wait_minutes": 1,
          "grouping_strategy": "ALLGREEN",
          "check_response_timeout_minutes": 90
        }
      }
    ],
    "node_id": "RRS_test",
    "_links": { "self": { "href": "https://example.invalid" } }
  })
}

fn sample_runners(online_mq: usize, offline_mq: usize, online_pr: usize) -> Value {
  let mut list = Vec::new();
  for i in 0..online_mq {
    list.push(json!({
      "id": 100 + i,
      "status": "online",
      "labels": [{ "name": "self-hosted" }, { "name": "fraktor-mq" }]
    }));
  }
  for i in 0..offline_mq {
    list.push(json!({
      "id": 200 + i,
      "status": "offline",
      "labels": [{ "name": "self-hosted" }, { "name": "fraktor-mq" }]
    }));
  }
  for i in 0..online_pr {
    list.push(json!({
      "id": 300 + i,
      "status": "online",
      "labels": [{ "name": "self-hosted" }, { "name": "fraktor-pr" }]
    }));
  }
  json!({ "total_count": list.len(), "runners": list })
}

/// Writes a recording in which every recount up to the end of the window sees `online` runners.
fn write_lasting_recounts(dir: &Path, online: usize) -> String {
  let recounts: Vec<Value> =
    (1..=12).map(|n| json!({ "elapsed_secs": n * 15, "runners": sample_runners(online, 0, 0) })).collect();
  let path = dir.join("recounts.json");
  fs::write(&path, serde_json::to_vec(&recounts).unwrap()).unwrap();
  path.to_str().unwrap().to_owned()
}

#[test]
fn mode_parse_trims_and_fails_closed() {
  assert_eq!(Mode::parse("").unwrap(), Mode::Shadow);
  assert_eq!(Mode::parse("   ").unwrap(), Mode::Shadow);
  assert_eq!(Mode::parse("shadow").unwrap(), Mode::Shadow);
  assert_eq!(Mode::parse(" shadow \n").unwrap(), Mode::Shadow);
  assert_eq!(Mode::parse("act").unwrap(), Mode::Act);
  assert_eq!(Mode::parse("  act\t").unwrap(), Mode::Act);
  assert!(Mode::parse("ACT").is_err());
  assert!(Mode::parse("typo").is_err());
}

#[test]
fn parse_args_stores_trimmed_ruleset_id() {
  let args: Vec<String> = ["--mode", " shadow ", "--ruleset-id", "  29422058 \n", "--event-name", "schedule"]
    .into_iter()
    .map(str::to_owned)
    .collect();
  let opts = parse_args(&args).unwrap();
  assert_eq!(opts.mode, Mode::Shadow);
  assert_eq!(opts.ruleset_id, "29422058");
}

#[test]
fn patcher_preserves_every_unrelated_ruleset_field() {
  let original = sample_ruleset(2, 2, "active");
  let patched = build_ruleset_put_payload(&original, 3).unwrap();
  verify_unrelated_fields_preserved(&original, &patched, 3).unwrap();
  assert_eq!(patched["name"], original["name"]);
  assert_eq!(patched["target"], original["target"]);
  assert_eq!(patched["enforcement"], original["enforcement"]);
  assert_eq!(patched["conditions"], original["conditions"]);
  assert_eq!(patched["bypass_actors"], original["bypass_actors"]);
  assert_eq!(patched["rules"][0], original["rules"][0]);
  let params = &patched["rules"][1]["parameters"];
  assert_eq!(params["max_entries_to_build"], json!(3));
  assert_eq!(params["max_entries_to_merge"], json!(3));
  assert_eq!(params["merge_method"], json!("SQUASH"));
  assert_eq!(params["min_entries_to_merge"], json!(1));
  assert_eq!(params["min_entries_to_merge_wait_minutes"], json!(1));
  assert_eq!(params["grouping_strategy"], json!("ALLGREEN"));
  assert_eq!(params["check_response_timeout_minutes"], json!(90));
  assert!(patched.get("node_id").is_none());
  assert!(patched.get("_links").is_none());
}

#[test]
fn verify_catches_unrelated_field_mutation() {
  let original = sample_ruleset(2, 2, "active");
  let mut mutated = build_ruleset_put_payload(&original, 3).unwrap();
  mutated["rules"][1]["parameters"]["merge_method"] = json!("MERGE");
  let err = verify_unrelated_fields_preserved(&original, &mutated, 3).unwrap_err();
  assert!(err.contains("merge_method"), "unexpected error: {err}");

  let mut mutated_cond = build_ruleset_put_payload(&original, 3).unwrap();
  mutated_cond["conditions"]["ref_name"]["include"] = json!(["refs/heads/other"]);
  let err = verify_unrelated_fields_preserved(&original, &mutated_cond, 3).unwrap_err();
  assert!(err.contains("conditions"), "unexpected error: {err}");
}

#[test]
fn inspect_ruleset_fails_closed_on_inactive_missing_or_mismatched() {
  assert!(inspect_ruleset(&sample_ruleset(2, 2, "disabled")).unwrap_err().contains("active"));
  assert!(inspect_ruleset(&sample_ruleset(2, 3, "active")).unwrap_err().contains("!="));
  let mut no_mq = sample_ruleset(2, 2, "active");
  no_mq["rules"] = json!([{ "type": "non_fast_forward" }]);
  assert!(inspect_ruleset(&no_mq).unwrap_err().contains("unique merge_queue"));
  let mut dup_mq = sample_ruleset(2, 2, "active");
  let mq = dup_mq["rules"][1].clone();
  dup_mq["rules"].as_array_mut().unwrap().push(mq);
  assert!(inspect_ruleset(&dup_mq).unwrap_err().contains("unique merge_queue"));
}

#[test]
fn inspect_ruleset_verifies_main_branch_target_and_conditions() {
  let mut explicit_main = sample_ruleset(2, 2, "active");
  explicit_main["conditions"]["ref_name"]["include"] = json!(["refs/heads/main"]);
  assert_eq!(inspect_ruleset(&explicit_main).unwrap().current, 2);

  let mut wrong_target = sample_ruleset(2, 2, "active");
  wrong_target["target"] = json!("tag");
  assert!(inspect_ruleset(&wrong_target).unwrap_err().contains("branch"));

  let mut wrong_branch = sample_ruleset(2, 2, "active");
  wrong_branch["conditions"]["ref_name"]["include"] = json!(["refs/heads/release"]);
  assert!(inspect_ruleset(&wrong_branch).unwrap_err().contains("refs/heads/main"));

  let mut wildcard = sample_ruleset(2, 2, "active");
  wildcard["conditions"]["ref_name"]["include"] = json!(["~ALL"]);
  assert!(inspect_ruleset(&wildcard).unwrap_err().contains("~DEFAULT_BRANCH"));

  let mut mixed = sample_ruleset(2, 2, "active");
  mixed["conditions"]["ref_name"]["include"] = json!(["~DEFAULT_BRANCH", "refs/heads/release"]);
  assert!(inspect_ruleset(&mixed).unwrap_err().contains("refs/heads/release"));

  let mut empty_include = sample_ruleset(2, 2, "active");
  empty_include["conditions"]["ref_name"]["include"] = json!([]);
  assert!(inspect_ruleset(&empty_include).unwrap_err().contains("must not be empty"));

  let mut non_empty_exclude = sample_ruleset(2, 2, "active");
  non_empty_exclude["conditions"]["ref_name"]["exclude"] = json!(["refs/heads/main"]);
  assert!(inspect_ruleset(&non_empty_exclude).unwrap_err().contains("exclude must be empty"));
}

#[test]
fn count_online_runners_filters_and_rejects_truncation() {
  assert_eq!(count_online_runners(&sample_runners(4, 2, 10), "fraktor-mq").unwrap(), 4);
  let truncated = json!({
    "total_count": 101,
    "runners": [{ "id": 1, "status": "online", "labels": [{ "name": "fraktor-mq" }] }]
  });
  assert!(count_online_runners(&truncated, "fraktor-mq").unwrap_err().contains("pagination overflow"));
  let malformed = json!({ "total_count": 1, "runners": [{ "status": "online" }] });
  assert!(count_online_runners(&malformed, "fraktor-mq").unwrap_err().contains("labels"));
}

#[test]
fn fetch_all_runners_with_paginates_above_100_and_fails_closed() {
  let mut pages_fetched = Vec::new();
  let combined = fetch_all_runners_with(|page| {
    pages_fetched.push(page);
    match page {
      | 1 => Ok(json!({
        "total_count": 102,
        "runners": (0..100).map(|i| json!({
          "id": i, "status": "online", "labels": [{ "name": if i < 3 { "fraktor-mq" } else { "fraktor-pr" } }]
        })).collect::<Vec<_>>()
      })),
      | 2 => Ok(json!({
        "total_count": 102,
        "runners": [
          { "id": 100, "status": "online", "labels": [{ "name": "fraktor-mq" }] },
          { "id": 101, "status": "offline", "labels": [{ "name": "fraktor-mq" }] }
        ]
      })),
      | _ => Err(GhApiError::Other("unexpected page".into())),
    }
  })
  .map_err(GhApiError::into_message)
  .unwrap();
  assert_eq!(pages_fetched, vec![1, 2]);
  assert_eq!(count_online_runners(&combined, "fraktor-mq").unwrap(), 4);

  let changed_total = fetch_all_runners_with(|page| match page {
    | 1 => Ok(json!({ "total_count": 102, "runners": [{ "id": 1, "status": "online", "labels": [] }] })),
    | _ => Ok(json!({ "total_count": 103, "runners": [] })),
  });
  let err = changed_total.map_err(GhApiError::into_message).unwrap_err();
  assert!(err.contains("total_count changed"));
}

#[test]
fn shadow_mode_builds_validated_diff_preview_and_reports_read_only_streak() {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let out_ruleset = dir.path().join("out_ruleset.json");
  let out_streak = dir.path().join("out_streak.txt");
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(2, 0, 0)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(4, 4, "active")).unwrap()).unwrap();

  let args: Vec<String> = [
    "--mode",
    "shadow",
    "--event-name",
    "schedule",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
    "--out-ruleset-file",
    out_ruleset.to_str().unwrap(),
    "--out-streak-file",
    out_streak.to_str().unwrap(),
    "--up-streak",
    "2",
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();
  let report = run_with_report(&args).unwrap().expect("report in shadow mode");
  assert!(!out_ruleset.exists(), "shadow mode must never write ruleset");
  assert!(!out_streak.exists(), "shadow mode must never write streak");
  assert_eq!(report["mutated_ruleset"], json!(false));
  assert_eq!(report["updated_streak"], json!(false));
  assert_eq!(report["preserves_unrelated_fields"], json!(true));
  assert_eq!(report["proposed_diff"]["unchanged_fields_verified"], json!(true));
  assert_eq!(report["proposed_diff"]["changes"]["max_entries_to_build"], json!({ "from": 4, "to": 2 }));
  assert_eq!(report["proposed_diff"]["changes"]["max_entries_to_merge"], json!({ "from": 4, "to": 2 }));
  let note = report["shadow_mode_note"].as_str().expect("shadow mode note");
  assert!(note.contains("read-only") && note.contains("MQ_CONCURRENCY_UP_STREAK"), "unexpected note: {note}");
}

#[test]
fn workflow_dispatch_holds_scale_up_streak_but_allows_a_confirmed_scale_down() {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let out_ruleset = dir.path().join("out_ruleset.json");
  let out_streak = dir.path().join("out_streak.txt");
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(8, 0, 0)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(1, 1, "active")).unwrap()).unwrap();

  let up_args: Vec<String> = [
    "--mode",
    "act",
    "--event-name",
    "workflow_dispatch",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
    "--out-ruleset-file",
    out_ruleset.to_str().unwrap(),
    "--out-streak-file",
    out_streak.to_str().unwrap(),
    "--up-streak",
    "2",
    "--recounts-file",
    &write_lasting_recounts(dir.path(), 2),
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();
  let up_report = run_with_report(&up_args).unwrap().expect("report on workflow_dispatch");
  assert_eq!(up_report["action"], json!("hold_for_scale_up"));
  assert_eq!(up_report["next_up_streak"], json!(2));
  assert_eq!(up_report["mutated_ruleset"], json!(false));
  assert_eq!(up_report["updated_streak"], json!(false));
  assert!(!out_ruleset.exists(), "workflow_dispatch must never scale up");
  assert!(!out_streak.exists(), "workflow_dispatch must never advance streak");

  // Scale-down must still execute on workflow_dispatch once the window has passed (clamped to floor 2).
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(2, 0, 0)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(4, 4, "active")).unwrap()).unwrap();
  let down_report = run_with_report(&up_args).unwrap().expect("scale-down report on workflow_dispatch");
  assert_eq!(down_report["action"], json!("scale_down"));
  assert_eq!(down_report["target"], json!(2));
  assert_eq!(down_report["mutated_ruleset"], json!(true));
  assert!(out_ruleset.exists());
  assert_eq!(fs::read_to_string(&out_streak).unwrap().trim(), "0");
}

#[test]
fn is_scheduled_event_accepts_only_exact_schedule() {
  assert!(is_scheduled_event("schedule"));
  assert!(is_scheduled_event(" schedule "));
  for non_scheduled in ["workflow_run", "workflow_dispatch", "merge_group", "push", "Schedule", "SCHEDULE", ""] {
    assert!(!is_scheduled_event(non_scheduled), "expected non-scheduled for `{non_scheduled}`");
  }
}

#[test]
fn workflow_run_burst_holds_scale_up_streak_and_scales_down_after_the_window() {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let out_ruleset = dir.path().join("out_ruleset.json");
  let out_streak = dir.path().join("out_streak.txt");
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(8, 0, 0)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(1, 1, "active")).unwrap()).unwrap();

  // Rapid burst of workflow_run events with excess capacity at streaks 0, 1, and 2 (threshold - 1)
  // must neither increment MQ_CONCURRENCY_UP_STREAK nor mutate the ruleset.
  for initial_streak in [0u32, 1, 2] {
    let mut streak = initial_streak;
    for _ in 0..5 {
      let burst_args: Vec<String> = [
        "--mode",
        "act",
        "--event-name",
        "workflow_run",
        "--runners-file",
        runners_path.to_str().unwrap(),
        "--ruleset-file",
        ruleset_path.to_str().unwrap(),
        "--out-ruleset-file",
        out_ruleset.to_str().unwrap(),
        "--out-streak-file",
        out_streak.to_str().unwrap(),
        "--up-streak",
        &streak.to_string(),
      ]
      .into_iter()
      .map(str::to_owned)
      .collect();
      let report = run_with_report(&burst_args).unwrap().expect("report on workflow_run burst");
      assert_eq!(report["event_name"], json!("workflow_run"));
      assert_eq!(report["scheduled"], json!(false));
      assert_eq!(report["action"], json!("hold_for_scale_up"));
      assert_eq!(report["next_up_streak"], json!(initial_streak));
      assert_eq!(report["mutated_ruleset"], json!(false));
      assert_eq!(report["updated_streak"], json!(false));
      assert!(!out_ruleset.exists(), "workflow_run burst must never scale up");
      assert!(!out_streak.exists(), "workflow_run burst must never persist streak");
      streak = report["next_up_streak"].as_u64().unwrap() as u32;
    }
  }

  // On capacity drop during Merge Queue activity, workflow_run must ScaleDown after the window and reset streak to 0.
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(2, 0, 0)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(4, 4, "active")).unwrap()).unwrap();
  let down_args: Vec<String> = [
    "--mode",
    "act",
    "--event-name",
    "workflow_run",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
    "--out-ruleset-file",
    out_ruleset.to_str().unwrap(),
    "--out-streak-file",
    out_streak.to_str().unwrap(),
    "--up-streak",
    "2",
    "--recounts-file",
    &write_lasting_recounts(dir.path(), 2),
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();
  let down_report = run_with_report(&down_args).unwrap().expect("scale-down report on workflow_run");
  assert_eq!(down_report["event_name"], json!("workflow_run"));
  assert_eq!(down_report["scheduled"], json!(false));
  assert_eq!(down_report["action"], json!("scale_down"));
  assert_eq!(down_report["target"], json!(2));
  assert_eq!(down_report["next_up_streak"], json!(0));
  assert_eq!(down_report["mutated_ruleset"], json!(true));
  assert_eq!(down_report["updated_streak"], json!(true));
  assert!(out_ruleset.exists());
  assert_eq!(fs::read_to_string(&out_streak).unwrap().trim(), "0");
}

#[test]
fn workflow_run_after_cooldown_recovers_from_current_one_to_floor_two() {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let out_ruleset = dir.path().join("out_ruleset.json");
  let out_streak = dir.path().join("out_streak.txt");
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(4, 0, 0)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(1, 1, "active")).unwrap()).unwrap();

  let args: Vec<String> = [
    "--mode",
    "act",
    "--event-name",
    "workflow_run",
    "--streak-age-secs",
    "240",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
    "--out-ruleset-file",
    out_ruleset.to_str().unwrap(),
    "--out-streak-file",
    out_streak.to_str().unwrap(),
    "--up-streak",
    "2",
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();
  let report = run_with_report(&args).unwrap().expect("scale-up recovery report");
  assert_eq!(report["action"], json!("scale_up"));
  assert_eq!(report["target"], json!(2));
  assert_eq!(report["can_advance_scale_up"], json!(true));
  assert_eq!(report["mutated_ruleset"], json!(true));
  assert_eq!(report["updated_streak"], json!(true));
  assert_eq!(fs::read_to_string(&out_streak).unwrap().trim(), "0");
}

#[test]
fn build_ruleset_put_payload_rejects_below_floor_and_parses_rfc3339_timestamps() {
  let original = sample_ruleset(2, 2, "active");
  assert!(build_ruleset_put_payload(&original, 0).unwrap_err().contains(">= 2"));
  assert!(build_ruleset_put_payload(&original, 1).unwrap_err().contains(">= 2"));
  assert_eq!(parse_rfc3339_utc_secs("1970-01-01T00:00:00Z").unwrap(), 0);
  assert_eq!(parse_rfc3339_utc_secs("2026-12-22T00:11:12Z").unwrap(), 1_797_898_272);
  assert_eq!(parse_rfc3339_utc_secs("2026-12-22T00:11:12.500Z").unwrap(), 1_797_898_272);
  assert!(parse_rfc3339_utc_secs("2026-02-29T00:00:00Z").is_err());
  assert!(parse_rfc3339_utc_secs("2024-02-29T00:00:00Z").is_ok());

  let payload = json!({
    "name": "MQ_CONCURRENCY_UP_STREAK",
    "value": "2",
    "updated_at": "2026-12-22T00:11:12Z"
  });
  assert_eq!(parse_streak_variable_payload(&payload, 1_797_898_572).unwrap(), (2, 300));
  // Clock skew (updated_at in future) saturates to age 0 (fail-closed).
  assert_eq!(parse_streak_variable_payload(&payload, 1_797_898_000).unwrap(), (2, 0));
}

#[test]
fn act_mode_aborts_before_put_when_ruleset_changed_concurrently() {
  let inspected = sample_ruleset(2, 2, "active");
  let info = inspect_ruleset(&inspected).unwrap();
  let decision = Decision { desired: 4, action: Action::ScaleUp { target: 3 }, next_up_streak: 0 };
  let patch = prepare_proposed_patch(&inspected, &info, "29422058", decision.action).unwrap();

  let mut concurrent = inspected.clone();
  concurrent["updated_at"] = json!("2026-12-21T00:05:00Z");
  concurrent["rules"][1]["parameters"]["merge_method"] = json!("REBASE");

  let events = RefCell::new(Vec::<String>::new());
  let io = ActIo {
    refetch_ruleset: || {
      events.borrow_mut().push("refetch".into());
      Ok(concurrent.clone())
    },
    write_ruleset: |_: &Value| {
      events.borrow_mut().push("put".into());
      Ok(())
    },
    write_streak: |s| {
      events.borrow_mut().push(format!("streak:{s}"));
      Ok(())
    },
  };
  let err = apply_act_mutations_with(&inspected, patch.as_ref(), decision, Some(2), io).unwrap_err();
  assert!(err.contains("concurrently"), "unexpected error: {err}");
  assert_eq!(*events.borrow(), vec!["refetch"]);
}

#[test]
fn act_mode_scale_up_resets_streak_before_put_and_aborts_on_streak_error() {
  let inspected = sample_ruleset(2, 2, "active");
  let info = inspect_ruleset(&inspected).unwrap();
  let decision = Decision { desired: 4, action: Action::ScaleUp { target: 3 }, next_up_streak: 0 };
  let patch = prepare_proposed_patch(&inspected, &info, "29422058", decision.action).unwrap();

  // Happy path verifies ordering: refetch -> streak:0 -> put.
  let order = RefCell::new(Vec::<String>::new());
  let io_ok = ActIo {
    refetch_ruleset: || {
      order.borrow_mut().push("refetch".into());
      Ok(inspected.clone())
    },
    write_ruleset: |_: &Value| {
      order.borrow_mut().push("put".into());
      Ok(())
    },
    write_streak: |s| {
      order.borrow_mut().push(format!("streak:{s}"));
      Ok(())
    },
  };
  let res = apply_act_mutations_with(&inspected, patch.as_ref(), decision, Some(2), io_ok).unwrap();
  assert_eq!(res, (true, true));
  assert_eq!(*order.borrow(), vec!["refetch", "streak:0", "put"]);

  // If streak reset fails, PUT must never be sent (no stale qualifying streak after scale-up).
  let failed_order = RefCell::new(Vec::<String>::new());
  let io_streak_err = ActIo {
    refetch_ruleset: || {
      failed_order.borrow_mut().push("refetch".into());
      Ok(inspected.clone())
    },
    write_ruleset: |_: &Value| {
      failed_order.borrow_mut().push("put".into());
      Ok(())
    },
    write_streak: |_| {
      failed_order.borrow_mut().push("streak_err".into());
      Err("variables API unavailable".into())
    },
  };
  let err = apply_act_mutations_with(&inspected, patch.as_ref(), decision, Some(2), io_streak_err).unwrap_err();
  assert!(err.contains("variables API unavailable"), "unexpected error: {err}");
  assert_eq!(*failed_order.borrow(), vec!["refetch", "streak_err"]);

  // If PUT fails after streak reset, streak was already reset to 0 (fail-safe slow scale-up).
  let put_err_order = RefCell::new(Vec::<String>::new());
  let io_put_err = ActIo {
    refetch_ruleset: || {
      put_err_order.borrow_mut().push("refetch".into());
      Ok(inspected.clone())
    },
    write_ruleset: |_: &Value| {
      put_err_order.borrow_mut().push("put_err".into());
      Err("ruleset PUT failed".into())
    },
    write_streak: |s| {
      put_err_order.borrow_mut().push(format!("streak:{s}"));
      Ok(())
    },
  };
  let err = apply_act_mutations_with(&inspected, patch.as_ref(), decision, Some(2), io_put_err).unwrap_err();
  assert!(err.contains("ruleset PUT failed"), "unexpected error: {err}");
  assert_eq!(*put_err_order.borrow(), vec!["refetch", "streak:0", "put_err"]);
}

#[test]
fn act_mode_scales_down_after_the_window_and_preserves_unrelated_fields() {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let out_ruleset = dir.path().join("out_ruleset.json");
  let out_streak = dir.path().join("out_streak.txt");
  let original = sample_ruleset(4, 4, "active");
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(2, 0, 5)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&original).unwrap()).unwrap();

  let args: Vec<String> = [
    "--mode",
    "act",
    "--event-name",
    "schedule",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
    "--out-ruleset-file",
    out_ruleset.to_str().unwrap(),
    "--out-streak-file",
    out_streak.to_str().unwrap(),
    "--up-streak",
    "2",
    "--recounts-file",
    &write_lasting_recounts(dir.path(), 2),
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();
  execute(&args).unwrap();
  let written: Value = serde_json::from_str(&fs::read_to_string(&out_ruleset).unwrap()).unwrap();
  verify_unrelated_fields_preserved(&original, &written, 2).unwrap();
  assert_eq!(fs::read_to_string(&out_streak).unwrap().trim(), "0");
}

#[test]
fn apply_act_mutations_invalidates_streak_before_scale_down_put() {
  let inspected = sample_ruleset(4, 4, "active");
  let info = inspect_ruleset(&inspected).unwrap();
  let decision = Decision { desired: 2, action: Action::ScaleDown { target: 2 }, next_up_streak: 0 };
  let patch = prepare_proposed_patch(&inspected, &info, "29422058", decision.action).unwrap();

  let order = RefCell::new(Vec::<String>::new());
  let io = ActIo {
    refetch_ruleset: || {
      order.borrow_mut().push("refetch".into());
      Ok(inspected.clone())
    },
    write_ruleset: |_: &Value| {
      order.borrow_mut().push("put".into());
      Ok(())
    },
    write_streak: |s| {
      order.borrow_mut().push(format!("streak:{s}"));
      Ok(())
    },
  };
  let (mutated, updated_streak) = apply_act_mutations_with(&inspected, patch.as_ref(), decision, Some(2), io).unwrap();
  assert!((mutated, updated_streak) == (true, true));
  assert_eq!(*order.borrow(), vec!["refetch", "streak:0", "put"]);

  let err_order = RefCell::new(Vec::<String>::new());
  let io_streak_err = ActIo {
    refetch_ruleset: || {
      err_order.borrow_mut().push("refetch".into());
      Ok(inspected.clone())
    },
    write_ruleset: |_: &Value| {
      err_order.borrow_mut().push("put".into());
      Ok(())
    },
    write_streak: |_| {
      err_order.borrow_mut().push("streak_err".into());
      Err("variables API unavailable".into())
    },
  };
  let err = apply_act_mutations_with(&inspected, patch.as_ref(), decision, Some(2), io_streak_err).unwrap_err();
  assert!(err.contains("variables API unavailable"), "unexpected error: {err}");
  assert_eq!(*err_order.borrow(), vec!["refetch", "streak_err", "put"]);
}

#[test]
fn scale_up_threshold_one_still_persists_streak_to_refresh_cooldown() {
  let inspected = sample_ruleset(2, 2, "active");
  let info = inspect_ruleset(&inspected).unwrap();
  let decision = Decision { desired: 4, action: Action::ScaleUp { target: 3 }, next_up_streak: 0 };
  let patch = prepare_proposed_patch(&inspected, &info, "29422058", decision.action).unwrap();

  // Even when prev_streak == 0 and next_up_streak == 0 (scale_up_threshold == 1), ScaleUp must
  // write `0` before PUT so MQ_CONCURRENCY_UP_STREAK's updated_at refreshes the cooldown clock.
  let order = RefCell::new(Vec::<String>::new());
  let io_ok = ActIo {
    refetch_ruleset: || {
      order.borrow_mut().push("refetch".into());
      Ok(inspected.clone())
    },
    write_ruleset: |_: &Value| {
      order.borrow_mut().push("put".into());
      Ok(())
    },
    write_streak: |s| {
      order.borrow_mut().push(format!("streak:{s}"));
      Ok(())
    },
  };
  let (mutated, updated_streak) =
    apply_act_mutations_with(&inspected, patch.as_ref(), decision, Some(0), io_ok).unwrap();
  assert_eq!((mutated, updated_streak), (true, true));
  assert_eq!(*order.borrow(), vec!["refetch", "streak:0", "put"]);

  // If that streak refresh fails, ScaleUp must abort before PUT so cooldown cannot be bypassed.
  let err_order = RefCell::new(Vec::<String>::new());
  let io_err = ActIo {
    refetch_ruleset: || {
      err_order.borrow_mut().push("refetch".into());
      Ok(inspected.clone())
    },
    write_ruleset: |_: &Value| {
      err_order.borrow_mut().push("put".into());
      Ok(())
    },
    write_streak: |_| {
      err_order.borrow_mut().push("streak_err".into());
      Err("variables API unavailable".into())
    },
  };
  let err = apply_act_mutations_with(&inspected, patch.as_ref(), decision, Some(0), io_err).unwrap_err();
  assert!(err.contains("variables API unavailable"), "unexpected error: {err}");
  assert_eq!(*err_order.borrow(), vec!["refetch", "streak_err"]);

  // End-to-end CLI flow with scale_up_threshold=1: first cooled-down run scales 2 -> 3 and
  // writes out_streak="0"; immediate follow-up burst within cooldown is held without scaling up.
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let out_ruleset = dir.path().join("out_ruleset.json");
  let out_streak = dir.path().join("out_streak.txt");
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(8, 0, 0)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(2, 2, "active")).unwrap()).unwrap();

  let first_args: Vec<String> = [
    "--mode",
    "act",
    "--event-name",
    "workflow_run",
    "--scale-up-threshold",
    "1",
    "--scale-up-cooldown-secs",
    "240",
    "--up-streak",
    "0",
    "--streak-age-secs",
    "240",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
    "--out-ruleset-file",
    out_ruleset.to_str().unwrap(),
    "--out-streak-file",
    out_streak.to_str().unwrap(),
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();
  let first = run_with_report(&first_args).unwrap().expect("first threshold=1 scale-up report");
  assert_eq!(first["action"], json!("scale_up"));
  assert_eq!(first["target"], json!(3));
  assert_eq!(first["mutated_ruleset"], json!(true));
  assert_eq!(first["updated_streak"], json!(true));
  assert_eq!(fs::read_to_string(&out_streak).unwrap().trim(), "0");

  // Follow-up non-scheduled burst right after the refreshed streak timestamp (age=5s < 240s).
  fs::remove_file(&out_ruleset).unwrap();
  fs::remove_file(&out_streak).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(3, 3, "active")).unwrap()).unwrap();
  let burst_args: Vec<String> = [
    "--mode",
    "act",
    "--event-name",
    "workflow_run",
    "--scale-up-threshold",
    "1",
    "--scale-up-cooldown-secs",
    "240",
    "--up-streak",
    "0",
    "--streak-age-secs",
    "5",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
    "--out-ruleset-file",
    out_ruleset.to_str().unwrap(),
    "--out-streak-file",
    out_streak.to_str().unwrap(),
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();
  let burst = run_with_report(&burst_args).unwrap().expect("burst report within cooldown");
  assert_eq!(burst["action"], json!("hold_for_scale_up"));
  assert_eq!(burst["target"], json!(3));
  assert_eq!(burst["mutated_ruleset"], json!(false));
  assert_eq!(burst["updated_streak"], json!(false));
  assert!(!out_ruleset.exists());
  assert!(!out_streak.exists());
}

#[test]
fn streak_read_failure_still_applies_validated_scale_down_then_reports_error() {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let original = sample_ruleset(4, 4, "active");
  // 4 online runners / 2 slots_per_entry = desired 2 < current 4 => ScaleDown once confirmed.
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(4, 0, 0)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&original).unwrap()).unwrap();

  let args: Vec<String> = [
    "--mode",
    "act",
    "--event-name",
    "schedule",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
    "--recounts-file",
    &write_lasting_recounts(dir.path(), 4),
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();

  // Subcase 1: Variables GET fails, streak reset PATCH succeeds -> PUT still executes, then GET error is returned.
  let order = RefCell::new(Vec::<String>::new());
  let written_payload = RefCell::new(None::<Value>);
  let err = run_with_report_and_io(
    &args,
    None,
    |_, _| Err("variables GET 503".into()),
    |_, ruleset, proposed, decision, prev_streak| {
      assert_eq!(prev_streak, None);
      let io = ActIo {
        refetch_ruleset: || {
          order.borrow_mut().push("refetch".into());
          Ok(original.clone())
        },
        write_ruleset: |payload: &Value| {
          order.borrow_mut().push("put".into());
          *written_payload.borrow_mut() = Some(payload.clone());
          Ok(())
        },
        write_streak: |s| {
          order.borrow_mut().push(format!("streak:{s}"));
          Ok(())
        },
      };
      apply_act_mutations_with(ruleset, proposed, decision, prev_streak, io)
    },
  )
  .unwrap_err();
  assert!(err.contains("variables GET 503"), "unexpected error: {err}");
  assert_eq!(*order.borrow(), vec!["refetch", "streak:0", "put"]);
  verify_unrelated_fields_preserved(&original, written_payload.borrow().as_ref().unwrap(), 2).unwrap();

  // Subcase 2: Both Variables GET and streak reset PATCH fail -> PUT still executes, then error is returned.
  let both_order = RefCell::new(Vec::<String>::new());
  let err = run_with_report_and_io(
    &args,
    None,
    |_, _| Err("variables GET 503".into()),
    |_, ruleset, proposed, decision, prev_streak| {
      let io = ActIo {
        refetch_ruleset: || {
          both_order.borrow_mut().push("refetch".into());
          Ok(original.clone())
        },
        write_ruleset: |_: &Value| {
          both_order.borrow_mut().push("put".into());
          Ok(())
        },
        write_streak: |_| {
          both_order.borrow_mut().push("streak_err".into());
          Err("variables PATCH 503".into())
        },
      };
      apply_act_mutations_with(ruleset, proposed, decision, prev_streak, io)
    },
  )
  .unwrap_err();
  assert!(err.contains("variables GET 503"), "missing GET error: {err}");
  assert!(err.contains("variables PATCH 503"), "missing PATCH error: {err}");
  assert_eq!(*both_order.borrow(), vec!["refetch", "streak_err", "put"]);

  // Subcase 3: Concurrent ruleset mutation invalidates scale-down -> no PUT is sent.
  let stale_order = RefCell::new(Vec::<String>::new());
  let concurrent = sample_ruleset(3, 3, "active");
  let err = run_with_report_and_io(
    &args,
    None,
    |_, _| Err("variables GET 503".into()),
    |_, ruleset, proposed, decision, prev_streak| {
      let io = ActIo {
        refetch_ruleset: || {
          stale_order.borrow_mut().push("refetch".into());
          Ok(concurrent.clone())
        },
        write_ruleset: |_: &Value| {
          stale_order.borrow_mut().push("put".into());
          Ok(())
        },
        write_streak: |s| {
          stale_order.borrow_mut().push(format!("streak:{s}"));
          Ok(())
        },
      };
      apply_act_mutations_with(ruleset, proposed, decision, prev_streak, io)
    },
  )
  .unwrap_err();
  assert!(err.contains("concurrently"), "unexpected error: {err}");
  assert_eq!(*stale_order.borrow(), vec!["refetch"]);
}

#[test]
fn streak_read_failure_keeps_scale_up_and_noop_fail_closed() {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  // 8 online runners / 2 = desired 4.
  fs::write(&runners_path, serde_json::to_vec(&sample_runners(8, 0, 0)).unwrap()).unwrap();

  // ScaleUp / HoldForScaleUp (current 2 < desired 4): must fail closed without calling apply_act.
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(2, 2, "active")).unwrap()).unwrap();
  let up_args: Vec<String> = [
    "--mode",
    "act",
    "--event-name",
    "schedule",
    "--scale-up-threshold",
    "1",
    "--runners-file",
    runners_path.to_str().unwrap(),
    "--ruleset-file",
    ruleset_path.to_str().unwrap(),
  ]
  .into_iter()
  .map(str::to_owned)
  .collect();
  let called = RefCell::new(false);
  let err = run_with_report_and_io(
    &up_args,
    None,
    |_, _| Err("variables GET 503".into()),
    |_, _, _, _, _| {
      *called.borrow_mut() = true;
      Ok((true, true))
    },
  )
  .unwrap_err();
  assert!(err.contains("variables GET 503"), "unexpected error: {err}");
  assert!(!*called.borrow(), "apply_act must not be invoked on ScaleUp when streak read fails");

  // NoOp (current 4 == desired 4): must also fail closed without calling apply_act.
  fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(4, 4, "active")).unwrap()).unwrap();
  let err = run_with_report_and_io(
    &up_args,
    None,
    |_, _| Err("variables GET 503".into()),
    |_, _, _, _, _| {
      *called.borrow_mut() = true;
      Ok((false, false))
    },
  )
  .unwrap_err();
  assert!(err.contains("variables GET 503"), "unexpected error: {err}");
  assert!(!*called.borrow(), "apply_act must not be invoked on NoOp when streak read fails");
}

/// Clock and counts of a fake API. `latency` is how long every count takes to answer.
struct FakeRunners<F: FnMut(u32) -> Result<u32, String>> {
  now: u32,
  latency: u32,
  waits: usize,
  counts_at: Vec<u32>,
  limits: Vec<u32>,
  online_at: F,
}

impl<F: FnMut(u32) -> Result<u32, String>> FakeRunners<F> {
  fn new(latency: u32, online_at: F) -> Self {
    Self { now: 0, latency, waits: 0, counts_at: Vec::new(), limits: Vec::new(), online_at }
  }
}

impl<F: FnMut(u32) -> Result<u32, String>> RecountSource for FakeRunners<F> {
  fn wait(&mut self, secs: u32) {
    self.now += secs;
    self.waits += 1;
  }

  fn elapsed_secs(&mut self) -> u32 {
    self.now
  }

  fn count_online(&mut self, limit_secs: u32) -> Result<u32, String> {
    self.counts_at.push(self.now);
    self.limits.push(limit_secs);
    let online = (self.online_at)(self.now);
    self.now += self.latency;
    online
  }
}

/// Runs one act cycle over real files. `online_at` answers every recount.
fn act_cycle<F: FnMut(u32) -> Result<u32, String>>(
  dir: &Path,
  first_online: usize,
  current: u32,
  source: &mut FakeRunners<F>,
) -> Result<Value, String> {
  let path = |name: &str| dir.join(name).to_str().unwrap().to_owned();
  fs::write(path("runners.json"), serde_json::to_vec(&sample_runners(first_online, 0, 0)).unwrap()).unwrap();
  fs::write(path("ruleset.json"), serde_json::to_vec(&sample_ruleset(current, current, "active")).unwrap()).unwrap();
  let args: Vec<String> = [
    "--mode".into(),
    "act".into(),
    "--event-name".into(),
    "schedule".into(),
    "--up-streak".into(),
    "2".into(),
    "--runners-file".into(),
    path("runners.json"),
    "--ruleset-file".into(),
    path("ruleset.json"),
    "--out-ruleset-file".into(),
    path("out_ruleset.json"),
    "--out-streak-file".into(),
    path("out_streak.txt"),
  ]
  .into();
  run_with_report_and_io(&args, Some(source), resolve_streak_state, apply_act_mutations).map(|r| r.expect("act report"))
}

#[test]
fn a_lost_machine_lowers_at_the_end_of_the_window() {
  // One machine of six, then several machines of eight.
  for (first, current, target) in [(5, 3, 2), (4, 4, 2), (6, 4, 3), (0, 4, 2)] {
    let dir = tempdir().unwrap();
    let mut source = FakeRunners::new(0, |_| Ok(first as u32));
    let report = act_cycle(dir.path(), first, current, &mut source).unwrap();
    assert_eq!(source.counts_at, (1..=12).map(|n| n * 15).collect::<Vec<u32>>());
    assert_eq!((&report["action"], &report["target"]), (&json!("scale_down"), &json!(target)), "{first} runners");
    assert_eq!((&report["recounts"], &report["recount_secs"]), (&json!(12), &json!(180)));
    assert_eq!(report["can_advance_scale_up"], json!(false));
    let written: Value = serde_json::from_str(&fs::read_to_string(dir.path().join("out_ruleset.json")).unwrap()).unwrap();
    verify_unrelated_fields_preserved(&sample_ruleset(current, current, "active"), &written, target).unwrap();
  }
}

#[test]
fn a_returned_runner_ends_the_cycle_without_touching_the_ruleset() {
  let dir = tempdir().unwrap();
  let mut source = FakeRunners::new(0, |now| Ok(if now < 60 { 5 } else { 6 }));
  let report = act_cycle(dir.path(), 5, 3, &mut source).unwrap();
  assert_eq!(source.counts_at, vec![15, 30, 45, 60]);
  assert_eq!((&report["action"], &report["target"]), (&json!("noop"), &json!(3)));
  assert_eq!((&report["first_online_mq_runners"], &report["online_mq_runners"]), (&json!(5), &json!(6)));
  assert!(!dir.path().join("out_ruleset.json").exists());
}

#[test]
fn a_returned_runner_resets_a_pending_scale_up_streak() {
  // `act_cycle` starts from streak 2. Enough runners for the current concurrency and no more is a
  // steady run, with or without a recount, and a steady run writes 0.
  for (first, recounts) in [(6, 0), (5, 1)] {
    let dir = tempdir().unwrap();
    let mut source = FakeRunners::new(0, |_| Ok(6));
    let report = act_cycle(dir.path(), first, 3, &mut source).unwrap();
    assert_eq!((&report["action"], &report["recounts"]), (&json!("noop"), &json!(recounts)));
    assert_eq!((&report["up_streak"], &report["next_up_streak"]), (&json!(2), &json!(0)));
    assert_eq!(fs::read_to_string(dir.path().join("out_streak.txt")).unwrap(), "0\n");
    assert!(!dir.path().join("out_ruleset.json").exists());
  }
}

#[test]
fn more_runners_during_a_recount_neither_raise_nor_advance_the_streak() {
  // `act_cycle` starts from streak 2 on a scheduled run, so a first count of 8 would raise 3 -> 4.
  let dir = tempdir().unwrap();
  let mut source = FakeRunners::new(0, |_| Ok(8));
  let report = act_cycle(dir.path(), 5, 3, &mut source).unwrap();
  assert_eq!((&report["action"], &report["next_up_streak"]), (&json!("hold_for_scale_up"), &json!(2)));
  assert!(!dir.path().join("out_ruleset.json").exists());
  assert!(!dir.path().join("out_streak.txt").exists());
}

#[test]
fn different_counts_lower_to_the_value_for_the_highest_one() {
  let dir = tempdir().unwrap();
  let mut source = FakeRunners::new(0, |now| Ok(if now == 90 { 6 } else { 4 }));
  let report = act_cycle(dir.path(), 3, 4, &mut source).unwrap();
  assert_eq!((&report["action"], &report["target"]), (&json!("scale_down"), &json!(3)));
}

#[test]
fn a_failed_recount_fails_the_run_and_writes_nothing() {
  let dir = tempdir().unwrap();
  let mut source = FakeRunners::new(0, |now| if now < 30 { Ok(5) } else { Err("runners GET 503".into()) });
  let err = act_cycle(dir.path(), 5, 3, &mut source).unwrap_err();
  assert_eq!(err, "recount 2 failed, so the concurrency stays at 3: runners GET 503");
  assert!(!dir.path().join("out_ruleset.json").exists());
  assert!(!dir.path().join("out_streak.txt").exists());
}

#[test]
fn a_slow_api_neither_shortens_the_window_nor_passes_the_limit() {
  // Counts start at 15, 90 and 165. The one at 165 answers only at 225, but the window is measured
  // to the start of a count, so the run counts once more before it lowers.
  let dir = tempdir().unwrap();
  let mut source = FakeRunners::new(60, |_| Ok(5));
  let report = act_cycle(dir.path(), 5, 3, &mut source).unwrap();
  assert_eq!(source.counts_at, vec![15, 90, 165, 240]);
  assert_eq!(source.limits, vec![285, 210, 135, 60]);
  assert_eq!((&report["action"], &report["recount_secs"]), (&json!("scale_down"), &json!(240)));

  // An answer after the limit does not count, and no wait starts that would reach the limit: the
  // counts that end at 299 and at 285 are the last thing the run does.
  for (latency, counts_at, ended) in [(286, vec![15], 301), (284, vec![15], 299), (270, vec![15], 285), (140, vec![15, 170], 310)] {
    let dir = tempdir().unwrap();
    let mut source = FakeRunners::new(latency, |_| Ok(5));
    let err = act_cycle(dir.path(), 5, 3, &mut source).unwrap_err();
    assert!(err.contains("the concurrency stays at 3: no decision within 300 seconds"), "{latency}: {err}");
    assert_eq!((source.now, source.waits), (ended, counts_at.len()), "latency {latency}");
    assert_eq!(source.counts_at, counts_at, "latency {latency}");
    assert!(!dir.path().join("out_ruleset.json").exists());
  }

  // One second earlier there is room for one more count, and it may end exactly at the limit.
  let dir = tempdir().unwrap();
  let mut source = FakeRunners::new(269, |_| Ok(5));
  act_cycle(dir.path(), 5, 3, &mut source).unwrap_err();
  assert_eq!((source.counts_at, source.limits), (vec![15, 299], vec![285, 1]));
}

#[test]
fn a_ruleset_edited_during_the_recounts_is_not_overwritten() {
  // Someone sets the concurrency to 4, or edits another field, while the run counts again.
  let mut other_field = sample_ruleset(3, 3, "active");
  other_field["rules"][1]["parameters"]["check_response_timeout_minutes"] = json!(45);
  assert_ne!(other_field, sample_ruleset(3, 3, "active"));
  for edited in [sample_ruleset(4, 4, "active"), other_field] {
    let dir = tempdir().unwrap();
    let ruleset_path = dir.path().join("ruleset.json");
    let mut source = FakeRunners::new(0, |now| {
      if now == 90 {
        fs::write(&ruleset_path, serde_json::to_vec(&edited).unwrap()).unwrap();
      }
      Ok(5)
    });
    let err = act_cycle(dir.path(), 5, 3, &mut source).unwrap_err();
    assert_eq!(source.counts_at.len(), 12, "the edit is found after the last recount");
    assert!(err.contains("ruleset changed concurrently"), "unexpected error: {err}");
    assert!(!dir.path().join("out_ruleset.json").exists());
    assert!(!dir.path().join("out_streak.txt").exists());
  }
}

#[test]
fn only_a_shortage_in_act_mode_counts_again() {
  for (first, current) in [(6, 3), (8, 3), (4, 2), (3, 2)] {
    let dir = tempdir().unwrap();
    let mut source = FakeRunners::new(0, |_| Err("must not count again".into()));
    let report = act_cycle(dir.path(), first, current, &mut source).unwrap();
    assert_eq!((&report["recounts"], &report["recount_secs"]), (&json!(0), &json!(0)), "{first} at {current}");
  }
}

#[test]
fn recordings_are_validated_and_need_a_runners_file() {
  let err = parse_args(&["--recounts-file".into(), "recounts.json".into()]).unwrap_err();
  assert_eq!(err, "--recounts-file requires --runners-file");

  let dir = tempdir().unwrap();
  let path = dir.path().join("recounts.json");
  let path = path.to_str().unwrap();
  let opts = parse_args(&["--runners-file", path, "--recounts-file", path].map(str::to_owned)).unwrap();
  for (recording, expected) in [
    (json!({}), "must be a JSON array"),
    (json!([{ "elapsed_secs": -1 }]), "recounts[0] missing u32 elapsed_secs"),
    (json!([{ "elapsed_secs": 15, "ended_secs": 14 }]), "recounts[0] ended_secs must be a u32 that is not before"),
    (json!([{ "elapsed_secs": 15, "ended_secs": "20" }]), "recounts[0] ended_secs must be a u32 that is not before"),
  ] {
    fs::write(path, serde_json::to_vec(&recording).unwrap()).unwrap();
    let err = RecordedRecounts::load(&opts).err().expect("invalid recording");
    assert!(err.contains(expected), "unexpected error: {err}");
  }
}

#[test]
fn output_within_returns_the_answer_and_kills_a_command_that_hangs() {
  let mut quick = Command::new("sh");
  // 200 kB does not fit in a pipe, so this also shows that the output is drained.
  quick.args(["-c", "head -c 200000 /dev/zero; echo oops >&2; exit 3"]);
  let output = output_within(quick, Duration::from_secs(60)).unwrap();
  assert_eq!((output.status.code(), output.stdout.len(), output.stderr.as_slice()), (Some(3), 200_000, &b"oops\n"[..]));

  let started = Instant::now();
  let mut hangs = Command::new("sleep");
  hangs.arg("60");
  let err = output_within(hangs, Duration::from_secs(1)).unwrap_err();
  assert_eq!(err, "no answer within 1 seconds");
  assert!(started.elapsed() < Duration::from_secs(30), "the hung command was not killed");
}
