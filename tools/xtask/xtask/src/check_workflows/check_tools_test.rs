// SPDX-License-Identifier: Apache-2.0
use std::fs;

use serde_json::{json, Value};
use workflows_domain::contract::TOOLS_SHARD_IF;

use super::{check_tools_job, check_tools_receipts, receipt_mismatch, REPLAYS_COMMAND};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../..");

fn ci() -> Value {
  pr_signal_yaml::parse(&fs::read(format!("{ROOT}/.github/workflows/ci.yml")).unwrap()).unwrap()
}

fn record(run: u64, attempt: u32, shard: usize) -> Value {
  json!({"run": run, "attempt": attempt, "lane": format!("tools-{shard}"), "status": "pass"})
}

fn records(run: u64, attempt: u32) -> [Value; 2] {
  [record(run, attempt, 1), record(run, attempt, 2)]
}

fn needs(receipts: &[Value; 2]) -> Value {
  json!({
    "pr-ci-jobs": {"outputs": {"run-check-tools": "true"}},
    "check-tools": {
      "result": "success",
      "outputs": {"receipt-1": receipts[0].to_string(), "receipt-2": receipts[1].to_string()}
    }
  })
}

fn refusal(needs: &Value) -> String {
  check_tools_receipts(needs, records(321, 2)).unwrap_err().to_string()
}

#[test]
fn receipt_from_an_earlier_attempt_is_rejected_and_asks_for_a_full_rerun() {
  assert_eq!(
    refusal(&needs(&[record(321, 2, 1), record(321, 1, 2)])),
    "incorrect producer or failed tools-2 receipt: it was recorded in attempt 1 of this run, not attempt 2; rerun all \
     jobs with `gh run rerun 321`, because `--failed` does not renew the receipts of the jobs that passed"
  );
}

#[test]
fn receipts_of_both_shards_from_this_attempt_are_accepted() {
  assert!(check_tools_receipts(&needs(&records(321, 2)), records(321, 2)).is_ok());
}

#[test]
fn each_shard_needs_its_own_receipt() {
  for shard in [1, 2] {
    for lost in [Value::Null, json!("")] {
      let mut needs = needs(&records(321, 2));
      needs["check-tools"]["outputs"][format!("receipt-{shard}")] = lost;
      assert_eq!(refusal(&needs), format!("missing tools receipt of shard {shard}"));
    }
  }
  let [first, second] = records(321, 2);
  assert_eq!(refusal(&needs(&[first.clone(), first.clone()])), "incorrect producer or failed tools-2 receipt");
  assert_eq!(refusal(&needs(&[second, first])), "incorrect producer or failed tools-1 receipt");
}

#[test]
fn a_skipped_job_needs_receipts_only_when_it_was_selected() {
  let mut needs = json!({
    "pr-ci-jobs": {"outputs": {"run-check-tools": "false"}},
    "check-tools": {"result": "skipped", "outputs": {}}
  });
  assert!(check_tools_receipts(&needs, records(321, 2)).is_ok());
  for selected in ["true", ""] {
    needs["pr-ci-jobs"]["outputs"]["run-check-tools"] = json!(selected);
    assert_eq!(refusal(&needs), "missing tools receipt of shard 1");
  }
}

#[test]
fn other_mismatches_do_not_suggest_a_rerun() {
  let mut failed = record(321, 1, 1);
  failed["status"] = json!("fail");
  for wrong in [record(322, 1, 1), record(322, 2, 1), failed] {
    assert_eq!(
      receipt_mismatch("lints", &wrong, &record(321, 2, 1)),
      "incorrect producer or failed lints receipt",
      "{wrong}"
    );
  }
}

/// The job of `ci.yml` satisfies the contract, and each change that would drop a step, a shard, a
/// replay, or a receipt, or that lets a cache differ from what its shard builds, breaks it.
#[test]
fn the_job_contract_names_what_each_shard_runs() {
  let ci = ci();
  let job = &ci["jobs"]["check-tools"];
  assert!(check_tools_job(job));

  let steps = job["steps"].as_array().unwrap();
  let at = |pred: &dyn Fn(&Value) -> bool| steps.iter().position(pred).unwrap();
  let id = |id: &str| at(&|step| step["id"] == id);
  let cache = |shard: usize| at(&|step| step["with"]["shared-key"] == format!("check-tools-{shard}"));
  let step = |index: usize, field: &str| format!("/steps/{index}/{field}");
  let extended = |index: usize, from: &str, to: &str| {
    let run = steps[index]["run"].as_str().unwrap();
    assert!(run.contains(from), "{from}");
    json!(run.replace(from, to))
  };
  let workspaces = |shard: usize| steps[cache(shard)]["with"]["workspaces"].as_str().unwrap().to_owned();
  let other_shard = json!("${{ matrix.shard == 1 }}");
  for (path, value) in [
    ("/strategy/matrix/shard".to_owned(), json!([1])),
    ("/strategy/matrix".to_owned(), json!({ "shard": [1, 2], "exclude": [{ "shard": 2 }] })),
    ("/strategy/fail-fast".to_owned(), json!(true)),
    ("/outputs/receipt-2".to_owned(), json!("${{ steps.receipt.outputs.receipt }}")),
    (step(id("Workflow"), "if"), json!("${{ matrix.shard == 2 }}")),
    (step(id("Crates"), "if"), other_shard.clone()),
    (step(id("Shards"), "if"), other_shard.clone()),
    (step(id("SynTests"), "if"), other_shard.clone()),
    (step(id("Crates"), "run"), extended(id("Crates"), "--workspace --all-targets", "--all-targets")),
    (step(id("Workflow"), "run"), extended(id("Workflow"), "cargo test", "echo cargo test")),
    (step(id("Replays"), "if"), other_shard),
    (step(id("Replays"), "run"), extended(id("Replays"), " --unit-owner tools/syn-check/Cargo.toml=2", "")),
    (step(id("receipt"), "run"), extended(id("receipt"), "${{ matrix.shard }}", "1")),
    (step(cache(1), "with/workspaces"), json!(format!("{}tools/syn-check\n", workspaces(1)))),
    (step(cache(2), "with/workspaces"), json!(workspaces(2).replace("tools/syn-check\n", ""))),
    (step(cache(2), "with/workspaces"), json!(format!("{}tools/syn-check\n", workspaces(2)))),
    (step(cache(2), "with/cache-targets"), json!(true)),
    (step(cache(2), "with/shared-key"), json!("check-tools-1")),
  ] {
    let mut changed = job.clone();
    let target = changed.pointer_mut(&path).unwrap_or_else(|| panic!("{path}"));
    assert_ne!(*target, value, "{path}");
    *target = value;
    assert!(!check_tools_job(&changed), "{path} = {:?}", changed.pointer(&path));
  }

  let mut late_cache = job.clone();
  let moved = late_cache["steps"].as_array_mut().unwrap();
  let step = moved.remove(cache(1));
  moved.insert(id("Workflow"), step);
  assert!(!check_tools_job(&late_cache), "the cache after cargo-build-jobs");
}

/// Each shard checks the replays whose step it runs. A replay that the wrong shard checks would
/// fail there, and no shard would check it if the owners named a third one.
#[test]
fn every_tool_replay_is_checked_by_the_shard_that_runs_its_step() {
  let ci = ci();
  let steps = ci["jobs"]["check-tools"]["steps"].as_array().unwrap();
  let mut checked = [0, 0];
  for entry in fs::read_dir(format!("{ROOT}/mbt-replays")).unwrap() {
    let path = entry.unwrap().path();
    if path.extension().is_none_or(|extension| extension != "json") {
      continue;
    }
    let row: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let Some(manifest) = row["manifest"].as_str() else { continue };
    if row["job"] != "check" || row["selection_tracking_issue"].is_u64() {
      continue;
    }
    let owner = 1 + usize::from(REPLAYS_COMMAND.contains(&format!("--unit-owner {manifest}=2")));
    let step = steps.iter().find(|step| step["name"] == row["step"]);
    assert_eq!(step.and_then(|step| step["if"].as_str()), Some(TOOLS_SHARD_IF[owner - 1]), "{}", path.display());
    checked[owner - 1] += 1;
  }
  assert!(checked.iter().all(|count| *count > 0), "{checked:?}");
}
