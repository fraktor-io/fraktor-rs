// SPDX-License-Identifier: Apache-2.0
use std::fs;

use serde_json::{json, Value};
use workflows_domain::contract::{TOOLS_REPLAYS, TOOLS_SPLIT};

use super::{check_tools_job, check_tools_needs, check_tools_receipts, receipt_mismatch, step_if, Owners};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../..");
/// The parts of `TOOLS_SPLIT` in these tests.
const PARTS: [&str; 3] = ["--doc", "--test a", "--test b"];
/// Plans for one, two and four shards.
const ONE: &str =
  r#"{"--doc":1,"--test a":1,"--test b":1,"Crates":1,"Domains":1,"Draft":1,"Readiness":1,"Shards":1,"SynTests":1}"#;
const TWO: &str =
  r#"{"--doc":2,"--test a":1,"--test b":2,"Crates":2,"Domains":2,"Draft":2,"Readiness":1,"Shards":2,"SynTests":2}"#;
const FOUR: &str =
  r#"{"--doc":4,"--test a":1,"--test b":3,"Crates":2,"Domains":4,"Draft":4,"Readiness":1,"Shards":4,"SynTests":3}"#;

fn ci() -> Value {
  pr_signal_yaml::parse(&fs::read(format!("{ROOT}/.github/workflows/ci.yml")).unwrap()).unwrap()
}

fn record(run: u64, attempt: u32, shard: usize, steps: &[&str]) -> Value {
  json!({"run": run, "attempt": attempt, "lane": format!("tools-{shard}"), "steps": steps, "status": "pass"})
}

const FIRST: [&str; 4] = ["Readiness", TOOLS_SPLIT, TOOLS_REPLAYS, "--test a"];
const OTHERS: [&str; 9] =
  ["Draft", "Crates", "Domains", "Shards", "SynTests", TOOLS_SPLIT, TOOLS_REPLAYS, "--doc", "--test b"];

fn parts() -> Vec<String> {
  PARTS.map(str::to_owned).into()
}

/// The receipts of the two shards of `TWO`.
fn records(run: u64, attempt: u32) -> [Value; 2] {
  [record(run, attempt, 1, &FIRST), record(run, attempt, 2, &OTHERS)]
}

fn needs(count: &str, owners: &str, receipts: &[Value]) -> Value {
  let outputs = (1..).zip(receipts).map(|(shard, receipt)| (format!("receipt-{shard}"), json!(receipt.to_string())));
  json!({
    "pr-ci-jobs": {"outputs": {"run-check-tools": "true"}},
    "matrix-plan": {"outputs": {"check-tools-shard-count": count, "check-tools-owners": owners}},
    "check-tools": {"result": "success", "outputs": Value::Object(outputs.collect())}
  })
}

fn receipts(needs: &Value) -> Result<(), String> {
  let expected = |lane: &str, steps: &[String]| {
    let shard = lane.strip_prefix("tools-").and_then(|shard| shard.parse().ok()).ok_or("no shard")?;
    Ok(record(321, 2, shard, &steps.iter().map(String::as_str).collect::<Vec<_>>()))
  };
  check_tools_receipts(needs, || Ok(parts()), expected).map_err(|error| error.to_string())
}

fn refusal(needs: &Value) -> String {
  receipts(needs).unwrap_err()
}

#[test]
fn receipt_from_an_earlier_attempt_is_rejected_and_asks_for_a_full_rerun() {
  let [first, _] = records(321, 2);
  assert_eq!(
    refusal(&needs("2", TWO, &[first, record(321, 1, 2, &OTHERS)])),
    "incorrect producer or failed tools-2 receipt: it was recorded in attempt 1 of this run, not attempt 2; rerun all \
     jobs with `gh run rerun 321`, because `--failed` does not renew the receipts of the jobs that passed"
  );
}

#[test]
fn receipts_of_every_shard_from_this_attempt_are_accepted() {
  let steps = ["Draft", "Readiness", "Crates", "Domains", "Shards", "SynTests", TOOLS_SPLIT, TOOLS_REPLAYS];
  let all = [steps.as_slice(), &PARTS].concat();
  let four = [
    record(321, 2, 1, &FIRST),
    record(321, 2, 2, &["Crates", TOOLS_SPLIT, TOOLS_REPLAYS]),
    record(321, 2, 3, &["SynTests", TOOLS_SPLIT, TOOLS_REPLAYS, "--test b"]),
    record(321, 2, 4, &["Draft", "Domains", "Shards", TOOLS_SPLIT, TOOLS_REPLAYS, "--doc"]),
  ];
  assert_eq!(receipts(&needs("1", ONE, &[record(321, 2, 1, &all)])), Ok(()));
  assert_eq!(receipts(&needs("2", TWO, &records(321, 2))), Ok(()));
  assert_eq!(receipts(&needs("4", FOUR, &four)), Ok(()));
  // The receipt lists the steps of the plan, so one of another plan does not count.
  assert_eq!(refusal(&needs("4", TWO, &four)), "incorrect producer or failed tools-2 receipt");
}

#[test]
fn each_shard_needs_its_own_receipt() {
  for shard in [1, 2] {
    for lost in [Value::Null, json!("")] {
      let mut needs = needs("2", TWO, &records(321, 2));
      needs["check-tools"]["outputs"][format!("receipt-{shard}")] = lost;
      assert_eq!(refusal(&needs), format!("missing tools receipt of shard {shard}"));
    }
  }
  let [first, second] = records(321, 2);
  let twice = [first.clone(), first.clone()];
  assert_eq!(refusal(&needs("2", TWO, &twice)), "incorrect producer or failed tools-2 receipt");
  assert_eq!(refusal(&needs("2", TWO, &[second, first])), "incorrect producer or failed tools-1 receipt");
  assert_eq!(refusal(&needs("4", TWO, &records(321, 2))), "missing tools receipt of shard 3");
}

/// The receipt of a shard that left out one part of the plan, or ran the part of another shard,
/// does not count, although every step of it succeeded.
#[test]
fn a_receipt_without_a_part_of_the_plan_is_refused() {
  let lost: Vec<_> = OTHERS.into_iter().filter(|name| *name != "--test b").collect();
  let moved = [FIRST.as_slice(), &["--test b"]].concat();
  let [first, second] = records(321, 2);
  let refused = |records: &[Value]| refusal(&needs("2", TWO, records));
  assert_eq!(refused(&[first, record(321, 2, 2, &lost)]), "incorrect producer or failed tools-2 receipt");
  assert_eq!(refused(&[record(321, 2, 1, &moved), second]), "incorrect producer or failed tools-1 receipt");
}

#[test]
fn a_shard_leaves_a_receipt_only_for_exactly_its_own_parts() {
  let owners = Owners::parse(TWO, &parts()).unwrap();
  assert_eq!(owners.steps(1), ["Readiness", TOOLS_SPLIT, TOOLS_REPLAYS]);
  assert_eq!((owners.parts(1), owners.parts(2)), (vec!["--test a".into()], vec!["--doc".into(), "--test b".into()]));
  assert!(owners.parts(3).is_empty());
  let outcomes = |shard: u32, outputs: Value| {
    let succeeded = |id: String| (id, json!({ "outcome": "success" }));
    let mut outcomes: Value = owners.steps(shard).into_iter().map(succeeded).collect();
    outcomes[TOOLS_SPLIT]["outputs"] = outputs;
    outcomes
  };
  let verdict = |shard: u32, outputs: Value| owners.receipt(shard, &outcomes(shard, outputs)).map(|_| ());
  let ran = |parts: &[&str]| json!({ "parts": json!(parts).to_string() });
  assert_eq!(verdict(1, ran(&["--test a"])), Ok(()));
  assert_eq!(verdict(2, ran(&["--test b", "--doc"])), Ok(()));
  assert_eq!(verdict(3, ran(&[])), Ok(()));
  for (shard, outputs, reason) in [
    (2, ran(&["--doc"]), "Workflow did not run --test b"),
    (1, ran(&[]), "Workflow did not run --test a"),
    (1, ran(&["--test a", "--test b"]), "Workflow ran --test b, which another shard runs"),
    (3, ran(&["--doc"]), "Workflow ran --doc, which another shard runs"),
    (3, json!({}), "Workflow does not say which parts it ran"),
    (1, json!({ "parts": "--test a" }), "Workflow does not say which parts it ran"),
  ] {
    assert_eq!(verdict(shard, outputs), Err(reason.to_owned()));
  }
  // A step counts before the parts, and a plan without a name before both.
  let mut failed = outcomes(1, ran(&[]));
  failed["Readiness"]["outcome"] = json!("failure");
  assert_eq!(owners.receipt(1, &failed), Err("missing success for Readiness".to_owned()));
  for (plan, reason) in [
    (TWO.replace(r#""Draft":2,"#, ""), "check-tools-owners: no shard runs Draft"),
    (TWO.replace('{', r#"{"Other":1,"#), "check-tools-owners: unknown step Other"),
  ] {
    assert_eq!(Owners::parse(&plan, &parts()).unwrap().receipt(1, &failed), Err(reason.to_owned()));
  }
  // The shard of another step is not for this one to judge.
  let elsewhere = Owners::parse(&TWO.replace(r#""Draft":2"#, r#""Draft":9"#), &parts()).unwrap();
  assert!(elsewhere.receipt(1, &outcomes(1, ran(&["--test a"]))).is_ok());
}

/// A plan that leaves a step or a part without a shard would let it run nowhere.
#[test]
fn a_plan_without_a_shard_for_each_step_and_part_is_refused() {
  for (count, owners, reason) in [
    ("", TWO, "matrix-plan gives check-tools \"\" shards"),
    ("3", TWO, "matrix-plan gives check-tools \"3\" shards"),
    ("02", TWO, "matrix-plan gives check-tools \"02\" shards"),
    ("2", FOUR, "check-tools-owners: none of the 2 shards runs Draft"),
    (
      "2",
      &TWO.replace(r#""Readiness":1"#, r#""Readiness":0"#),
      "check-tools-owners: none of the 2 shards runs Readiness",
    ),
    ("2", &TWO.replace("a\":1", "a\":3"), "check-tools-owners: none of the 2 shards runs --test a"),
    ("2", &TWO.replace(r#""--test b":2,"#, ""), "check-tools-owners: no shard runs --test b"),
    ("2", &TWO.replace('{', r#"{"--test c":1,"#), "check-tools-owners: unknown step --test c"),
    ("2", &TWO.replace(r#""Draft":2,"#, ""), "check-tools-owners: no shard runs Draft"),
    ("2", &TWO.replace("Draft", "Drafts"), "check-tools-owners: no shard runs Draft"),
    ("2", &TWO.replace('{', r#"{"Other":1,"#), "check-tools-owners: unknown step Other"),
    ("2", "", "check-tools-owners: EOF while parsing a value at line 1 column 0"),
  ] {
    assert_eq!(refusal(&needs(count, owners, &records(321, 2))), reason);
  }
}

#[test]
fn a_skipped_job_needs_receipts_only_when_it_was_selected() {
  let mut needs = needs("2", TWO, &[]);
  needs["check-tools"]["result"] = json!("skipped");
  needs["pr-ci-jobs"]["outputs"]["run-check-tools"] = json!("false");
  assert_eq!(receipts(&needs), Ok(()));
  for selected in ["true", ""] {
    needs["pr-ci-jobs"]["outputs"]["run-check-tools"] = json!(selected);
    assert_eq!(refusal(&needs), "missing tools receipt of shard 1");
  }
}

/// Shards that all ended well do not count when `check-tools-gate` found another number of them.
#[test]
fn the_matrix_counts_only_with_its_gate() {
  let verdict = |required: &str, tools: &str, gate: &str| {
    check_tools_needs(&json!({
      "check-tests": {"result": "success"},
      "check-lints": {"result": "success"},
      "check-tools": {"result": tools},
      "check-tools-gate": {"result": gate},
      "pr-ci-jobs": {"outputs": {"run-check-tools": required}}
    }))
    .map_err(|error| error.to_string())
  };
  assert_eq!(verdict("true", "success", "success"), Ok(()));
  assert_eq!(verdict("false", "skipped", "skipped"), Ok(()));
  for (required, tools, gate) in [
    ("true", "success", "failure"),
    ("true", "success", "skipped"),
    ("true", "success", "cancelled"),
    ("true", "skipped", "skipped"),
    ("true", "failure", "skipped"),
    ("false", "success", "failure"),
    ("false", "failure", "skipped"),
  ] {
    assert_eq!(
      verdict(required, tools, gate),
      Err(format!(
        "invalid check-tools gate verdict: tests=\"success\" lints=\"success\" tools=\"{tools}\" \
         tools_gate=\"{gate}\" tools_required={required}"
      ))
    );
  }
}

#[test]
fn other_mismatches_do_not_suggest_a_rerun() {
  let steps = FIRST;
  let mut failed = record(321, 1, 1, &steps);
  failed["status"] = json!("fail");
  for wrong in [record(322, 1, 1, &steps), record(322, 2, 1, &steps), failed] {
    assert_eq!(
      receipt_mismatch("lints", &wrong, &record(321, 2, 1, &steps)),
      "incorrect producer or failed lints receipt",
      "{wrong}"
    );
  }
}

/// The job of `ci.yml` satisfies the contract, and each change that would drop a step, a shard, a
/// replay, or a receipt, or that lets the cache differ from what the job builds, breaks it.
#[test]
fn the_job_contract_names_what_each_shard_runs() {
  let ci = ci();
  let job = &ci["jobs"]["check-tools"];
  assert!(check_tools_job(job));

  let steps = job["steps"].as_array().unwrap();
  let at = |pred: &dyn Fn(&Value) -> bool| steps.iter().position(pred).unwrap();
  let id = |id: &str| at(&|step| step["id"] == id);
  let cache = at(&|step| step["with"].get("shared-key").is_some());
  let step = |index: usize, field: &str| format!("/steps/{index}/{field}");
  let differential = at(&|step| step["name"] == "quint shards differential (#2620)");
  let matrix = &job["strategy"]["matrix"]["shard"];
  let extended = |index: usize, from: &str, to: &str| {
    let run = steps[index]["run"].as_str().unwrap();
    assert!(run.contains(from), "{from}");
    json!(run.replace(from, to))
  };
  let workspaces = steps[cache]["with"]["workspaces"].as_str().unwrap();
  let fixed_shard = json!("${{ matrix.shard == 1 }}");
  for (path, value) in [
    ("/needs".to_owned(), json!(["pr-ci-jobs", "schedule-gate"])),
    ("/if".to_owned(), json!(workflows_domain::SELECT_TOOLS)),
    ("/timeout-minutes".to_owned(), json!(30)),
    ("/strategy/matrix/shard".to_owned(), json!([1, 2])),
    ("/strategy/matrix".to_owned(), json!({ "shard": matrix, "exclude": [{ "shard": 2 }] })),
    ("/strategy/fail-fast".to_owned(), json!(true)),
    ("/outputs/receipt-2".to_owned(), json!("${{ steps.receipt.outputs.receipt }}")),
    ("/outputs/receipt-16".to_owned(), json!("")),
    (step(id("Draft"), "if"), json!(step_if("Crates"))),
    (step(id("Readiness"), "if"), json!("${{ matrix.shard == 2 }}")),
    (step(id("Crates"), "if"), fixed_shard.clone()),
    (step(id("Domains"), "if"), fixed_shard.clone()),
    (step(id("Shards"), "if"), fixed_shard.clone()),
    (step(id("SynTests"), "if"), fixed_shard.clone()),
    (step(differential, "if"), fixed_shard.clone()),
    (step(id("Crates"), "run"), extended(id("Crates"), "--workspace --all-targets", "--all-targets")),
    (step(id("Domains"), "run"), extended(id("Domains"), "cargo test", "echo cargo test")),
    (step(id("Readiness"), "run"), extended(id("Readiness"), "cargo test", "echo cargo test")),
    (step(id(TOOLS_SPLIT), "run"), extended(id(TOOLS_SPLIT), "${{ matrix.shard }}/", "1/")),
    (step(id(TOOLS_SPLIT), "run"), extended(id(TOOLS_SPLIT), "tool-replays --shard", "tool-replays || true --shard")),
    (step(id(TOOLS_SPLIT), "run"), extended(id(TOOLS_SPLIT), "-- xtask-tests", "-- matrix-plan")),
    (step(id("Replays"), "if"), fixed_shard),
    (step(id("Replays"), "run"), extended(id("Replays"), " --check-selection", "")),
    (step(id("Replays"), "run"), extended(id("Replays"), "${{ matrix.shard }}/", "1/")),
    (step(id("receipt"), "run"), extended(id("receipt"), "${{ matrix.shard }}", "1")),
    (step(id("receipt"), "env/CHECK_TOOLS_OWNERS"), json!(TWO)),
    (step(cache, "with/workspaces"), json!(workspaces.replace("tools/syn-check\n", ""))),
    (step(cache, "with/workspaces"), json!(format!("{workspaces}tools/syn-check\n"))),
    (step(cache, "with/workspaces"), json!(format!("{workspaces}tools/other\n"))),
    (step(cache, "with/cache-targets"), json!(true)),
    (step(cache, "with/shared-key"), json!("check-tools-${{ matrix.shard }}")),
  ] {
    let mut changed = job.clone();
    let target = changed.pointer_mut(&path).unwrap_or_else(|| panic!("{path}"));
    assert_ne!(*target, value, "{path}");
    *target = value;
    assert!(!check_tools_job(&changed), "{path} = {:?}", changed.pointer(&path));
  }

  // A condition would let a shard leave out its part of the root package.
  let mut conditional = job.clone();
  conditional["steps"][id(TOOLS_SPLIT)]["if"] = json!("${{ matrix.shard == 1 }}");
  assert!(!check_tools_job(&conditional), "a shard without its part");

  let mut late_cache = job.clone();
  let moved = late_cache["steps"].as_array_mut().unwrap();
  let step = moved.remove(cache);
  moved.insert(id(TOOLS_SPLIT), step);
  assert!(!check_tools_job(&late_cache), "the cache after cargo-build-jobs");

  let setup = at(&|step| step["name"] == "npm ci");
  let fetch = at(&|step| step["uses"] == "./.github/actions/itf-cache-fetch");
  let moved_fetch = |to: Option<usize>| {
    let mut changed = job.clone();
    let steps = changed["steps"].as_array_mut().unwrap();
    let step = steps.remove(fetch);
    if let Some(to) = to {
      steps.insert(to, step);
    }
    changed
  };
  assert!(check_tools_job(&moved_fetch(Some(fetch))));
  assert!(!check_tools_job(&moved_fetch(Some(setup))), "code of packages before the keys of the bucket");
  assert!(!check_tools_job(&moved_fetch(None)), "no fetch");
  for late in ["Shards", "SynTests"] {
    let mut early = job.clone();
    let steps = early["steps"].as_array_mut().unwrap();
    let step = steps.remove(id(late));
    steps.insert(setup, step);
    assert!(!check_tools_job(&early), "{late} before the tools are installed");
  }
}
