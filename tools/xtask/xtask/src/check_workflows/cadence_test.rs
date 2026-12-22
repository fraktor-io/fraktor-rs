// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  time::{SystemTime, UNIX_EPOCH},
};

use workflows_domain::cadence::{check_week_cadence, CadenceFault, DaySchedule, WeekSchedule, DAYS_PER_WEEK};

use super::{check_in_dir, parse_crons_to_week, CadenceCheckFault};

fn repo_workflows_dir() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..").join(".github/workflows")
}

fn copy_real_workflows(tag: &str) -> PathBuf {
  let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
  let dir = std::env::temp_dir().join(format!("fraktor-cadence-{tag}-{}-{nanos}", std::process::id()));
  fs::create_dir_all(&dir).unwrap();
  for entry in fs::read_dir(repo_workflows_dir()).unwrap() {
    let path = entry.unwrap().path();
    if path.is_file() {
      fs::copy(&path, dir.join(path.file_name().unwrap())).unwrap();
    }
  }
  dir
}

fn replace_in_file(dir: &Path, file: &str, from: &str, to: &str) {
  let path = dir.join(file);
  let text = fs::read_to_string(&path).unwrap();
  assert!(text.contains(from), "{file} does not contain `{from}`");
  fs::write(&path, text.replacen(from, to, 1)).unwrap();
}

fn day_of(mins: &[u16]) -> DaySchedule {
  let mut minutes = [0u16; 8];
  for (i, &m) in mins.iter().enumerate() {
    minutes[i] = m;
  }
  DaySchedule { count: mins.len(), overflow: false, minutes }
}

#[test]
fn real_workflows_pass_invariant_one() {
  assert_eq!(check_in_dir(&repo_workflows_dir()), Ok(()));
}

#[test]
fn domain_boundaries_all_weekdays_and_all_cross_day_gaps() {
  // Empty week -> EmptySchedule
  let empty = WeekSchedule { days: [DaySchedule::EMPTY; DAYS_PER_WEEK] };
  assert_eq!(check_week_cadence(&empty), Some(CadenceFault::EmptySchedule));

  // Every weekday 0..7: 179 min fails TooFrequent, 180 min passes, duplicate fails
  // UnsortedOrDuplicate, >= 1440 fails InvalidMinute, overflow fails TooFrequent.
  for d in 0..DAYS_PER_WEEK {
    let mut w_179 = empty;
    w_179.days[d] = day_of(&[100, 279]);
    assert_eq!(check_week_cadence(&w_179), Some(CadenceFault::TooFrequent), "day {d} 179m");

    let mut w_180 = empty;
    w_180.days[d] = day_of(&[100, 280]);
    assert_eq!(check_week_cadence(&w_180), None, "day {d} 180m");

    let mut w_dup = empty;
    w_dup.days[d] = day_of(&[100, 100]);
    assert_eq!(check_week_cadence(&w_dup), Some(CadenceFault::UnsortedOrDuplicate), "day {d} dup");

    let mut w_inv = empty;
    w_inv.days[d] = day_of(&[1440]);
    assert_eq!(check_week_cadence(&w_inv), Some(CadenceFault::InvalidMinute), "day {d} invalid");

    let mut w_ovf = empty;
    w_ovf.days[d] = DaySchedule { count: 8, overflow: true, minutes: [0; 8] };
    assert_eq!(check_week_cadence(&w_ovf), Some(CadenceFault::TooFrequent), "day {d} overflow");
  }

  // Every cross-day boundary (d -> (d+1) % 7): 179 min fails WrapAroundTooClose, 180 min passes.
  for d in 0..DAYS_PER_WEEK {
    let next = (d + 1) % DAYS_PER_WEEK;
    let mut w_179 = empty;
    w_179.days[d] = day_of(&[1380]); // 23:00 -> 60m to midnight
    w_179.days[next] = day_of(&[119]); // 01:59 -> 60 + 119 = 179m
    assert_eq!(check_week_cadence(&w_179), Some(CadenceFault::WrapAroundTooClose), "boundary {d}->{next} 179m");

    let mut w_180 = empty;
    w_180.days[d] = day_of(&[1380]);
    w_180.days[next] = day_of(&[120]); // 02:00 -> 60 + 120 = 180m
    assert_eq!(check_week_cadence(&w_180), None, "boundary {d}->{next} 180m");
  }
}

#[test]
fn cron_parser_table_cases() {
  // Valid forms: dow 7 (Sunday), 0,7 dedup within single cron, range, step, list, single-cron dup
  let valid_cases: &[(&[&str], Option<CadenceFault>)] = &[
    (&["0 12 * * 7"], None),
    (&["0,0 12 * * 0,7"], None),
    (&["15 0-21/3 * * 1-5"], None),
    (&["37 0,3,6,9,12,15,21 * * 6", "37 18 * * 6", "37 */3 * * 0-5"], None),
    // 9+ firings in a single day (including overlapping crons) sets overflow = true -> TooFrequent
    (&["0 */2 * * *"], Some(CadenceFault::TooFrequent)),
    (&["17 */3 * * *", "17 3 * * *"], Some(CadenceFault::TooFrequent)),
    (&["37 */3 * * *", "37 18 * * 6"], Some(CadenceFault::TooFrequent)),
    // Duplicate across separate crons within <=8 daily firings -> UnsortedOrDuplicate
    (&["17 0,3,9,15,21 * * *", "17 3 * * *"], Some(CadenceFault::UnsortedOrDuplicate)),
  ];
  for (crons, expected) in valid_cases {
    let owned: Vec<String> = crons.iter().map(|s| (*s).to_owned()).collect();
    let week = parse_crons_to_week(&owned).unwrap_or_else(|e| panic!("expected parse ok for {crons:?}, got {e:?}"));
    assert_eq!(check_week_cadence(&week), *expected, "crons={crons:?}");
  }

  // Unparseable forms: dom/month specified, day names, @hourly, step 0, reversed range,
  // out-of-range
  let bad_crons = [
    "@hourly",
    "57 3 1 * *",
    "57 3 * 1 *",
    "57 */3 * * MON-FRI",
    "*/0 * * * *",
    "0 5-2 * * *",
    "60 * * * *",
    "0 24 * * *",
    "0 0 * * 8",
    "0/1 * * * *",
  ];
  for cron in bad_crons {
    assert_eq!(parse_crons_to_week(&[cron.to_owned()]), Err(CadenceCheckFault::UnparseableCron), "cron={cron}");
  }
}

#[test]
fn negative_real_workflow_cron_and_timezone_mutations() {
  // Too-frequent cron (2h gap, no overlap with 03:17) -> Domain(TooFrequent)
  let dir = copy_real_workflows("hourly");
  replace_in_file(&dir, "ci.yml", "'17 0,6,9,12,15,18,21 * * *'", "'17 0,1,6,9,12,15,18,21 * * *'");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!((err.workflow.as_str(), err.fault), ("ci.yml", CadenceCheckFault::Domain(CadenceFault::TooFrequent)));

  // Two close crons -> Domain(TooFrequent)
  let dir = copy_real_workflows("close-crons");
  replace_in_file(&dir, "ci.yml", "'17 3 * * *'", "'17 2 * * *'");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!((err.workflow.as_str(), err.fault), ("ci.yml", CadenceCheckFault::Domain(CadenceFault::TooFrequent)));

  // Overlapping duplicate across ci.yml crons with >8 daily firings (17 */3 * * * + 17 3 * * * =
  // 9 firings/day) sets overflow = true -> Domain(TooFrequent)
  let dir = copy_real_workflows("ci-overflow-dup-cron");
  replace_in_file(&dir, "ci.yml", "'17 0,6,9,12,15,18,21 * * *'", "'17 */3 * * *'");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!((err.workflow.as_str(), err.fault), ("ci.yml", CadenceCheckFault::Domain(CadenceFault::TooFrequent)));

  // Overlapping duplicate across ci.yml crons with <=8 daily firings (17 0,3,9,15,21 * * * +
  // 17 3 * * * = 6 firings/day, duplicate at 03:17) -> Domain(UnsortedOrDuplicate)
  let dir = copy_real_workflows("ci-dup-cron");
  replace_in_file(&dir, "ci.yml", "'17 0,6,9,12,15,18,21 * * *'", "'17 0,3,9,15,21 * * *'");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(
    (err.workflow.as_str(), err.fault),
    ("ci.yml", CadenceCheckFault::Domain(CadenceFault::UnsortedOrDuplicate))
  );

  // Quint Saturday overlap -> Domain(TooFrequent)
  let dir = copy_real_workflows("quint-sat");
  replace_in_file(
    &dir,
    "quint-verify.yml",
    "    - cron: \"37 18 * * 6\"\n    # Every 3 hours (staggered): the 14 PR-budget shards over every spec (Saturday 18:37 belongs\n    # to the weekly Full run).\n    - cron: \"37 */3 * * 0-5\"\n    - cron: \"37 0,3,6,9,12,15,21 * * 6\"",
    "    - cron: \"0 18 * * 6\"\n    - cron: \"37 */3 * * *\"",
  );
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(
    (err.workflow.as_str(), err.fault),
    ("quint-verify.yml", CadenceCheckFault::Domain(CadenceFault::TooFrequent))
  );

  // Midnight wrap-around -> Domain(WrapAroundTooClose)
  let dir = copy_real_workflows("wrap");
  replace_in_file(&dir, "lean-verify.yml", "\"57 */3 * * *\"", "\"57 22 * * 6\"\n    - cron: \"57 0 * * 0\"");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(
    (err.workflow.as_str(), err.fault),
    ("lean-verify.yml", CadenceCheckFault::Domain(CadenceFault::WrapAroundTooClose))
  );

  // Timezone key on schedule entry -> UnparseableCron
  let dir = copy_real_workflows("timezone");
  replace_in_file(
    &dir,
    "lean-verify.yml",
    "    - cron: \"57 */3 * * *\"",
    "    - cron: \"57 */3 * * *\"\n      timezone: \"America/New_York\"",
  );
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!((err.workflow.as_str(), err.fault), ("lean-verify.yml", CadenceCheckFault::UnparseableCron));
}

#[test]
fn negative_permission_allowlist_and_non_heavy_positive() {
  let cases: &[(&str, &str)] = &[
    (
      "top-actions-write",
      "name: T\non:\n  workflow_dispatch:\npermissions:\n  actions: write\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
    ),
    (
      "job-actions-write",
      "name: T\non:\n  workflow_dispatch:\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    permissions:\n      actions: write\n    steps:\n      - run: echo hi\n",
    ),
    (
      "write-all",
      "name: T\non:\n  workflow_dispatch:\npermissions: write-all\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
    ),
    (
      "app-token-actions-write",
      "name: T\non:\n  workflow_dispatch:\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/create-github-app-token@f418cff399f7aef4c2f0ad47e25ca7a6abbdd6fc\n        with:\n          permission-actions: write\n",
    ),
    (
      "app-token-mixed-case-uses",
      "name: T\non:\n  workflow_dispatch:\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: Actions/Create-GitHub-App-Token@f418cff399f7aef4c2f0ad47e25ca7a6abbdd6fc\n        with:\n          permission-actions: write\n",
    ),
    (
      "app-token-mixed-case-with-key",
      "name: T\non:\n  workflow_dispatch:\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/create-github-app-token@f418cff399f7aef4c2f0ad47e25ca7a6abbdd6fc\n        with:\n          Permission-Actions: write\n",
    ),
    (
      "app-token-with-expr",
      "name: T\non:\n  workflow_dispatch:\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/create-github-app-token@f418cff399f7aef4c2f0ad47e25ca7a6abbdd6fc\n        with:\n          permission-actions: ${{ vars.ACTIONS_PERM }}\n",
    ),
    (
      "app-token-env-expr",
      "name: T\non:\n  workflow_dispatch:\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/create-github-app-token@f418cff399f7aef4c2f0ad47e25ca7a6abbdd6fc\n        env:\n          input_permission-actions: ${{ vars.ACTIONS_PERM }}\n",
    ),
    (
      "app-token-no-perms",
      "name: T\non:\n  workflow_dispatch:\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/create-github-app-token@f418cff399f7aef4c2f0ad47e25ca7a6abbdd6fc\n        with:\n          app-id: 1\n",
    ),
    (
      "missing-top-perms",
      "name: T\non:\n  workflow_dispatch:\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
    ),
  ];
  for (tag, yaml) in cases {
    let dir = copy_real_workflows(tag);
    fs::write(dir.join("rogue.yml"), yaml).unwrap();
    let err = check_in_dir(&dir).unwrap_err();
    let _ = fs::remove_dir_all(&dir);
    assert_eq!(
      (err.workflow.as_str(), err.fault),
      ("rogue.yml", CadenceCheckFault::UnauthorizedHeavyDispatch),
      "{tag}"
    );
  }

  // Local composite action invoking actions/create-github-app-token (case-insensitive) ->
  // UnauthorizedHeavyDispatch
  let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
  let gh_root = std::env::temp_dir().join(format!("fraktor-cadence-composite-{}-{nanos}", std::process::id()));
  let wf_dir = gh_root.join("workflows");
  let act_dir = gh_root.join("actions").join("rogue-token");
  fs::create_dir_all(&wf_dir).unwrap();
  fs::create_dir_all(&act_dir).unwrap();
  for entry in fs::read_dir(repo_workflows_dir()).unwrap() {
    let path = entry.unwrap().path();
    if path.is_file() {
      fs::copy(&path, wf_dir.join(path.file_name().unwrap())).unwrap();
    }
  }
  fs::write(
    act_dir.join("action.yml"),
    "name: Rogue Token\nruns:\n  using: composite\n  steps:\n    - uses: Actions/Create-GitHub-App-Token@v1\n      with:\n        permission-contents: read\n",
  )
  .unwrap();
  let err = check_in_dir(&wf_dir).unwrap_err();
  let _ = fs::remove_dir_all(&gh_root);
  assert_eq!(
    (err.workflow.as_str(), err.fault),
    ("actions/rogue-token/action.yml", CadenceCheckFault::UnauthorizedHeavyDispatch)
  );

  // Positive non-false-positive: mentioning docs-ci.yml without actions: write must pass.
  let dir = copy_real_workflows("docs-ci-ok");
  fs::write(
    dir.join("docs-helper.yml"),
    "name: Docs Helper\non:\n  workflow_dispatch:\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo 'gh workflow run docs-ci.yml --ref main'\n",
  )
  .unwrap();
  let res = check_in_dir(&dir);
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(res, Ok(()));
}

#[test]
fn negative_unclassified_runners_and_indirect_triggers() {
  // Direct non-hosted scheduled workflow -> UnclassifiedScheduledHeavy
  let dir = copy_real_workflows("unclassified-direct");
  fs::write(
    dir.join("rogue-scheduled.yml"),
    "name: Rogue\non:\n  schedule:\n    - cron: '11 */3 * * *'\npermissions: {}\njobs:\n  run:\n    runs-on: [self-hosted, linux, fraktor, fraktor-pr]\n    steps:\n      - run: echo hi\n",
  )
  .unwrap();
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(
    (err.workflow.as_str(), err.fault),
    ("rogue-scheduled.yml", CadenceCheckFault::UnclassifiedScheduledHeavy)
  );

  // workflow_run calling reusable ci.yml -> UnclassifiedScheduledHeavy
  let dir = copy_real_workflows("unclassified-workflow-run");
  fs::write(
    dir.join("rogue-chain.yml"),
    "name: Rogue Chain\non:\n  workflow_run:\n    workflows: [Labeler]\n    types: [completed]\npermissions: {}\njobs:\n  call:\n    uses: ./.github/workflows/ci.yml\n",
  )
  .unwrap();
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!((err.workflow.as_str(), err.fault), ("rogue-chain.yml", CadenceCheckFault::UnclassifiedScheduledHeavy));

  // Adding workflow_run trigger directly to lean-verify.yml -> InvalidHeavyTriggers
  let dir = copy_real_workflows("heavy-trigger");
  replace_in_file(
    &dir,
    "lean-verify.yml",
    "  workflow_dispatch:\n",
    "  workflow_dispatch:\n  workflow_run:\n    workflows: [Labeler]\n    types: [completed]\n",
  );
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!((err.workflow.as_str(), err.fault), ("lean-verify.yml", CadenceCheckFault::InvalidHeavyTriggers));
}

#[test]
fn negative_quint_schedule_guard_exact_match_rejects_all_four_bypasses() {
  let cases: &[(&str, &str, &str)] = &[
    (
      "hourly-runs-on-full",
      "github.event.schedule == '37 0,3,6,9,12,15,21 * * 6')",
      "github.event.schedule == '37 0,3,6,9,12,15,21 * * 6' || github.event.schedule == '37 18 * * 6')",
    ),
    (
      "inverted-gate",
      "if: github.event_name == 'schedule' && (github.event.schedule == '37 */3 * * 0-5' || github.event.schedule == '37 0,3,6,9,12,15,21 * * 6')",
      "if: !(github.event_name == 'schedule' && (github.event.schedule == '37 */3 * * 0-5' || github.event.schedule == '37 0,3,6,9,12,15,21 * * 6'))",
    ),
    (
      "weakened-full-if",
      "github.event_name == 'schedule' && github.event.schedule == '37 18 * * 6'",
      "github.event_name == 'schedule' || github.event.schedule == '37 18 * * 6'",
    ),
    (
      "stale-group-cron",
      "github.event.schedule == '37 18 * * 6'\n        || github.event_name == 'workflow_dispatch'",
      "github.event.schedule == '0 18 * * 6'\n        || github.event_name == 'workflow_dispatch'",
    ),
  ];
  for (tag, from, to) in cases {
    let dir = copy_real_workflows(tag);
    replace_in_file(&dir, "quint-verify.yml", from, to);
    let err = check_in_dir(&dir).unwrap_err();
    let _ = fs::remove_dir_all(&dir);
    assert_eq!(
      (err.workflow.as_str(), err.fault),
      ("quint-verify.yml", CadenceCheckFault::QuintScheduleGuardMismatch),
      "{tag}"
    );
  }
}
