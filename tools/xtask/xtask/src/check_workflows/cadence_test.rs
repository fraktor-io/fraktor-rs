// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  time::{SystemTime, UNIX_EPOCH},
};

use workflows_domain::cadence::CadenceFault;

use super::check_in_dir;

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

#[test]
fn real_workflows_pass_invariant_one() {
  assert_eq!(check_in_dir(&repo_workflows_dir()), Ok(()));
}

#[test]
fn negative_hourly_cron_is_rejected_as_too_frequent() {
  let dir = copy_real_workflows("hourly");
  replace_in_file(&dir, "ci.yml", "'17 0,6,9,12,15,18,21 * * *'", "'17 * * * *'");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(err.workflow, "ci.yml");
  assert_eq!(err.fault, CadenceFault::TooFrequent);
}

#[test]
fn negative_two_close_crons_in_one_workflow_rejected_as_too_frequent() {
  let dir = copy_real_workflows("close-crons");
  replace_in_file(&dir, "ci.yml", "'17 3 * * *'", "'17 2 * * *'");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(err.workflow, "ci.yml");
  assert_eq!(err.fault, CadenceFault::TooFrequent);
}

#[test]
fn negative_quint_saturday_overlap_rejected_as_too_frequent() {
  let dir = copy_real_workflows("quint-sat");
  replace_in_file(
    &dir,
    "quint-verify.yml",
    "    - cron: \"37 18 * * 6\"\n    # Every 3 hours (staggered): the 14 PR-budget shards over every spec (Saturday 18:37 belongs\n    # to the weekly Full run).\n    - cron: \"37 */3 * * 0-5\"\n    - cron: \"37 0,3,6,9,12,15,21 * * 6\"",
    "    - cron: \"0 18 * * 6\"\n    - cron: \"37 */3 * * *\"",
  );
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(err.workflow, "quint-verify.yml");
  assert_eq!(err.fault, CadenceFault::TooFrequent);
}

#[test]
fn negative_midnight_wrap_around_rejected_as_wrap_around_too_close() {
  let dir = copy_real_workflows("wrap");
  replace_in_file(&dir, "lean-verify.yml", "\"57 */3 * * *\"", "\"57 22 * * 6\"\n    - cron: \"57 0 * * 0\"");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(err.workflow, "lean-verify.yml");
  assert_eq!(err.fault, CadenceFault::WrapAroundTooClose);
}

#[test]
fn negative_unparseable_cron_is_rejected() {
  let dir = copy_real_workflows("unparseable");
  replace_in_file(&dir, "lean-verify.yml", "\"57 */3 * * *\"", "\"@hourly\"");
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(err.workflow, "lean-verify.yml");
  assert_eq!(err.fault, CadenceFault::UnparseableCron);
}

#[test]
fn negative_unclassified_direct_self_hosted_scheduled_workflow_rejected() {
  let dir = copy_real_workflows("unclassified-direct");
  fs::write(
    dir.join("rogue-scheduled.yml"),
    "name: Rogue\non:\n  schedule:\n    - cron: '11 */3 * * *'\njobs:\n  run:\n    runs-on: [self-hosted, linux, fraktor, fraktor-pr]\n    steps:\n      - run: echo hi\n",
  )
  .unwrap();
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(err.workflow, "rogue-scheduled.yml");
  assert_eq!(err.fault, CadenceFault::UnclassifiedScheduledHeavy);
}

#[test]
fn negative_unclassified_reusable_workflow_self_hosted_scheduled_rejected() {
  let dir = copy_real_workflows("unclassified-reusable");
  fs::write(
    dir.join("rogue-caller.yml"),
    "name: Rogue Caller\non:\n  schedule:\n    - cron: '11 */3 * * *'\njobs:\n  call:\n    uses: ./.github/workflows/ci.yml\n",
  )
  .unwrap();
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(err.workflow, "rogue-caller.yml");
  assert_eq!(err.fault, CadenceFault::UnclassifiedScheduledHeavy);
}

#[test]
fn negative_unauthorized_heavy_dispatch_rejected() {
  let dir = copy_real_workflows("unauthorized-dispatch");
  fs::write(
    dir.join("rogue-dispatch.yml"),
    "name: Rogue Dispatch\non:\n  workflow_dispatch:\njobs:\n  kick:\n    runs-on: ubuntu-latest\n    steps:\n      - run: gh workflow run ci.yml --ref main -f hourly=true\n",
  )
  .unwrap();
  let err = check_in_dir(&dir).unwrap_err();
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(err.workflow, "rogue-dispatch.yml");
  assert_eq!(err.fault, CadenceFault::UnauthorizedHeavyDispatch);
}
