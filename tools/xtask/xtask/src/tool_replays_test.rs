// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeSet, fs, path::Path};

use check_domain::matrix_plan::MatrixSize;
use serde_json::Value;

use super::{commands, parts, unit_owners, CI_LINE, MANIFEST, REPLAY_OWNERS, WHOLE_LINE};
use crate::{matrix_plan::tool_owners, xtask_tests};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../..");

fn words(shard: &[&str]) -> Vec<String> {
  let shard: Vec<_> = shard.iter().map(|part| (*part).to_owned()).collect();
  let line = |command: &std::process::Command| {
    let args = command.get_args().map(|arg| arg.to_string_lossy());
    [command.get_program().to_string_lossy()].into_iter().chain(args).collect::<Vec<_>>().join(" ")
  };
  commands(&shard).iter().map(line).collect()
}

/// The reader of `xtask-tests` lists the targets that `cargo test` runs without a selection, on its
/// own and from another command. A target that no part names would run nowhere.
#[test]
fn the_parts_are_what_cargo_test_runs_of_the_root_package() {
  let parts = parts(Path::new(ROOT)).unwrap();
  let unique: BTreeSet<_> = parts.iter().cloned().collect();
  assert_eq!(unique.len(), parts.len());
  let tests = xtask_tests::default_tests(Path::new(ROOT), MANIFEST, "workflow-verify").unwrap();
  assert!(tests.len() > 100, "{tests:?}");
  let mut expected: BTreeSet<_> = tests.iter().map(|name| format!("--test {name}")).collect();
  expected.extend(["--lib --bins".to_owned(), "--doc".to_owned()]);
  assert_eq!(unique, expected);
}

#[test]
fn every_part_has_one_shard_of_each_matrix() {
  let parts = parts(Path::new(ROOT)).unwrap();
  for size in MatrixSize::ALL {
    let owners = tool_owners(Path::new(ROOT), size).unwrap();
    let mut left = parts.clone();
    for shard in 1..=size.number() {
      left.retain(|part| owners[part] != shard);
    }
    assert!(left.is_empty(), "{size:?}: {left:?}");
  }
}

#[test]
fn a_shard_runs_its_own_parts_only() {
  let wrapped = "python3 scripts/mbt_test_selection.py --job check run --step Workflow replays -- cargo test --locked \
                 --manifest-path tools/xtask/Cargo.toml";
  let doctests = "cargo test --locked --manifest-path tools/xtask/Cargo.toml --doc";
  assert_eq!(words(&["--test a", "--lib --bins", "--test b"]), [format!("{wrapped} --test a --lib --bins --test b")]);
  assert_eq!(words(&["--doc", "--test a"]), [format!("{wrapped} --test a"), doctests.to_owned()]);
  assert_eq!(words(&["--doc"]), [doctests]);
  // Without a selection Cargo would run every target.
  assert!(words(&[]).is_empty());
}

/// The checks of the workflow read `CI_LINE` as `WHOLE_LINE`, so both must be about this command.
#[test]
fn the_lines_of_the_workflow_and_of_the_local_script_belong_to_this_command() {
  let read = |path: &str| fs::read_to_string(Path::new(ROOT).join(path)).unwrap();
  let workflow = read(".github/workflows/ci.yml");
  assert_eq!(workflow.lines().filter(|line| line.trim() == CI_LINE).count(), 1);
  assert!(!workflow.lines().any(|line| line.trim() == WHOLE_LINE));
  let (_, command) = WHOLE_LINE.split_once(" -- ").unwrap();
  assert_eq!(command, format!("cargo test --locked --manifest-path {MANIFEST}"));
  let local = command.replace("cargo test", r#"mbt_run check "Workflow replays" cargo test -j "$jobs""#);
  assert_eq!(read("scripts/check_pr.sh").lines().filter(|line| *line == local).count(), 1);
}

/// The shard that runs the step or the part of a replay checks it. A replay without an owner would
/// be checked by shard 1, whether that shard runs it or not.
#[test]
fn every_tool_replay_is_checked_by_the_shard_that_runs_it() {
  let ci = fs::read(Path::new(ROOT).join(".github/workflows/ci.yml")).unwrap();
  let ci: Value = pr_signal_yaml::parse(&ci).unwrap();
  let steps = ci["jobs"]["check-tools"]["steps"].as_array().unwrap();
  let owners = tool_owners(Path::new(ROOT), MatrixSize::Sixteen).unwrap();
  let units = unit_owners(&owners);
  let owner = |unit: &str| units.iter().find(|(name, _)| name == unit).map(|(_, shard)| *shard);
  let mut checked = BTreeSet::new();
  for entry in fs::read_dir(Path::new(ROOT).join("mbt-replays")).unwrap() {
    let path = entry.unwrap().path();
    if path.extension().is_none_or(|extension| extension != "json") {
      continue;
    }
    let row: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let (Some(manifest), true) = (row["manifest"].as_str(), row["job"] == "check") else { continue };
    let target = row["target"].as_str().unwrap();
    let shard = owner(&format!("{manifest}#{target}")).or_else(|| owner(manifest));
    let shard = shard.unwrap_or_else(|| panic!("{}: no shard of check-tools owns {manifest}", path.display()));
    if manifest == MANIFEST {
      assert_eq!((&row["step"], shard), (&"Workflow replays".into(), owners[&format!("--test {target}")]));
      continue;
    }
    let of_target = REPLAY_OWNERS.iter().find(|(unit, _)| *unit == format!("{manifest}#{target}"));
    let (unit, id) = of_target.or_else(|| REPLAY_OWNERS.iter().find(|(unit, _)| *unit == manifest)).unwrap();
    assert_eq!(shard, owners[*id]);
    checked.insert(*unit);
    let step = steps.iter().find(|step| step["id"] == *id).unwrap();
    // These rows name one command of their step.
    if row["selection_tracking_issue"].is_u64() {
      assert!(step["run"].as_str().unwrap().contains(&format!("--test {target}")), "{}", path.display());
    } else {
      assert_eq!(step["name"], row["step"], "{}", path.display());
    }
  }
  assert_eq!(checked, REPLAY_OWNERS.iter().map(|(unit, _)| *unit).collect());
}
