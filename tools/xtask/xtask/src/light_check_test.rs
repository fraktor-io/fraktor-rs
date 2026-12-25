// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::BTreeMap,
  ffi::{OsStr, OsString},
  path::Path,
};

use super::{
  cargo_steps,
  changes::{Changes, Package, Tests},
  gate_steps, placements, run_step, step_command, tests_executed, tool_steps, Step,
};

fn package(name: &str, workspace: &str, tests: Tests) -> Package {
  let manifest = format!("{workspace}/{name}/Cargo.toml");
  Package { name: name.into(), workspace: workspace.into(), manifest, tests }
}

fn commands(changes: &Changes) -> Vec<String> {
  let (here, _) = placements(changes);
  cargo_steps(changes, &here).iter().map(Step::command_line).collect()
}

#[test]
fn a_stream_change_runs_its_crates_and_the_check_no_ci_job_runs() {
  let tests = Tests { lib: true, targets: ["spec".to_owned()].into(), ..Tests::default() };
  let changes = Changes {
    product: true,
    stream_kernel: true,
    packages: vec![package("fraktor-stream-kernel", "", tests), package("fraktor-stream", "", Tests::default())],
    ..Changes::default()
  };
  let commands = commands(&changes);
  assert_eq!(commands[0], "cargo fmt --all -- --check");
  assert!(commands[1].ends_with(
    "--bin clippy-public-docs -- clippy -p fraktor-stream-kernel -p fraktor-stream --all-targets -- -D warnings"
  ));
  assert_eq!(
    commands[2..],
    [
      "cargo test --locked -p fraktor-stream-kernel --lib --test spec",
      "RUSTFLAGS=\"-D warnings\" cargo check --locked -p fraktor-stream-kernel --target thumbv7em-none-eabihf",
      "cargo check --locked -p fraktor-stream-kernel --features blocking-api --target thumbv7em-none-eabihf",
    ]
  );
}

#[test]
fn a_test_that_requires_features_runs_with_them() {
  let features = ["a".to_owned(), "b".to_owned()].into();
  let tests = Tests { targets: ["t".to_owned()].into(), features, ..Tests::default() };
  let changes = Changes { packages: vec![package("fraktor-actor", "", tests)], ..Changes::default() };
  assert_eq!(commands(&changes).last().unwrap(), "cargo test --locked -p fraktor-actor --test t --features a,b");
}

const ROOT_FMT: &str = "cargo fmt --all -- --check";
const DRAFT_READY_FMT: &str = "cargo fmt --manifest-path tools/xtask/draft-ready/Cargo.toml --check";

#[test]
fn a_formatting_setting_checks_the_format_that_ci_checks() {
  let changes = Changes { formatting: true, ..Changes::default() };
  assert_eq!(commands(&changes), [ROOT_FMT, DRAFT_READY_FMT]);
}

#[test]
fn a_draft_ready_change_checks_its_format() {
  let packages = vec![package("draft-ready", "tools/xtask/draft-ready", Tests::default())];
  assert_eq!(commands(&Changes { packages, ..Changes::default() })[0], DRAFT_READY_FMT);
}

#[test]
fn a_kernel_source_runs_the_unit_tests_through_their_host_crate() {
  let changes = Changes { kernel_source: true, ..Changes::default() };
  assert_eq!(commands(&changes), [
    "cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support"
  ]);
}

#[test]
fn a_tool_change_runs_no_workspace_crate() {
  let bins = Tests { bins: true, ..Tests::default() };
  let changes = Changes { packages: vec![package("t", "tools/t", bins)], ..Changes::default() };
  assert_eq!(
    commands(&changes),
    [
      "cargo check --locked --manifest-path tools/t/t/Cargo.toml --all-targets",
      "cargo test --locked --manifest-path tools/t/t/Cargo.toml --bins",
    ]
  );
}

#[test]
fn every_check_left_out_names_its_ci_job() {
  let changes = Changes { product: true, stream_kernel: true, ..Changes::default() };
  let (here, left) = placements(&changes);
  assert_eq!(here.len(), 1);
  assert!(left.len() > 15, "{left:#?}");
  assert!(left.iter().all(|line| line.contains(".yml ") && line.contains("PR")), "{left:#?}");
}

#[test]
fn a_documentation_change_leaves_nothing_to_list() {
  let (here, left) = placements(&Changes { docs_only: true, product: true, ..Changes::default() });
  assert!(here.is_empty() && left.is_empty(), "{left:#?}");
}

#[test]
fn the_fast_gates_are_light_only_when_ci_runs_them_in_full() {
  let line = |docs_only| gate_steps(docs_only)[0].command_line();
  assert_eq!(line(false), "FAST_GATES_LIGHT=\"1\" bash scripts/check_fast_gates.sh");
  assert_eq!(line(true), "FAST_GATES_LIGHT=\"0\" bash scripts/check_fast_gates.sh");
}

#[test]
fn a_kernel_loom_tests_change_runs_cargo_test_with_cfg_loom_and_requires_tests() {
  let tests = Tests { targets: ["mailbox".to_owned()].into(), ..Tests::default() };
  let loom = Package {
    name: "kernel-loom-tests".into(),
    workspace: "tools/kernel-loom-tests".into(),
    manifest: "tools/kernel-loom-tests/Cargo.toml".into(),
    tests,
  };
  let steps = tool_steps(&loom);
  assert_eq!(
    steps.iter().map(Step::command_line).collect::<Vec<_>>(),
    [
      "cargo check --locked --manifest-path tools/kernel-loom-tests/Cargo.toml --all-targets",
      "RUSTFLAGS=\"--cfg loom\" cargo test --locked --manifest-path tools/kernel-loom-tests/Cargo.toml --color=never --release --test mailbox -- --test-threads=1 --color=never",
    ]
  );
  assert!(!steps[0].require_tests_run);
  assert!(steps[1].require_tests_run);
}

#[test]
fn tests_executed_counts_running_tests_and_rejects_zero() {
  assert_eq!(tests_executed(b"running 0 tests\n\ntest result: ok. 0 passed; 0 failed\n"), 0);
  assert_eq!(tests_executed(b"running 1 test\nrunning 3 tests\n"), 4);
}

#[test]
fn require_tests_run_overrides_cargo_term_color_to_never() {
  let envs = BTreeMap::from([("CARGO_TERM_COLOR", OsString::from("always"))]);
  let required = Step { require_tests_run: true, ..Step::new("required", "cargo", ["test"]) };
  let required_cmd = step_command(Path::new("."), &required, &envs);
  let required_color = required_cmd.get_envs().find(|(key, _)| *key == OsStr::new("CARGO_TERM_COLOR"));
  assert_eq!(required_color, Some((OsStr::new("CARGO_TERM_COLOR"), Some(OsStr::new("never")))));

  let regular = Step::new("regular", "cargo", ["check"]);
  let regular_cmd = step_command(Path::new("."), &regular, &envs);
  let regular_color = regular_cmd.get_envs().find(|(key, _)| *key == OsStr::new("CARGO_TERM_COLOR"));
  assert_eq!(regular_color, Some((OsStr::new("CARGO_TERM_COLOR"), Some(OsStr::new("always")))));
}

#[cfg(unix)]
#[test]
fn run_step_forces_uncolored_output_when_tests_are_required() {
  let envs = BTreeMap::from([("CARGO_TERM_COLOR", OsString::from("always"))]);
  let script = r#"if [ "$CARGO_TERM_COLOR" = "never" ]; then printf 'running 1 test\n'; else printf '\033[32mrunning 1 test\033[0m\n'; fi"#;
  let passing = Step { require_tests_run: true, ..Step::new("loom", "sh", ["-c", script]) };
  assert!(run_step(Path::new("."), &passing, &envs).passed);

  let zero = Step { require_tests_run: true, ..Step::new("loom-zero", "sh", ["-c", "printf 'running 0 tests\\n'"]) };
  assert!(!run_step(Path::new("."), &zero, &envs).passed);
}
