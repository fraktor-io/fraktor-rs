// SPDX-License-Identifier: Apache-2.0
//! `xtask mbt-fidelity` (#1641) accepts the original replay sources and rejects
//! the six weakened versions that skip the driver or discard the comparison.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::id,
  sync::atomic::{AtomicUsize, Ordering},
};

use workflow_verify::xtask_cli;

/// A fixture replay and its registrations, kept as samples of a mode that new replays do not use.
const PERSISTENCE_SOURCE: &str = include_str!("replay_fidelity/fixture_replay.rs.txt");
const QUINT_SHARDS_SOURCE: &str = include_str!("../../../tools/quint-shards-domain/tests/quint_shards_replay_test.rs");

const REGISTRATIONS: &[(&str, &str)] = &[
  ("mbt-replays/persistence-port-future.json", include_str!("replay_fidelity/fixture_replay.json")),
  (
    "mbt-replays/persistence-port-future-mutants.json",
    include_str!("replay_fidelity/fixture_replay_mutants.json"),
  ),
  ("mbt-replays/quint-shards.json", include_str!("../../../mbt-replays/quint-shards.json")),
  (
    "mbt-replays/quint-shards-accepts-unreceived-plan.json",
    include_str!("../../../mbt-replays/quint-shards-accepts-unreceived-plan.json"),
  ),
  (
    "mbt-replays/quint-shards-accepts-any-split.json",
    include_str!("../../../mbt-replays/quint-shards-accepts-any-split.json"),
  ),
  (
    "mbt-replays/quint-shards-leaves-out-when-all.json",
    include_str!("../../../mbt-replays/quint-shards-leaves-out-when-all.json"),
  ),
  (
    "mbt-replays/quint-shards-publishes-without-every.json",
    include_str!("../../../mbt-replays/quint-shards-publishes-without-every.json"),
  ),
];

const PERSISTENCE_PATH: &str = "crates/persistence/kernel/tests/persistence_port_future_mbt_test.rs";
const QUINT_SHARDS_PATH: &str = "tools/quint-shards-domain/tests/quint_shards_replay_test.rs";

const C05_OLD: &str = r#"#[test]
fn synchronous_driver_replays_all_runs() {
  let traces = include_str!("persistence_port_future_traces.json");
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 5);
  assert_eq!(replay(traces), Ok(()));
}"#;

const C05_NEW: &str = r#"#[test]
fn synchronous_driver_replays_all_runs() {
  let traces = include_str!("persistence_port_future_traces.json");
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 5);
}"#;

const C06_OLD: &str = r#"  for (name, steps) in runs {
    let actual = observe(&steps);
    if steps.len() != actual.len() {
      return Err(format!("{name}: expected {} frames, got {}", steps.len(), actual.len()));
    }
    for (index, (expected, observed)) in steps.iter().zip(actual).enumerate() {
      let fields = serde_json::to_value(expected).unwrap();
      let actual = serde_json::to_value(observed).unwrap();
      for (field, want) in fields.as_object().unwrap() {
        let got = &actual[field];
        if want != got {
          return Err(format!("{name} step {index} {}.{field}: expected {want}, got {got}", expected.action));
        }
      }
    }
  }"#;

const C06_NEW: &str = r#"  for (_name, steps) in runs {
    let actual = observe(&steps);
    let _ = actual;
  }"#;

const CONSTANT_ASSERT_NEW: &str = r#"  for (_name, steps) in runs {
    let actual = observe(&steps);
    let _ = actual;
  }
  assert_eq!(1, 1);"#;

const DISCARDED_ERROR_NEW: &str = r#"  for (name, steps) in runs {
    let actual = observe(&steps);
    if steps.len() != actual.len() {
      let _ = Err(format!("{name}: expected {} frames, got {}", steps.len(), actual.len()));
    }
    for (index, (expected, observed)) in steps.iter().zip(actual).enumerate() {
      let fields = serde_json::to_value(expected).unwrap();
      let actual = serde_json::to_value(observed).unwrap();
      for (field, want) in fields.as_object().unwrap() {
        let got = &actual[field];
        if want != got {
          let _ = Err(format!("{name} step {index} {}.{field}: expected {want}, got {got}", expected.action));
        }
      }
    }
  }"#;

const UNCALLED_CLOSURE_NEW: &str = r#"#[test]
fn synchronous_driver_replays_all_runs() {
  let traces = include_str!("persistence_port_future_traces.json");
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 5);
  let _uncalled = || {
    replay(traces);
  };
}"#;

const C08_OLD: &str = r#"#[test]
fn synchronous_driver_rejects_broken_traces() {
  assert_eq!(
    replay(include_str!("persistence_port_future_BugWakeCompletes_traces.json")),
    Err("wakeBeforeWaitTest step 2 wake.terminalCount: expected 1, got 0".into())
  );
  assert_eq!(
    replay(include_str!("persistence_port_future_BugSkippedWait_traces.json")),
    Err("delayedWakeTest step 2 wait.waits: expected 0, got 1".into())
  );
  assert_eq!(
    replay(include_str!("persistence_port_future_BugStickyWake_traces.json")),
    Err("wakeBeforeWaitTest step 5 resume.notified: expected true, got false".into())
  );
}"#;

const C08_NEW: &str = r#"#[test]
fn synchronous_driver_rejects_broken_traces() {
  for traces in [
    include_str!("persistence_port_future_BugWakeCompletes_traces.json"),
    include_str!("persistence_port_future_BugSkippedWait_traces.json"),
    include_str!("persistence_port_future_BugStickyWake_traces.json"),
  ] {
    let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(traces).unwrap();
    assert!(!runs.is_empty());
  }
}"#;

const T04_OLD: &str = r#"#[test]
fn quint_shards_replay() {
  let steps = replay(include_str!("quint_shards_traces.json")).unwrap_or_else(|error| panic!("{error}"));
  assert!(steps >= 72, "the eight runs have nine steps each, replayed {steps}");
}"#;

const T04_NEW: &str = r#"#[test]
fn quint_shards_replay() {
  let runs = parse(include_str!("quint_shards_traces.json"));
  assert_eq!(runs.len(), 8);
}"#;

const T05_OLD: &str = r#"fn check_finish(before: &State, after: &State) -> Result<(), String> {
  let rejected = field(before, "jobs").split(',').any(|job| job == "rejected");
  let gate = if rejected { "failure" } else { "success" };
  if field(after, "gate") != gate {
    return Err(format!("the gate ended {}, the rules end it {gate}", field(after, "gate")));
  }
  Ok(())
}"#;

const T05_NEW: &str = r#"fn check_finish(before: &State, after: &State) -> Result<(), String> {
  let rejected = field(before, "jobs").split(',').any(|job| job == "rejected");
  let gate = if rejected { "failure" } else { "success" };
  let actual = field(after, "gate");
  let _ = (actual, gate);
  Ok(())
}"#;

const T07_OLD: &str = r#"#[test]
fn quint_shards_replay_rejects_the_publishes_without_every_mutant() {
  let error =
    replay(include_str!("quint_shards_publishes_without_every_traces.json")).expect_err("the mutant must be rejected");
  assert_eq!(
    error,
    "everyTest, after detect: the detector published Plan { every: false, split: [0, 1, 2, 3, 4, 5, 6] }, the rules \
     plan Plan { every: true, split: [0, 1, 2, 3, 4, 5, 6] }"
  );
}"#;

const T07_NEW: &str = r#"#[test]
fn quint_shards_replay_rejects_the_publishes_without_every_mutant() {
  let fixture = include_str!("quint_shards_publishes_without_every_traces.json");
  assert!(fixture.contains("everyTest"));
}"#;

fn run(persistence: &str, quint_shards: &str, extra: &[&str]) -> (bool, String) {
  static RUNS: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf = env::temp_dir().join(format!("mbt-fidelity-{}-{}", id(), RUNS.fetch_add(1, Ordering::SeqCst)));
  for (path, text) in REGISTRATIONS {
    write(&root, path, text);
  }
  write(&root, PERSISTENCE_PATH, persistence);
  write(&root, QUINT_SHARDS_PATH, quint_shards);
  let output = xtask_cli().args(["mbt-fidelity"]).arg(&root).args(extra).output().unwrap();
  fs::remove_dir_all(&root).unwrap();
  (output.status.success(), String::from_utf8(output.stderr).unwrap())
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn mutated(source: &str, old: &str, new: &str) -> String {
  assert!(source.contains(old), "mutation anchor missing");
  source.replace(old, new)
}

#[test]
fn accepts_the_original_two_replays_and_preserves_layer_selection() {
  let (ok, stderr) = run(PERSISTENCE_SOURCE, QUINT_SHARDS_SOURCE, &[]);
  assert!(ok, "{stderr}");
  let (ok, stderr) = run(PERSISTENCE_SOURCE, QUINT_SHARDS_SOURCE, &["--io-adaptor"]);
  assert!(ok, "{stderr}");
}

#[test]
fn rejects_c05_counting_runs_without_the_driver() {
  let (ok, stderr) = run(&mutated(PERSISTENCE_SOURCE, C05_OLD, C05_NEW), QUINT_SHARDS_SOURCE, &[]);
  assert!(!ok);
  assert!(stderr.contains("[REPLAY_OPERATION_NOT_REACHED] mbt-replays/persistence-port-future.json"), "{stderr}");
  assert!(stderr.contains("[REPLAY_COMPARATOR_NOT_REACHED] mbt-replays/persistence-port-future.json"), "{stderr}");
}

#[test]
fn rejects_c06_discarding_observed_frames() {
  let (ok, stderr) = run(&mutated(PERSISTENCE_SOURCE, C06_OLD, C06_NEW), QUINT_SHARDS_SOURCE, &[]);
  assert!(!ok);
  assert!(stderr.contains("[REPLAY_COMPARISON_MISSING] mbt-replays/persistence-port-future.json"), "{stderr}");
  assert!(stderr.contains("comparator `replay`"), "{stderr}");
}

#[test]
fn rejects_constant_assertion_in_comparator() {
  let (ok, stderr) = run(&mutated(PERSISTENCE_SOURCE, C06_OLD, CONSTANT_ASSERT_NEW), QUINT_SHARDS_SOURCE, &[]);
  assert!(!ok, "{stderr}");
  assert!(stderr.contains("[REPLAY_COMPARISON_MISSING] mbt-replays/persistence-port-future.json"), "{stderr}");
  assert!(stderr.contains("comparator `replay`"), "{stderr}");
}

#[test]
fn rejects_discarded_error_in_comparator() {
  let (ok, stderr) = run(&mutated(PERSISTENCE_SOURCE, C06_OLD, DISCARDED_ERROR_NEW), QUINT_SHARDS_SOURCE, &[]);
  assert!(!ok, "{stderr}");
  assert!(stderr.contains("[REPLAY_COMPARISON_MISSING] mbt-replays/persistence-port-future.json"), "{stderr}");
  assert!(stderr.contains("comparator `replay`"), "{stderr}");
}

#[test]
fn rejects_uncalled_closure_claiming_reachability() {
  let (ok, stderr) = run(&mutated(PERSISTENCE_SOURCE, C05_OLD, UNCALLED_CLOSURE_NEW), QUINT_SHARDS_SOURCE, &[]);
  assert!(!ok, "{stderr}");
  assert!(stderr.contains("[REPLAY_OPERATION_NOT_REACHED] mbt-replays/persistence-port-future.json"), "{stderr}");
  assert!(stderr.contains("[REPLAY_COMPARATOR_NOT_REACHED] mbt-replays/persistence-port-future.json"), "{stderr}");
}

#[test]
fn rejects_c08_negative_control_only_decoding_traces() {
  let (ok, stderr) = run(&mutated(PERSISTENCE_SOURCE, C08_OLD, C08_NEW), QUINT_SHARDS_SOURCE, &[]);
  assert!(!ok);
  assert!(
    stderr.contains("[REPLAY_OPERATION_NOT_REACHED] mbt-replays/persistence-port-future-mutants.json"),
    "{stderr}"
  );
  assert!(
    stderr.contains("[NEGATIVE_CONTROL_MISSING_DIVERGENCE] mbt-replays/persistence-port-future-mutants.json"),
    "{stderr}"
  );
}

#[test]
fn rejects_t04_parsing_runs_without_replaying() {
  let (ok, stderr) = run(PERSISTENCE_SOURCE, &mutated(QUINT_SHARDS_SOURCE, T04_OLD, T04_NEW), &[]);
  assert!(!ok);
  assert!(stderr.contains("[REPLAY_OPERATION_NOT_REACHED] mbt-replays/quint-shards.json"), "{stderr}");
  assert!(stderr.contains("operation `agrees`"), "{stderr}");
  assert!(stderr.contains("[REPLAY_COMPARATOR_NOT_REACHED] mbt-replays/quint-shards.json"), "{stderr}");
}

#[test]
fn rejects_t05_finish_without_the_gate_comparison() {
  let (ok, stderr) = run(PERSISTENCE_SOURCE, &mutated(QUINT_SHARDS_SOURCE, T05_OLD, T05_NEW), &[]);
  assert!(!ok);
  assert!(stderr.contains("[REPLAY_COMPARISON_MISSING] mbt-replays/quint-shards.json"), "{stderr}");
  assert!(stderr.contains("comparator `check_finish`"), "{stderr}");
}

#[test]
fn rejects_t07_negative_control_without_the_mutant_comparison() {
  let (ok, stderr) = run(PERSISTENCE_SOURCE, &mutated(QUINT_SHARDS_SOURCE, T07_OLD, T07_NEW), &[]);
  assert!(!ok);
  assert!(
    stderr.contains("[REPLAY_OPERATION_NOT_REACHED] mbt-replays/quint-shards-publishes-without-every.json"),
    "{stderr}"
  );
  assert!(
    stderr.contains("[NEGATIVE_CONTROL_MISSING_DIVERGENCE] mbt-replays/quint-shards-publishes-without-every.json"),
    "{stderr}"
  );
}

const LIFECYCLE_SOURCE: &str =
  include_str!("../../../crates/persistence/kernel/tests/quint_replays/persistence_recovery_and_journal_mbt_test.rs");
const HELPER_SOURCE: &str = include_str!("../../../crates/persistence/kernel/tests/quint_replays/mbt_support_test.rs");
const LIFECYCLE: &str = "mbt-replays/persistence-recovery-and-journal";

/// Checks the `quint-connect` registrations over `source` and the replay `helper` beside it.
fn run_quint_connect(source: &str, helper: &str) -> (bool, String) {
  run_lifecycle("quint-connect", source, helper)
}

/// Checks the same registrations as if they were of `mode`.
fn run_lifecycle(mode: &str, source: &str, helper: &str) -> (bool, String) {
  let registered = |text: &str| mutated(text, r#""mode": "quint-connect""#, &format!(r#""mode": "{mode}""#));
  let root =
    env::temp_dir().join(format!("mbt-fidelity-connect-{}-{}", id(), CONNECT_RUNS.fetch_add(1, Ordering::SeqCst)));
  let directory = "crates/persistence/kernel/tests/quint_replays";
  write(
    &root,
    &format!("{LIFECYCLE}.json"),
    &registered(include_str!("../../../mbt-replays/persistence-recovery-and-journal.json")),
  );
  write(
    &root,
    &format!("{LIFECYCLE}-mutants.json"),
    &registered(include_str!("../../../mbt-replays/persistence-recovery-and-journal-mutants.json")),
  );
  write(&root, &format!("{directory}/persistence_recovery_and_journal_mbt_test.rs"), source);
  write(&root, &format!("{directory}/mbt_support_test.rs"), helper);
  let output = xtask_cli().args(["mbt-fidelity"]).arg(&root).output().unwrap();
  fs::remove_dir_all(&root).unwrap();
  (output.status.success(), String::from_utf8(output.stderr).unwrap())
}

static CONNECT_RUNS: AtomicUsize = AtomicUsize::new(0);

#[test]
fn accepts_a_quint_connect_replay() {
  let (ok, stderr) = run_quint_connect(LIFECYCLE_SOURCE, HELPER_SOURCE);
  assert!(ok, "{stderr}");
}

#[test]
fn rejects_a_quint_connect_driver_that_leaves_out_the_production_calls() {
  let source = mutated(LIFECYCLE_SOURCE, "    apply_action(self, step);\n", "");
  let (ok, stderr) = run_quint_connect(&source, HELPER_SOURCE);
  assert!(!ok);
  assert!(stderr.contains(&format!("[REPLAY_OPERATION_NOT_REACHED] {LIFECYCLE}.json")), "{stderr}");
  assert!(stderr.contains(&format!("[REPLAY_OPERATION_NOT_REACHED] {LIFECYCLE}-mutants.json")), "{stderr}");
  assert!(stderr.contains("does not invoke operation `on_replay_page`"), "{stderr}");
}

#[test]
fn rejects_a_quint_connect_test_that_does_not_run_the_replay() {
  let source = mutated(LIFECYCLE_SOURCE, "  replay_mbt(SPEC, &runs, new_driver);\n", "");
  let (ok, stderr) = run_quint_connect(&source, HELPER_SOURCE);
  assert!(!ok);
  assert!(stderr.contains(&format!("[REPLAY_OPERATION_NOT_REACHED] {LIFECYCLE}.json")), "{stderr}");
  assert!(stderr.contains(&format!("[REPLAY_COMPARATOR_NOT_REACHED] {LIFECYCLE}.json")), "{stderr}");
}

#[test]
fn rejects_a_quint_connect_helper_that_does_not_compare() {
  let helper = mutated(HELPER_SOURCE, "    if got != Some(want) {", "    if false {");
  let (ok, stderr) = run_quint_connect(LIFECYCLE_SOURCE, &helper);
  assert!(!ok);
  assert!(stderr.contains(&format!("[REPLAY_COMPARISON_MISSING] {LIFECYCLE}.json: comparator `compare`")), "{stderr}");
}

#[test]
fn rejects_quint_connect_mutants_without_a_named_divergence() {
  // rustfmt puts a long value on the line after `diverges:`, so a field ends at the line with its comma.
  let mut in_field = false;
  let source = LIFECYCLE_SOURCE.lines().filter(|line| {
    let removed = in_field || line.trim_start().starts_with("diverges:");
    in_field = removed && !line.ends_with(',');
    !removed
  });
  let source: Vec<&str> = source.collect();
  assert!(source.len() < LIFECYCLE_SOURCE.lines().count(), "mutation anchor missing");
  let (ok, stderr) = run_quint_connect(&source.join("\n"), HELPER_SOURCE);
  assert!(!ok);
  assert!(stderr.contains(&format!("[NEGATIVE_CONTROL_MISSING_DIVERGENCE] {LIFECYCLE}-mutants.json")), "{stderr}");
}

#[test]
fn rejects_a_quint_connect_helper_whose_states_are_always_equal() {
  let helper = mutated(HELPER_SOURCE, "compare(&model, &actual)", "Ok::<(), String>(())");
  let (ok, stderr) = run_quint_connect(LIFECYCLE_SOURCE, &helper);
  assert!(!ok);
  assert!(stderr.contains(&format!("[REPLAY_COMPARATOR_NOT_REACHED] {LIFECYCLE}.json")), "{stderr}");
  assert!(stderr.contains(&format!("[REPLAY_COMPARATOR_NOT_REACHED] {LIFECYCLE}-mutants.json")), "{stderr}");
}

#[test]
fn rejects_a_quint_connect_helper_that_does_not_check_the_divergence_of_a_mutant() {
  const CHECK: &str = "assert_eq!(replay(replayed.path(), run, driver()), Err((*diverges).into()), \"{name}\");";
  let weakened = [
    "drop((replay(replayed.path(), run, driver()), diverges));",
    "assert!(replay(replayed.path(), run, driver()).is_err(), \"{name}: {diverges}\");",
    "assert_eq!(replay(replayed.path(), run, driver()).is_err(), !diverges.is_empty(), \"{name}\");",
    "assert_eq!(without_expects(diverges), *diverges, \"{name}\");",
    "assert_eq!(Err::<usize, _>(without_expects(diverges)), Err((*diverges).into()), \"{name}\");",
  ];
  let accepted = weakened.into_iter().filter(|check| {
    let (ok, stderr) = run_quint_connect(LIFECYCLE_SOURCE, &mutated(HELPER_SOURCE, CHECK, check));
    assert_eq!(ok, !stderr.contains(&format!("[NEGATIVE_CONTROL_MISSING_DIVERGENCE] {LIFECYCLE}-mutants.json")));
    ok
  });
  assert_eq!(accepted.collect::<Vec<_>>(), Vec::<&str>::new());
}

#[test]
fn rejects_a_quint_connect_source_with_its_own_rejection_helper() {
  let source = format!("{LIFECYCLE_SOURCE}\nfn assert_rejects_mutants() {{}}\n");
  let (ok, stderr) = run_quint_connect(&source, HELPER_SOURCE);
  assert!(!ok);
  assert!(stderr.contains(&format!("[NEGATIVE_CONTROL_MISSING_DIVERGENCE] {LIFECYCLE}-mutants.json")), "{stderr}");
}

#[test]
fn reads_the_quint_connect_callbacks_only_for_a_quint_connect_registration() {
  let helper: Vec<&str> = HELPER_SOURCE.lines().filter(|line| !line.starts_with("//!")).collect();
  let source = format!("{LIFECYCLE_SOURCE}\n{}\n", helper.join("\n"));
  let (ok, stderr) = run_lifecycle("quint-connect", &source, "");
  assert!(ok, "{stderr}");
  let (ok, stderr) = run_lifecycle("fixture", &source, "");
  assert!(!ok);
  assert!(stderr.contains(&format!("[REPLAY_OPERATION_NOT_REACHED] {LIFECYCLE}.json")), "{stderr}");
  assert!(stderr.contains(&format!("[REPLAY_COMPARATOR_NOT_REACHED] {LIFECYCLE}.json")), "{stderr}");
  assert!(stderr.contains(&format!("[NEGATIVE_CONTROL_MISSING_DIVERGENCE] {LIFECYCLE}-mutants.json")), "{stderr}");
}
