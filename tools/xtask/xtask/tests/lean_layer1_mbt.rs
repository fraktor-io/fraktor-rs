// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/lean_layer1.qnt` through the `lean-layer1` binary (#1336): each trace state
//! becomes a real `cpu.max` file, and the binary's `LEAN_NUM_THREADS` line is compared with the
//! trace.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command, Output},
  sync::OnceLock,
};

use lean_layer1_domain::{lean_threads, Quota};
use serde_json::Value;

fn binary() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "lean-layer1", "--message-format=json"])
      .current_dir(env!("CARGO_MANIFEST_DIR"))
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  })
}

fn cli(root: &Path, args: &[&str]) -> Output {
  let output = Command::new(binary()).args(args).current_dir(root).output().unwrap();
  assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
  output
}

/// A change to the files the binary reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The host has cgroup v1, so the container has no `cpu.max`.
  CgroupV1,
  /// `cpu.max` holds something other than `<quota|max> <period>`.
  GarbledCpuMax,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

/// Writes the `cpu.max` of one trace state and returns the `LEAN_NUM_THREADS` the binary sets, 0
/// for none.
fn observe_threads(quota: &Value, mutant: Mutant, root: &Path) -> i64 {
  let int = |name: &str| quota[name]["#bigint"].as_str().unwrap().to_string();
  let cpu_max = root.join("cpu.max");
  let first = if quota["unlimited"].as_bool().unwrap() { "max".to_string() } else { int("quota") };
  match mutant {
    | Mutant::CgroupV1 => (),
    | Mutant::GarbledCpuMax => fs::write(&cpu_max, format!("{first}/{}\n", int("period"))).unwrap(),
    | Mutant::None => fs::write(&cpu_max, format!("{first} {}\n", int("period"))).unwrap(),
  }
  let env_file = root.join("github_env");
  cli(root, &["threads", "--cpu-max", cpu_max.to_str().unwrap(), "--github-env", env_file.to_str().unwrap()]);
  let recorded = fs::read_to_string(&env_file).unwrap_or_default();
  match recorded.lines().collect::<Vec<_>>()[..] {
    | [] => 0,
    | [line] => line.strip_prefix("LEAN_NUM_THREADS=").unwrap().parse().unwrap(),
    | _ => panic!("more than one line: {recorded}"),
  }
}

/// The domain function on the same state. The positive replay passes it to `replay`, which checks
/// it at every step, so the replay also pins the CLI to the decision it calls.
fn decided(quota: &Value) -> i64 {
  let int = |name: &str| quota[name]["#bigint"].as_str().unwrap().parse::<u64>().unwrap();
  let quota = if quota["unlimited"].as_bool().unwrap() {
    Quota::Unlimited
  } else {
    Quota::Limited { quota: int("quota"), period: int("period") }
  };
  lean_threads(quota).map_or(0, |n| n as i64)
}

fn replay(mutant: Mutant, domain: Option<fn(&Value) -> i64>) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/lean_layer1.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 6);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let root = env::temp_dir().join(format!("lean-layer1-{}-{}-{step}", id(), mutant as u8));
    fs::create_dir(&root).unwrap();
    let threads = observe_threads(&state["current"], mutant, &root);
    fs::remove_dir_all(&root).unwrap();
    let expected: i64 = state["leanThreads"]["#bigint"].as_str().unwrap().parse().unwrap();
    if let Some(decide) = domain {
      assert_eq!(decide(&state["current"]), expected, "domain at step {step}");
    }
    if threads != expected {
      let (expected, actual) = (expected.to_string(), threads.to_string());
      return Err(Divergence { step, action, field: "leanThreads", expected, actual });
    }
  }
  Ok(())
}

#[test]
fn replays_lean_layer1_trace() {
  assert_eq!(replay(Mutant::None, Some(decided)), Ok(()));
}

#[test]
fn cgroup_v1_host_diverges() {
  let divergence =
    Divergence { step: 0, action: "init", field: "leanThreads", expected: "3".into(), actual: "0".into() };
  assert_eq!(replay(Mutant::CgroupV1, None), Err(divergence));
}

#[test]
fn garbled_cpu_max_diverges() {
  let divergence =
    Divergence { step: 0, action: "init", field: "leanThreads", expected: "3".into(), actual: "0".into() };
  assert_eq!(replay(Mutant::GarbledCpuMax, None), Err(divergence));
}
