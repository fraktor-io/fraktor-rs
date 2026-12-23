// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/lean_layer1.qnt` through the `lean-layer1` binary (#1336): each trace state
//! becomes a real store tree and a real `cpu.max` file, and the binary's `reason` output and
//! `LEAN_NUM_THREADS` line are compared with the trace.
use std::{
  env, fs,
  os::unix::fs::{symlink, PermissionsExt},
  path::{Path, PathBuf},
  process::{id, Command, Output},
  sync::OnceLock,
};

use lean_layer1_domain::{lean_threads, Decision, Quota};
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

/// A change to the trees and files the binary reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// A file appears in the sealed tree after the seal.
  ExtraFile,
  /// A sealed symlink is pointed at another file of the same tree after the seal.
  RetargetedSymlink,
  /// The host has cgroup v1, so the container has no `cpu.max`.
  CgroupV1,
  /// `cpu.max` holds something other than `<quota|max> <period>`.
  GarbledCpuMax,
  /// A tree sealed for another key gets this key's `KEY` file as well as its directory name.
  RewrittenKey,
  /// A sealed file becomes executable after the seal.
  ExecutableBit,
  /// A sealed file is renamed after the seal.
  RenamedFile,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn write(path: &Path, text: &str) {
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, text).unwrap();
}

/// A checkout holding the files the key is derived from; `variant` changes `lake-manifest.json`.
fn checkout(dir: &Path, variant: bool) {
  let workflow = ".github/workflows/lean-verify.yml";
  // Both the replay package (tools/xtask) and the xtask crate (tools/xtask/xtask) run this test.
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().find(|dir| dir.join(workflow).is_file()).unwrap();
  write(&dir.join(workflow), &fs::read_to_string(repo.join(workflow)).unwrap());
  for file in ["tools/lean/lean-toolchain", "tools/lean/lake-manifest.json"] {
    let mut text = fs::read_to_string(repo.join(file)).unwrap();
    if variant && file.ends_with(".json") {
      text.push('\n');
    }
    write(&dir.join(file), &text);
  }
}

/// Seals a small Layer 1 tree for the checkout at `root` into `store` and returns its directory.
fn sealed(root: &Path, store: &Path) -> PathBuf {
  let staging = root.join("staging");
  write(&staging.join("aeneas/backends/lean/.lake/build/lib/Aeneas.olean"), "aeneas");
  write(&staging.join("packages/mathlib/Mathlib.lean"), "import Mathlib.Init\n");
  write(&staging.join("packages/mathlib/.lake/build/Mathlib.olean"), "mathlib");
  symlink("Mathlib.lean", staging.join("packages/mathlib/Root.lean")).unwrap();
  write(&staging.join("toolchain/bin/lake"), "#!/bin/sh\n");
  fs::create_dir_all(store).unwrap();
  let staging_arg = staging.to_str().unwrap();
  let output = cli(root, &["seal", "--store", store.to_str().unwrap(), "--staging", staging_arg]);
  let key = String::from_utf8(output.stdout).unwrap().split_whitespace().next().unwrap().to_string();
  // The mutants stand for a writer that has permission.
  let dir = store.join(key);
  lean_layer1::set_tree_writable(&dir, true).unwrap();
  dir
}

/// Builds the store of one trace state and returns the binary's decision code.
fn observe_decision(probe: &Value, mutant: Mutant, root: &Path) -> String {
  let flag = |name: &str| probe[name].as_bool().unwrap();
  let job = root.join("job");
  checkout(&job, false);
  let store = root.join("store");
  fs::create_dir_all(&store).unwrap();
  let key = String::from_utf8(cli(&job, &["key"]).stdout).unwrap().trim().to_string();
  if flag("present") {
    // A tree sealed for another key lands under this key's name only when it is renamed.
    let sealer = root.join("sealer");
    checkout(&sealer, !flag("keyMatches"));
    let dir = sealed(&sealer, &root.join("sealed"));
    fs::rename(&dir, store.join(&key)).unwrap();
    let dir = store.join(&key);
    // The rewritten key stands alone: the other key's tree is otherwise intact.
    let rewritten = mutant == Mutant::RewrittenKey && !flag("keyMatches");
    if rewritten {
      fs::write(dir.join("KEY"), format!("{key}\n")).unwrap();
    }
    if !flag("digestMatches") && !rewritten {
      fs::write(dir.join("packages/mathlib/.lake/build/Mathlib.olean"), "poisoned").unwrap();
    }
    match mutant {
      | Mutant::ExtraFile => write(&dir.join("packages/mathlib/Extra.lean"), "-- unsealed\n"),
      | Mutant::RetargetedSymlink => {
        fs::remove_file(dir.join("packages/mathlib/Root.lean")).unwrap();
        symlink(".lake/build/Mathlib.olean", dir.join("packages/mathlib/Root.lean")).unwrap();
      },
      | Mutant::ExecutableBit => {
        let olean = dir.join("packages/mathlib/.lake/build/Mathlib.olean");
        fs::set_permissions(&olean, fs::Permissions::from_mode(0o755)).unwrap();
      },
      | Mutant::RenamedFile => {
        let build = dir.join("packages/mathlib/.lake/build");
        fs::rename(build.join("Mathlib.olean"), build.join("Mathlib2.olean")).unwrap();
      },
      | Mutant::None | Mutant::CgroupV1 | Mutant::GarbledCpuMax | Mutant::RewrittenKey => (),
    }
  }
  let (output, path) = (root.join("github_output"), root.join("github_path"));
  cli(&job, &[
    "probe",
    "--store",
    store.to_str().unwrap(),
    "--github-output",
    output.to_str().unwrap(),
    "--github-path",
    path.to_str().unwrap(),
  ]);
  let recorded = fs::read_to_string(&output).unwrap();
  let reason = recorded.lines().find_map(|l| l.strip_prefix("reason=")).unwrap().to_string();
  let hit = recorded.lines().find_map(|l| l.strip_prefix("hit=")).unwrap() == "true";
  // A hit links the tree into the checkout and puts its toolchain first on PATH; a miss leaves
  // both.
  let linked = job.join("tools/lean/.lake/packages").exists() && job.join("tools/lean/.aeneas").exists();
  let toolchain = fs::read_to_string(&path).unwrap_or_default();
  assert_eq!((hit, linked, !toolchain.is_empty()), (reason == Decision::Use.code(), hit, hit), "{reason}");
  if hit {
    assert_eq!(toolchain.trim(), store.join(&key).join("toolchain/bin").to_str().unwrap());
  }
  reason
}

/// Writes the `cpu.max` of one trace state and returns the `LEAN_NUM_THREADS` the binary sets, 0
/// for none.
fn observe_threads(quota: &Value, mutant: Mutant, root: &Path) -> i64 {
  let int = |name: &str| quota[name]["#bigint"].as_str().unwrap().to_string();
  let cpu_max = root.join("cpu.max");
  let first = if quota["unlimited"].as_bool().unwrap() { "max".to_string() } else { int("quota") };
  match mutant {
    | Mutant::CgroupV1 => (),
    | Mutant::GarbledCpuMax => write(&cpu_max, &format!("{first}/{}\n", int("period"))),
    | _ => write(&cpu_max, &format!("{first} {}\n", int("period"))),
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
    let decision = observe_decision(&state["current"]["probe"], mutant, &root);
    let threads = observe_threads(&state["current"]["quota"], mutant, &root);
    // A tree that the probe accepts becomes read-only.
    lean_layer1::set_tree_writable(&root, true).unwrap();
    fs::remove_dir_all(&root).unwrap();
    let expected = state["decision"].as_str().unwrap();
    if decision != expected {
      return Err(Divergence { step, action, field: "decision", expected: expected.to_string(), actual: decision });
    }
    let expected: i64 = state["leanThreads"]["#bigint"].as_str().unwrap().parse().unwrap();
    if let Some(decide) = domain {
      assert_eq!(decide(&state["current"]["quota"]), expected, "domain at step {step}");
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
fn extra_file_after_seal_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "decision",
    expected: "use".into(),
    actual:   "digest-mismatch".into(),
  };
  assert_eq!(replay(Mutant::ExtraFile, None), Err(divergence));
}

#[test]
fn retargeted_symlink_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "decision",
    expected: "use".into(),
    actual:   "digest-mismatch".into(),
  };
  assert_eq!(replay(Mutant::RetargetedSymlink, None), Err(divergence));
}

#[test]
fn cgroup_v1_host_diverges() {
  let divergence =
    Divergence { step: 0, action: "init", field: "leanThreads", expected: "3".into(), actual: "0".into() };
  assert_eq!(replay(Mutant::CgroupV1, None), Err(divergence));
}

#[test]
fn rewritten_key_file_diverges() {
  let divergence = Divergence {
    step:     2,
    action:   "step",
    field:    "decision",
    expected: "key-mismatch".into(),
    actual:   "digest-mismatch".into(),
  };
  assert_eq!(replay(Mutant::RewrittenKey, None), Err(divergence));
}

#[test]
fn executable_bit_after_seal_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "decision",
    expected: "use".into(),
    actual:   "digest-mismatch".into(),
  };
  assert_eq!(replay(Mutant::ExecutableBit, None), Err(divergence));
}

#[test]
fn renamed_file_after_seal_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "decision",
    expected: "use".into(),
    actual:   "digest-mismatch".into(),
  };
  assert_eq!(replay(Mutant::RenamedFile, None), Err(divergence));
}

#[test]
fn garbled_cpu_max_diverges() {
  let divergence =
    Divergence { step: 0, action: "init", field: "leanThreads", expected: "3".into(), actual: "0".into() };
  assert_eq!(replay(Mutant::GarbledCpuMax, None), Err(divergence));
}
