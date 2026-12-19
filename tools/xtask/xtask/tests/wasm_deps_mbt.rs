// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use wasm_deps_domain::{first, for_target, listed, outcome, rlib, Outcome};

// The CI workflow replay package and xtask both run this test.
fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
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

fn run_cli(root: &Path, args: &[&str]) -> Output {
  Command::new(cli()).arg("wasm").args(args).current_dir(root).output().unwrap()
}

/// A change to the build output the CLI reads, or a decision put back the way it was before the
/// fix, never a change to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The first file's directory is the host's `<target-dir>/debug/` where the trace has the target.
  HostRlib,
  /// The first file is an `.rmeta` where the trace has an `.rlib`.
  Rmeta,
  /// The decision lists every directory, duplicates included, as if `first` were gone.
  KeepDuplicates,
  /// The decision takes a name that only contains `.rlib`, as `contains` would.
  RlibAnywhere,
  /// The decision takes a path that only contains the target, not as a whole component.
  TargetSubstring,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

const TARGET: &str = "wasm32-unknown-unknown";

/// The path of a trace directory, with `T` standing for the target.
fn dir_path(dir: &Value) -> String {
  let components: Vec<String> =
    dir.as_array().unwrap().iter().map(|c| c.as_str().unwrap().replace('T', TARGET)).collect();
  format!("/{}", components.join("/"))
}

/// The files of a trace state as `(compiler artifact, path)`, with the mutant's change to the
/// input.
fn files(state: &Value, mutant: Mutant) -> Vec<(bool, String)> {
  let rows = state["current"].as_array().unwrap();
  rows
    .iter()
    .enumerate()
    .map(|(i, f)| {
      let mut dir = dir_path(&f["dir"]);
      let mut ext = f["ext"].as_str().unwrap().to_string();
      if i == 0 && mutant == Mutant::HostRlib {
        dir = dir.replace(&format!("/{TARGET}/"), "/");
      }
      if i == 0 && mutant == Mutant::Rmeta && ext == "rlib" {
        ext = "rmeta".to_string();
      }
      (f["artifact"].as_bool().unwrap(), format!("{dir}/lib{i}.{ext}"))
    })
    .collect()
}

/// The directories the trace state prints, in order.
fn expected(state: &Value) -> Vec<String> {
  let mut dirs: Vec<String> = state["dirs"]["#set"].as_array().unwrap().iter().map(dir_path).collect();
  dirs.sort();
  dirs
}

/// The directories the domain prints for the files, in order, with the mutant's decision.
fn domain(files: &[(bool, String)], mutant: Mutant) -> Vec<String> {
  let target = TARGET.as_bytes();
  let take = |artifact: bool, path: &str| match mutant {
    | Mutant::RlibAnywhere => artifact && path.contains(".rlib") && for_target(path.as_bytes(), target),
    | Mutant::TargetSubstring => artifact && rlib(path.as_bytes()) && path.contains(TARGET),
    | _ => listed(artifact, path.as_bytes(), target),
  };
  let dirs: Vec<Vec<u8>> = files
    .iter()
    .filter(|(artifact, path)| take(*artifact, path))
    .map(|(_, path)| Path::new(path).parent().unwrap().display().to_string().into_bytes())
    .collect();
  let mut printed: Vec<String> = (0..dirs.len())
    .filter(|&i| mutant == Mutant::KeepDuplicates || first(&dirs, i))
    .map(|i| String::from_utf8(dirs[i].clone()).unwrap())
    .collect();
  printed.sort();
  printed
}

/// Writes the files as a build output, runs `deps`, and returns what it printed with its exit.
fn observe(files: &[(bool, String)], root: &Path) -> (Vec<String>, Option<i32>, String) {
  let text: String = files
    .iter()
    .map(|(artifact, path)| {
      let reason = if *artifact { "compiler-artifact" } else { "build-script-executed" };
      format!("{}\n", json!({"reason": reason, "filenames": [path]}))
    })
    .collect();
  fs::write(root.join("artifacts.jsonl"), text).unwrap();
  let output = run_cli(root, &["deps", "artifacts.jsonl", TARGET]);
  let printed = String::from_utf8_lossy(&output.stdout).lines().map(str::to_string).collect();
  (printed, output.status.code(), String::from_utf8_lossy(&output.stderr).trim().to_string())
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/wasm_deps.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 9);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let files = files(state, mutant);
    let want = expected(state);
    let decided = domain(&files, mutant);
    if decided != want {
      return Err(Divergence { step, action, field: "domain", expected: want.join(","), actual: decided.join(",") });
    }
    let result = state["result"].as_str().unwrap();
    let passes = outcome(!decided.is_empty()) == Outcome::Listed;
    if passes != (result == "listed") {
      return Err(Divergence {
        step,
        action,
        field: "outcome",
        expected: result.to_string(),
        actual: passes.to_string(),
      });
    }
    let root = tempdir().unwrap();
    let (printed, code, stderr) = observe(&files, root.path());
    let exit = if result == "listed" { Some(0) } else { Some(1) };
    if printed != want || code != exit {
      let actual = format!("{} (exit {code:?}: {stderr})", printed.join(","));
      return Err(Divergence { step, action, field: "result", expected: want.join(","), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_wasm_deps_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

const SPIN: &str = "/r/target/wasm32-unknown-unknown/debug/build/spin/out";
const PORT: &str = "/r/target/wasm32-unknown-unknown/debug/build/port/out";

#[test]
fn host_rlib_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "domain",
    expected: format!("{PORT},{SPIN}"),
    actual:   PORT.to_string(),
  };
  assert_eq!(replay(Mutant::HostRlib), Err(divergence));
}

#[test]
fn rmeta_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "domain",
    expected: format!("{PORT},{SPIN}"),
    actual:   PORT.to_string(),
  };
  assert_eq!(replay(Mutant::Rmeta), Err(divergence));
}

#[test]
fn keep_duplicates_diverges() {
  let divergence = Divergence {
    step:     1,
    action:   "step",
    field:    "domain",
    expected: SPIN.to_string(),
    actual:   format!("{SPIN},{SPIN}"),
  };
  assert_eq!(replay(Mutant::KeepDuplicates), Err(divergence));
}

#[test]
fn rlib_anywhere_diverges() {
  let divergence = Divergence {
    step:     2,
    action:   "step",
    field:    "domain",
    expected: String::new(),
    actual:   SPIN.to_string(),
  };
  assert_eq!(replay(Mutant::RlibAnywhere), Err(divergence));
}

#[test]
fn target_substring_diverges() {
  let divergence = Divergence {
    step:     2,
    action:   "step",
    field:    "domain",
    expected: String::new(),
    actual:   "/r/target/wasm32-unknown-unknown-extra/debug/build/spin/out".to_string(),
  };
  assert_eq!(replay(Mutant::TargetSubstring), Err(divergence));
}

/// `deps` lists each directory of the rlibs built for the target once and in order, whatever order
/// the build output names them in. It leaves out host rlibs, a directory with only an `.rmeta`, and
/// an rlib on a line that is not a compiler artifact.
#[test]
fn deps_lists_target_rlib_directories() {
  let root = tempdir().unwrap();
  let target = format!("/r/target/{TARGET}/debug/build");
  let rows = [
    json!({"reason": "build-script-executed", "filenames": [format!("{target}/zz-script/ff/out/libzz-ff.rlib")]}),
    json!({"reason": "compiler-artifact", "filenames": [format!("{target}/yy-meta/ee/out/libyy-ee.rmeta")]}),
    json!({"reason": "compiler-artifact", "filenames": [format!("{target}/spin/bb/out/libspin-bb.rlib")]}),
    json!({"reason": "compiler-artifact", "filenames": ["/r/target/debug/build/serde_derive/cc/out/libserde_derive-cc.dylib", "/r/target/debug/build/syn/dd/out/libsyn-dd.rlib"]}),
    json!({"reason": "compiler-artifact", "filenames": [format!("{target}/fraktor-actor-port/aa/out/libsecond-aa.rlib")]}),
    json!({"reason": "compiler-artifact", "filenames": [format!("{target}/fraktor-actor-port/aa/out/libfraktor_actor_port-aa.rmeta"), format!("{target}/fraktor-actor-port/aa/out/libfraktor_actor_port-aa.rlib")]}),
    json!({"reason": "build-finished", "success": true}),
  ];
  let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
  fs::write(root.path().join("artifacts.jsonl"), text).unwrap();
  let output = run_cli(root.path(), &["deps", "artifacts.jsonl", TARGET]);
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let expected = format!("{target}/fraktor-actor-port/aa/out\n{target}/spin/bb/out\n");
  assert_eq!(String::from_utf8_lossy(&output.stdout), expected);

  let output = run_cli(root.path(), &["deps", "artifacts.jsonl", "thumbv7em-none-eabihf"]);
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(stderr.trim(), "artifacts.jsonl: no rlib built for thumbv7em-none-eabihf");
}
