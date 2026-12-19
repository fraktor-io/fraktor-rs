// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use wasm_deps_domain::{listed, outcome, File, Outcome};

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

/// A change to the build output the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The rlib sits in the host's `<target-dir>/debug/` where the trace has it built for the target.
  HostRlib,
  /// The file is an `.rmeta` where the trace has an `.rlib`.
  Rmeta,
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

fn facts(state: &Value) -> File {
  let flag = |name: &str| state["current"][name].as_bool().unwrap();
  File {
    compiler_artifact: flag("compilerArtifact"),
    rlib:              flag("rlib"),
    for_target:        flag("forTarget"),
  }
}

/// Writes a build output of one line naming one file with the facts of a trace state, runs `deps`,
/// and returns `listed` when the CLI listed the file's directory and exited 0, `no-rlib` when it
/// listed nothing and exited 1.
fn observe(file: File, mutant: Mutant, root: &Path) -> String {
  let for_target = file.for_target && mutant != Mutant::HostRlib;
  let rlib = file.rlib && mutant != Mutant::Rmeta;
  let dir = if for_target {
    format!("/r/target/{TARGET}/debug/build/spin/aa/out")
  } else {
    "/r/target/debug/build/spin/aa/out".to_string()
  };
  let name = if rlib { "libspin-aa.rlib" } else { "libspin-aa.rmeta" };
  let reason = if file.compiler_artifact { "compiler-artifact" } else { "build-script-executed" };
  let row = json!({"reason": reason, "filenames": [format!("{dir}/{name}")]});
  fs::write(root.join("artifacts.jsonl"), format!("{row}\n")).unwrap();
  let output = run_cli(root, &["deps", "artifacts.jsonl", TARGET]);
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  match output.status.code() {
    | Some(0) if stdout == format!("{dir}\n") => "listed".to_string(),
    | Some(1) if stdout.is_empty() && stderr.trim() == format!("artifacts.jsonl: no rlib built for {TARGET}") => {
      "no-rlib".to_string()
    },
    | code => format!("exit {code:?}: {stdout}{stderr}"),
  }
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/wasm_deps.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 9);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap();
    let domain = match outcome(listed(facts(state))) {
      | Outcome::Listed => "listed",
      | Outcome::NoRlib => "no-rlib",
    };
    if domain != expected {
      let (expected, actual) = (expected.to_string(), domain.to_string());
      return Err(Divergence { step, action, field: "domain", expected, actual });
    }
    let root = tempdir().unwrap();
    let actual = observe(facts(state), mutant, root.path());
    if actual != expected {
      return Err(Divergence { step, action, field: "result", expected: expected.to_string(), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_wasm_deps_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn host_rlib_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: "listed".to_string(),
    actual:   "no-rlib".to_string(),
  };
  assert_eq!(replay(Mutant::HostRlib), Err(divergence));
}

#[test]
fn rmeta_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: "listed".to_string(),
    actual:   "no-rlib".to_string(),
  };
  assert_eq!(replay(Mutant::Rmeta), Err(divergence));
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
