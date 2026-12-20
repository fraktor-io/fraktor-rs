// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use wasm_deps_domain::{first, listed, outcome, Outcome};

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
  /// The first file's directory is the host's `<target-dir>/debug/` where the trace has the target.
  HostRlib,
  /// The first file is an `.rmeta` where the trace has an `.rlib`.
  Rmeta,
  /// A repeated directory in the same state uses a non-canonical separator (`//`), so byte-exact
  /// deduplication keeps both lines instead of one.
  KeepDuplicates,
  /// The first file's name only contains `.rlib` (`.rlib.d`), where the trace has an `.rlib`.
  RlibAnywhere,
  /// The first file's path only contains the target as a prefix (`/<target>-extra/`), not as a
  /// whole component.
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
      match mutant {
        | Mutant::None => {},
        | Mutant::HostRlib => {
          if i == 0 {
            dir = dir.replace(&format!("/{TARGET}/"), "/");
          }
        },
        | Mutant::Rmeta => {
          if i == 0 && ext == "rlib" {
            ext = "rmeta".to_string();
          }
        },
        | Mutant::KeepDuplicates => {
          if i == 1 && ext == "rlib" && dir == dir_path(&rows[0]["dir"]) {
            dir = dir.replace("/out", "//out");
          }
        },
        | Mutant::RlibAnywhere => {
          if i == 0 && ext == "rlib" {
            ext = "rlib.d".to_string();
          }
        },
        | Mutant::TargetSubstring => {
          if i == 0 {
            dir = dir.replace(&format!("/{TARGET}/"), &format!("/{TARGET}-extra/"));
          }
        },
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

/// The directories the domain prints for the unmutated trace files, in order.
fn domain(files: &[(bool, String)]) -> Vec<String> {
  let target = TARGET.as_bytes();
  let dirs: Vec<Vec<u8>> = files
    .iter()
    .filter(|(artifact, path)| listed(*artifact, path.as_bytes(), target))
    .map(|(_, path)| Path::new(path).parent().unwrap().display().to_string().into_bytes())
    .collect();
  let mut printed: Vec<String> =
    (0..dirs.len()).filter(|&i| first(&dirs, i)).map(|i| String::from_utf8(dirs[i].clone()).unwrap()).collect();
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
    let trace_files = files(state, Mutant::None);
    let want = expected(state);
    let decided = domain(&trace_files);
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
    let cli_files = files(state, mutant);
    let root = tempdir().unwrap();
    let (printed, code, stderr) = observe(&cli_files, root.path());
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
const SPIN_DUP: &str = "/r/target/wasm32-unknown-unknown/debug/build/spin//out";
const PORT: &str = "/r/target/wasm32-unknown-unknown/debug/build/port/out";

#[test]
fn host_rlib_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: format!("{PORT},{SPIN}"),
    actual:   format!("{PORT} (exit Some(0): )"),
  };
  assert_eq!(replay(Mutant::HostRlib), Err(divergence));
}

#[test]
fn rmeta_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: format!("{PORT},{SPIN}"),
    actual:   format!("{PORT} (exit Some(0): )"),
  };
  assert_eq!(replay(Mutant::Rmeta), Err(divergence));
}

#[test]
fn keep_duplicates_diverges() {
  let divergence = Divergence {
    step:     1,
    action:   "step",
    field:    "result",
    expected: SPIN.to_string(),
    actual:   format!("{SPIN_DUP},{SPIN} (exit Some(0): )"),
  };
  assert_eq!(replay(Mutant::KeepDuplicates), Err(divergence));
}

#[test]
fn rlib_anywhere_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: format!("{PORT},{SPIN}"),
    actual:   format!("{PORT} (exit Some(0): )"),
  };
  assert_eq!(replay(Mutant::RlibAnywhere), Err(divergence));
}

#[test]
fn target_substring_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: format!("{PORT},{SPIN}"),
    actual:   format!("{PORT} (exit Some(0): )"),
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
