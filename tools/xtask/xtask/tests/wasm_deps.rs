// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::tempdir;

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

/// `deps` lists each directory of the rlibs built for the target once, and leaves out host rlibs
/// and other files.
#[test]
fn deps_lists_target_rlib_directories() {
  let root = tempdir().unwrap();
  let target = "/r/target/wasm32-unknown-unknown/debug/build";
  let rows = [
    json!({"reason": "compiler-artifact", "filenames": [format!("{target}/fraktor-actor-port/aa/out/libfraktor_actor_port-aa.rlib")]}),
    json!({"reason": "compiler-artifact", "filenames": [format!("{target}/fraktor-actor-port/aa/out/libfraktor_actor_port-aa.rmeta"), format!("{target}/spin/bb/out/libspin-bb.rlib")]}),
    json!({"reason": "compiler-artifact", "filenames": ["/r/target/debug/build/serde_derive/cc/out/libserde_derive-cc.dylib", "/r/target/debug/build/syn/dd/out/libsyn-dd.rlib"]}),
    json!({"reason": "build-finished", "success": true}),
  ];
  let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
  fs::write(root.path().join("artifacts.jsonl"), text).unwrap();
  let output = run_cli(root.path(), &["deps", "artifacts.jsonl", "wasm32-unknown-unknown"]);
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let expected = format!("{target}/fraktor-actor-port/aa/out\n{target}/spin/bb/out\n");
  assert_eq!(String::from_utf8_lossy(&output.stdout), expected);

  let output = run_cli(root.path(), &["deps", "artifacts.jsonl", "thumbv7em-none-eabihf"]);
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(stderr.trim(), "artifacts.jsonl: no rlib built for thumbv7em-none-eabihf");
}
