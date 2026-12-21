// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command},
};

use serde_json::{json, Value};

fn states(root: &Path, path: PathBuf, args: &[&str]) -> Value {
  let status =
    Command::new("quint").current_dir(root).args(args).arg(format!("--out-itf={}", path.display())).status().unwrap();
  assert!(status.success());
  let mut trace: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
  fs::remove_file(path).unwrap();
  trace["states"].take()
}

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let spec = "specs/heavy_dispatch.qnt";
  // The walk over the decision table, then the per-workflow round scenarios.
  let walk = states(root, env::temp_dir().join(format!("heavy-dispatch-{}.itf.json", id())), &[
    "run",
    spec,
    "--step=walk",
    "--max-samples=1",
    "--max-steps=12",
    "--invariant=safe",
  ]);
  let round = states(root, env::temp_dir().join(format!("heavy-dispatch-round-{}.itf.json", id())), &[
    "test",
    spec,
    "--match=^serialRoundTest$",
    "--max-samples=1",
  ]);
  let ci_failure = states(root, env::temp_dir().join(format!("heavy-dispatch-ci-failure-{}.itf.json", id())), &[
    "test",
    spec,
    "--match=^ciFailureDoesNotRedispatchLeanOrQuintTest$",
    "--max-samples=1",
  ]);
  let cron = states(root, env::temp_dir().join(format!("heavy-dispatch-cron-{}.itf.json", id())), &[
    "test",
    spec,
    "--match=^cronRunSkipsDispatchTest$",
    "--max-samples=1",
  ]);
  let file = root.join("xtask/tests/data/heavy_dispatch.json");
  let data = serde_json::to_string(&json!({ "states": walk, "round": round, "ci_failure": ci_failure, "cron": cron }))
    .unwrap()
    + "\n";
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(file).unwrap(), data)
  } else {
    fs::write(file, data).unwrap()
  }
}
