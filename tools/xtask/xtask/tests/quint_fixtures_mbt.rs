// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use quint_fixtures_domain::{actions, replace, shard};
use serde_json::{json, Value};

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

const GENERATOR: &str = "tools/xtask/xtask/src/quint_fixtures.rs";
const MODEL: &str = r#"module sample {
  var st: { values: List[int], omitted: int }
  action init = st' = { values: [0], omitted: 1 }
  action recordValue(n: int): bool = st' = { ...st, values: [n] }
  run sampleTest = init.then(recordValue(9007199254740993))
    .expect(and {
      st.values == [9007199254740993],
      st.omitted == 1,
    })
    .then(recordValue(2))
}"#;

fn expected(n: i64) -> String {
  format!(
    "{{\n\"sampleTest\":[{{\"action\":\"init\",\"st\":{{\"values\":[0]}}}},\
    {{\"action\":\"recordValue({n})\",\"st\":{{\"values\":[{n}]}}}},\
    {{\"action\":\"recordValue(2)\",\"st\":{{\"values\":[2]}}}}]\n}}\n"
  )
}

fn write(root: &Path, file: &str, data: Value) {
  fs::write(root.join(file), data.to_string()).unwrap();
}

fn setup(root: &Path, op: &str, replacement: i64) {
  let before = if op == "edit" { "recordValue(" } else { "recordValue(9007199254740993)" };
  let declaration = json!({
    "spec":"sample.qnt", "out":"one_traces.json", "fields":["st"], "runs":["sampleTest"],
    "projection":{"keys":["values"],"bigint":"integer"},
    "mutants":[{"name":"flip","runs":["sampleTest"],
      "edits":[{"before":before,"after":format!("recordValue({replacement})")}]}]
  });
  write(root, "quint-fixtures/one.json", declaration.clone());
  let mut other = declaration;
  other["out"] = json!("two_traces.json");
  other["mutants"] = json!([]);
  write(root, "quint-fixtures/two.json", other);
  write(
    root,
    "mbt-replays/read.json",
    json!({
      "spec":"sample.qnt","generator":GENERATOR,"role":"positive","fixtures":["one_traces.json","two_traces.json"],
      "negative_controls":["flip"]
    }),
  );
  let spec = if op == "registration" { "other.qnt" } else { "sample.qnt" };
  write(
    root,
    "mbt-replays/flip.json",
    json!({
      "spec":spec,"generator":GENERATOR,"role":"negative","fixture":"one_flip_traces.json"
    }),
  );
}

fn invoke(root: &Path, op: &str) -> Output {
  let mut cmd = Command::new(cli());
  cmd.current_dir(root).arg("quint-fixtures");
  match op {
    | "inspect" => cmd.arg("--inspect"),
    | "check" | "corrupt" => cmd.arg("--check"),
    | "shard" => cmd.arg("--shard=0/2"),
    | "write" | "edit" | "registration" => &mut cmd,
    | _ => panic!("unexpected action {op}"),
  };
  if op != "shard" {
    cmd.arg("--shard=2/2");
  }
  cmd.args(["two", "one"]).output().unwrap()
}

fn oracle(root: &Path, repo: &Path) -> Vec<Value> {
  let run = Command::new(repo.join("node_modules/.bin/quint"))
    .args(["test", "--seed=0x739", "--match=^lifecycleTest$"])
    .arg(format!("--out-itf={}/{{test}}.json", root.display()))
    .arg(repo.join("tools/xtask/specs/quint_fixtures.qnt"))
    .output()
    .unwrap();
  assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
  let trace: Value = serde_json::from_slice(&fs::read(root.join("lifecycleTest.json")).unwrap()).unwrap();
  let states: Vec<Value> = serde_json::from_str(include_str!("data/quint_fixtures.json")).unwrap();
  assert_eq!(trace["states"], json!(states));
  states
}

fn replay(replacement: i64) -> Result<(), (usize, String, String)> {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().find(|p| p.join("package.json").is_file()).unwrap();
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  std::os::unix::fs::symlink(repo.join("node_modules"), root.join("node_modules")).unwrap();
  fs::create_dir(root.join("quint-fixtures")).unwrap();
  fs::create_dir(root.join("mbt-replays")).unwrap();
  fs::write(root.join("sample.qnt"), MODEL).unwrap();
  for (index, state) in oracle(root, repo).iter().enumerate() {
    let op = state["op"].as_str().unwrap();
    setup(root, op, replacement);
    let changed = expected(-7).replacen("[-7]", "[-8]", 1);
    if op == "corrupt" {
      fs::write(root.join("one_flip_traces.json"), &changed).unwrap();
    }
    let result = invoke(root, op);
    let stderr = String::from_utf8_lossy(&result.stderr);
    let code = state["status"]["#bigint"].as_str().unwrap().parse::<i32>().unwrap();
    assert_eq!(result.status.code(), Some(code), "step {index} {op}: {stderr}");
    let reason = match op {
      | "check" if code == 1 => "one_traces.json differs from sample.qnt",
      | "corrupt" => "one_flip_traces.json differs from sample.qnt",
      | "edit" => "exactly once",
      | "registration" => "one_flip_traces.json",
      | "shard" => "--shard",
      | _ => "",
    };
    assert!(stderr.contains(reason), "step {index} {op}: {stderr}");
    if op == "inspect" {
      let plan = String::from_utf8(result.stdout).unwrap();
      assert!(plan.contains("one_flip_traces.json") && !plan.contains("two_traces.json"), "{plan}");
    }
    assert!(!root.join("two_traces.json").exists(), "step {index} {op} wrong shard");
    for (file, bytes) in [
      ("one_traces.json", expected(9007199254740993)),
      ("one_flip_traces.json", if state["disk"] == "changed" { changed } else { expected(-7) }),
    ] {
      let path = root.join(file);
      if state["disk"] == "absent" {
        assert!(!path.exists(), "step {index} {op} wrote {file}");
      } else if fs::read_to_string(path).unwrap() != bytes {
        return Err((index, op.to_owned(), file.to_owned()));
      }
    }
  }
  Ok(())
}

#[test]
fn replay_fixture_commands() {
  assert_eq!(replay(-7), Ok(()));
}

#[test]
fn changed_edit_diverges_before_final_state() {
  assert_eq!(replay(-8), Err((2, "write".to_owned(), "one_flip_traces.json".to_owned())));
}

#[test]
fn scan_only_named_links() {
  let source = r#"module links {
    // run chosen = wrong
    run chosenLonger = wrong
    action pair = init.then(emit("λ)", inner(1)))
    run chosen = pair.then(last).expect(ok)
    run later = wrong
  }"#;
  assert_eq!(actions(source, "chosen").unwrap(), ["init", r#"emit("λ)", inner(1))"#, "last"]);
  assert_eq!(replace("aaa", "aa", "aa!").unwrap(), "aa!a");
  assert_eq!(replace("aaa", "a", "b"), Err("must match \"a\" exactly once".into()));
}

#[test]
fn every_position_has_one_owner() {
  assert_eq!(shard(0, 0), None);
  for n in 1..=7 {
    for i in 0..35 {
      let owner = (0..n).find(|k| (*k..35).step_by(n).any(|p| p == i));
      assert_eq!(shard(i, n), owner);
    }
  }
}
