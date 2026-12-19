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
      .args(["build", "-j2", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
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
  action disabled = all { false, st' = st }
  action drive = all {
    init,
  }
    .then(recordValue(9007199254740993))
  run sampleTest = drive
    .expect(and {
      st.values == [9007199254740993],
      st.omitted == 1,
    }
    )
    .then(recordValue(2))
    .then(disabled).fail()
  run laterTest = init.then(recordValue(45))
}"#;

fn expected(n: i64) -> String {
  format!(
    "{{\n\"sampleTest\":[{{\"action\":\"all {{ init, }}\",\"st\":{{\"values\":[0]}}}},\
    {{\"action\":\"recordValue({n})\",\"st\":{{\"values\":[{n}]}}}},\
    {{\"action\":\"recordValue(2)\",\"st\":{{\"values\":[2]}}}},\
    {{\"action\":\"disabled\",\"st\":{{\"values\":[2]}}}}]\n}}\n"
  )
}

fn write(root: &Path, file: &str, data: Value) {
  fs::write(root.join(file), data.to_string()).unwrap();
}

fn setup(root: &Path, op: &str, replacement: i64, only: Option<&str>) {
  let before = if op == "edit" { "recordValue(" } else { "recordValue(9007199254740993)" };
  let declaration = json!({
    "spec":"sample.qnt", "out":"one_traces.json", "fields":["st"], "runs":["sampleTest"],
    "projection":{"keys":["values"],"bigint":"integer"},
    "mutants":[{"name":"flip","runs":["sampleTest"],
      "edits":[{"before":before,"after":format!("recordValue({replacement})")}]}]
  });
  let mut outputs = Vec::new();
  if only != Some("two") {
    write(root, "quint-fixtures/one.json", declaration.clone());
    outputs.push("one_traces.json");
  }
  if only != Some("one") {
    let mut other = declaration;
    other["out"] = json!("two_traces.json");
    other["mutants"] = json!([]);
    write(root, "quint-fixtures/two.json", other);
    outputs.push("two_traces.json");
  }
  write(
    root,
    "mbt-replays/read.json",
    json!({
      "spec":"sample.qnt","generator":GENERATOR,"role":"positive","fixtures":outputs,
      "negative_controls": if only == Some("two") {vec![]} else {vec!["flip"]}
    }),
  );
  if only == Some("two") {
    return;
  }
  let spec = if op == "registration" { "other.qnt" } else { "sample.qnt" };
  write(
    root,
    "mbt-replays/flip.json",
    json!({
      "spec":spec,"generator":GENERATOR,"role":"negative","fixture":"one_flip_traces.json"
    }),
  );
}

fn invoke(root: &Path, state: &Value) -> Output {
  let op = state["op"].as_str().unwrap();
  let mut cmd = Command::new(cli());
  cmd.current_dir(root).arg("quint-fixtures");
  match op {
    | "inspect" => cmd.arg("--inspect"),
    | "check" | "corrupt" => cmd.arg("--check"),
    | "shard" => cmd.arg("--shard=0/2"),
    | "write" | "edit" | "registration" => &mut cmd,
    | _ => panic!("unexpected action {op}"),
  };
  let names = state["names"].as_array().unwrap();
  if op != "shard" {
    let part = state["part"]["#bigint"].as_str().unwrap();
    cmd.arg(format!("--shard={part}/2"));
  }
  cmd.args(names.iter().map(|name| name.as_str().unwrap())).output().unwrap()
}

fn oracle(root: &Path, name: &str) -> Vec<Value> {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().find(|p| p.join("package.json").is_file()).unwrap();
  let run = Command::new(repo.join("node_modules/.bin/quint"))
    .args(["test", "--seed=0x739", &format!("--match=^{name}$")])
    .arg(format!("--out-itf={}/{{test}}.json", root.display()))
    .arg(repo.join("tools/xtask/specs/quint_fixtures.qnt"))
    .output()
    .unwrap();
  assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
  let trace: Value = serde_json::from_slice(&fs::read(root.join(format!("{name}.json"))).unwrap()).unwrap();
  let states: Value = serde_json::from_str(include_str!("data/quint_fixtures.json")).unwrap();
  assert_eq!(trace["states"], states[name]);
  trace["states"].as_array().unwrap().clone()
}

fn evaluator_tree() -> tempfile::TempDir {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().find(|p| p.join("package.json").is_file()).unwrap();
  let dir = sample_tree();
  std::os::unix::fs::symlink(repo.join("node_modules"), dir.path().join("node_modules")).unwrap();
  dir
}

fn replay(replacement: i64) -> Result<(), (usize, String, String)> {
  let dir = evaluator_tree();
  let root = dir.path();
  for (index, state) in oracle(root, "lifecycleTest").iter().enumerate() {
    let op = state["op"].as_str().unwrap();
    setup(root, op, replacement, None);
    let changed = expected(-7).replacen("[-7]", "[-8]", 1);
    let changed_positive = expected(9007199254740993).replacen("[9007199254740993]", "[9007199254740992]", 1);
    if op == "corrupt" {
      fs::write(root.join("one_traces.json"), &changed_positive).unwrap();
      fs::write(root.join("one_flip_traces.json"), &changed).unwrap();
    }
    let result = invoke(root, state);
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
    if matches!(op, "write" | "check" | "corrupt") {
      let stdout = String::from_utf8_lossy(&result.stdout);
      let owners: Vec<_> =
        stdout.lines().map(|line| line.strip_prefix("[fixture] ").unwrap().split_once(':').unwrap().0).collect();
      assert_eq!(json!(owners), state["owners"], "step {index} {op}: {stdout}");
    }
    if op == "corrupt" {
      assert!(
        stderr.contains("one_traces.json differs from sample.qnt") && !stderr.contains("two_traces.json"),
        "step {index} {op} owners {}: {stderr}",
        state["owners"]
      );
    }
    if op == "inspect" {
      let plan = String::from_utf8(result.stdout).unwrap();
      assert!(plan.contains("one_flip_traces.json") && !plan.contains("two_traces.json"), "{plan}");
    }
    assert!(!root.join("two_traces.json").exists(), "step {index} {op} wrong shard");
    for (file, bytes) in [
      ("one_traces.json", if state["disk"] == "changed" { changed_positive } else { expected(9007199254740993) }),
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
  assert_eq!(partitions(false), Ok(()));
}

#[test]
fn unsharded_check_reports_every_stale_or_missing_file() {
  let dir = evaluator_tree();
  let root = dir.path();
  setup(root, "check", -7, None);
  fs::write(root.join("one_traces.json"), expected(9007199254740992)).unwrap();
  fs::write(root.join("one_flip_traces.json"), expected(-8)).unwrap();
  let result = Command::new(cli()).current_dir(root).args(["quint-fixtures", "--check"]).output().unwrap();
  let stderr = String::from_utf8_lossy(&result.stderr);
  assert_eq!(result.status.code(), Some(1), "{stderr}");
  for file in ["one_traces.json", "one_flip_traces.json", "two_traces.json"] {
    assert!(stderr.contains(&format!("{file} differs from sample.qnt")), "{file}: {stderr}");
  }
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
    run later = all {
      init,
    }
      .then(last)
  }"#;
  assert_eq!(actions(source, "later").unwrap(), ["all { init, }", "last"]);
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

fn sample_tree() -> tempfile::TempDir {
  let dir = tempfile::tempdir().unwrap();
  fs::create_dir(dir.path().join("quint-fixtures")).unwrap();
  fs::create_dir(dir.path().join("mbt-replays")).unwrap();
  fs::write(dir.path().join("sample.qnt"), MODEL).unwrap();
  dir
}

fn inspect_part(root: &Path, state: &Value, duplicate: bool) -> Output {
  let mut cmd = Command::new(cli());
  cmd.current_dir(root).arg("quint-fixtures");
  let part = state["part"]["#bigint"].as_str().unwrap();
  if part != "0" {
    let k = if duplicate && part == "2" { "1" } else { part };
    cmd.arg(format!("--shard={k}/3"));
  }
  let op = state["op"].as_str().unwrap();
  if op == "empty" {
    return cmd.output().unwrap();
  }
  match op {
    | "inspect" => cmd.arg("--inspect"),
    | "check" => cmd.arg("--check"),
    | "write" => &mut cmd,
    | "unknown" => cmd.arg("missing"),
    | "duplicate" => cmd.arg("two"),
    | _ => panic!("unknown op {op}"),
  };
  cmd.args(state["names"].as_array().unwrap().iter().map(|n| n.as_str().unwrap())).output().unwrap()
}

fn partitions(duplicate: bool) -> Result<(), (usize, Vec<String>)> {
  let traces = tempfile::tempdir().unwrap();
  let mut full = Vec::new();
  let mut union = Vec::new();
  for (i, state) in oracle(traces.path(), "partitionsTest").iter().enumerate() {
    let dir = sample_tree();
    let root = dir.path();
    let op = state["op"].as_str().unwrap();
    if op != "empty" {
      let only = match state["names"].as_array().unwrap().as_slice() {
        | [name] => name.as_str(),
        | _ => None,
      };
      setup(root, op, -7, only);
    }
    let result = inspect_part(root, state, duplicate);
    let code = state["status"]["#bigint"].as_str().unwrap().parse::<i32>().unwrap();
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert_eq!(result.status.code(), Some(code), "step {i} {op}: {stderr}");
    assert_eq!(stderr.is_empty(), code == 0, "step {i} {op}: {stderr}");
    let files: Vec<String> = String::from_utf8(result.stdout)
      .unwrap()
      .lines()
      .map(|line| {
        let item: Value = serde_json::from_str(line).unwrap();
        item["out"].as_str().unwrap().to_owned()
      })
      .collect();
    let expected: Vec<_> = state["owners"]
      .as_array()
      .unwrap()
      .iter()
      .flat_map(|n| if n == "one" { vec!["one_traces.json", "one_flip_traces.json"] } else { vec!["two_traces.json"] })
      .collect();
    if files != expected {
      return Err((i, files));
    }
    match state["part"]["#bigint"].as_str().unwrap() {
      | "0" => {
        full = files;
        union.clear();
      },
      | "1" | "2" | "3" if op == "inspect" => {
        union.extend(files);
        if state["part"]["#bigint"] == "3" {
          assert_eq!(union, full, "step {i} partition union");
        }
      },
      | "3" => {},
      | other => panic!("unexpected shard {other} at step {i}"),
    }
    assert!(
      ["one_traces.json", "two_traces.json", "one_flip_traces.json"].iter().all(|path| !root.join(path).exists()),
      "step {i} {op} wrote a file"
    );
  }
  Ok(())
}

#[test]
fn repeated_first_shard_diverges() {
  assert_eq!(partitions(true), Err((2, vec!["one_traces.json".into(), "one_flip_traces.json".into()])));
}

#[test]
fn failed_generation_preserves_the_destination() {
  let dir = evaluator_tree();
  let root = dir.path();
  setup(root, "write", -7, Some("one"));
  fs::write(root.join("one_traces.json"), "original").unwrap();
  let input = "quint-fixtures/one.json";
  let mut declaration: Value = serde_json::from_slice(&fs::read(root.join(input)).unwrap()).unwrap();
  declaration["fields"] = json!(["absent"]);
  write(root, input, declaration.clone());
  let run = || Command::new(cli()).current_dir(root).args(["quint-fixtures", "one"]).output().unwrap();
  let missing = run();
  assert_eq!(missing.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&missing.stderr).contains("sampleTest step 0 all { init, }: missing absent"));
  declaration["out"] = json!("one.json");
  write(root, input, declaration);
  let invalid = run();
  assert_eq!(invalid.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&invalid.stderr).contains("expected _traces.json: one.json"));
  assert_eq!(fs::read_to_string(root.join("one_traces.json")).unwrap(), "original");
  assert!(!root.join("one.json").exists());
}

#[test]
fn reject_malformed_registration_and_shards() {
  let dir = sample_tree();
  let root = dir.path();
  setup(root, "inspect", -7, None);
  for arg in ["0/3", "01/3", "4/3", "1/0", "2"] {
    let out = Command::new(cli())
      .current_dir(root)
      .args(["quint-fixtures", "--inspect", &format!("--shard={arg}")])
      .output()
      .unwrap();
    assert_eq!(out.status.code(), Some(2), "{arg}");
  }
  write(
    root,
    "mbt-replays/flip.json",
    json!({"generator":GENERATOR,"role":"negative","spec":"sample.qnt",
    "fixture":"one_flip_traces.json","fixtures":false}),
  );
  let out = Command::new(cli()).current_dir(root).args(["quint-fixtures", "--inspect"]).output().unwrap();
  assert_eq!(out.status.code(), Some(2), "mixed fixture keys");
  assert!(String::from_utf8_lossy(&out.stderr).contains("invalid fixture list"));
}
