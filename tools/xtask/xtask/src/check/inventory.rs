// SPDX-License-Identifier: Apache-2.0
mod binary;
use super::unique;
use super::Result;
use binary::Binary;
use check_domain::{
  inventory_parity, CheckPlan, InventoryComparison, LaneAssignment, Obligation, Presence, TestIdentity,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  fs::OpenOptions,
  path::Path,
  process::{Command, Stdio},
};

type Tests = BTreeMap<TestIdentity<String>, Presence>;

#[derive(Serialize, Deserialize)]
struct Record {
  job: String,
  step: String,
  command: Vec<String>,
  error: Value,
  binaries: Vec<Binary>,
}

fn output(cmd: &mut Command) -> Result<String> {
  let result = cmd.stderr(Stdio::inherit()).output()?;
  if !result.status.success() {
    return Err(format!("{cmd:?} exited {}", result.status).into());
  }
  Ok(String::from_utf8(result.stdout)?)
}

fn field<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
  v[k].as_str().filter(|x| !x.is_empty()).ok_or_else(|| format!("missing {k}").into())
}

fn binary(v: &Value, root: &Path) -> Result<Binary> {
  let manifest = Path::new(field(v, "manifest_path")?);
  let dir = manifest.parent().ok_or("missing manifest directory")?;
  let parsed: toml::Value = toml::from_str(&fs::read_to_string(manifest)?)?;
  let package =
    parsed.get("package").and_then(|p| p.get("name")).and_then(toml::Value::as_str).ok_or("package name")?.to_string();
  let target = field(&v["target"], "name")?.to_string();
  let kinds = serde_json::from_value(v["target"]["kind"].clone())?;
  let executable = field(v, "executable")?;
  let list = |args: &[&str]| -> Result<Vec<String>> {
    let text = output(Command::new(executable).current_dir(dir).args(args).args(["--list", "--format", "terse"]))?;
    text
      .lines()
      .map(|s| s.strip_suffix(": test").map(String::from).ok_or_else(|| format!("unsupported libtest line {s}").into()))
      .collect()
  };
  let compiled = list(&[])?;
  let ignored = list(&["--ignored"])?;
  let selected = compiled.iter().filter(|n| !ignored.contains(n)).cloned().collect();
  let manifest = manifest.strip_prefix(root)?.to_str().ok_or("manifest path")?.replace('\\', "/");
  Ok(Binary { package, manifest, target, kinds, listed: true, mode: "normal".into(), compiled, ignored, selected })
}

fn collect() -> Result<Record> {
  let root = env::current_dir()?.canonicalize()?;
  let args = ["test", "--locked", "--workspace"];
  let build = output(Command::new("cargo").args(args).args(["--no-run", "--message-format=json"]))?;
  let mut binaries = vec![];
  for line in build.lines() {
    let v: Value = serde_json::from_str(line)?;
    if v["reason"] == "compiler-artifact" && v["profile"]["test"] == true && !v["executable"].is_null() {
      binaries.push(binary(&v, &root)?);
    }
  }
  Ok(Record {
    job: "check".into(),
    step: "cargo test".into(),
    command: vec!["cargo".into(), "test".into(), "--locked".into(), "--workspace".into()],
    error: Value::Null,
    binaries,
  })
}

fn insert(tests: &mut Tests, binary: (&str, &str, &str), name: &str, p: Presence) {
  let id = TestIdentity { package: binary.0.into(), target: binary.1.into(), kind: binary.2.into(), name: name.into() };
  tests.entry(id).and_modify(|s| *s = Presence::Duplicate).or_insert(p);
}

fn baseline(record: &Record) -> Result<Tests> {
  if record.job != "check"
    || record.step != "cargo test"
    || !record.error.is_null()
    || record.command != ["cargo", "test", "--locked", "--workspace"]
  {
    return Err("wrong Cargo evidence".into());
  }
  let mut tests = Tests::new();
  let mut seen = BTreeSet::new();
  for b in &record.binaries {
    let key = (b.package.as_str(), b.target.as_str(), b.kinds[0].as_str());
    let partition: BTreeSet<_> = b.selected.iter().chain(&b.ignored).collect();
    if !seen.insert(key)
      || !b.listed
      || b.mode != "normal"
      || b.manifest.is_empty()
      || key.0.is_empty()
      || key.1.is_empty()
      || !matches!(key.2, "lib" | "test" | "bin")
      || partition.len() != b.selected.len() + b.ignored.len()
      || partition.len() != b.compiled.len()
      || partition != b.compiled.iter().collect()
    {
      return Err(format!("invalid Cargo target {key:?}").into());
    }
    for n in &b.compiled {
      if n.is_empty() {
        return Err("empty test name".into());
      }
      insert(&mut tests, key, n, if b.ignored.contains(n) { Presence::Ignored } else { Presence::Selected });
    }
  }
  if !tests.values().any(|v| *v == Presence::Selected) {
    return Err("empty selection".into());
  }
  Ok(tests)
}

fn compare(record: &Record, list: &Value) -> Result<()> {
  let cargo = baseline(record)?;
  let mut next = Tests::new();
  let mut binaries: BTreeSet<_> =
    record.binaries.iter().map(|b| (b.package.as_str(), b.target.as_str(), b.kinds[0].as_str())).collect();
  for suite in list["rust-suites"].as_object().ok_or("no suites")?.values() {
    let key = (field(suite, "package-name")?, field(suite, "binary-name")?, field(suite, "kind")?);
    if !binaries.remove(&key) || suite["status"] != "listed" {
      return Err(format!("unexpected binary {key:?}").into());
    }
    for (name, t) in suite["testcases"].as_object().ok_or("no tests")? {
      let filter = &t["filter-match"];
      let state = match (t["ignored"].as_bool(), filter["status"].as_str()) {
        | (Some(false), Some("matches")) => Presence::Selected,
        | (Some(true), Some("mismatch")) if filter["reason"] == "ignored" => Presence::Ignored,
        | _ => Presence::Filtered,
      };
      if t["kind"] != "test" {
        return Err("unsupported case".into());
      }
      insert(&mut next, key, name, state);
    }
  }
  for id in cargo.keys().chain(next.keys()) {
    let c = cargo.get(id).copied().unwrap_or(Presence::Absent);
    let n = next.get(id).copied().unwrap_or(Presence::Absent);
    let diff = inventory_parity(c, n);
    if diff != InventoryComparison::Equal {
      return Err(format!("{diff:?} {id:?}").into());
    }
  }
  if !binaries.is_empty() || list["test-count"] != cargo.len() {
    return Err("incomplete inventory".into());
  }
  Ok(())
}

fn report(record: &Record, text: &str) -> Result<()> {
  let tests = baseline(record)?;
  let mut expected = BTreeSet::new();
  let mut ignored = BTreeSet::new();
  for (id, presence) in tests {
    let name = format!("{}::{}${}", id.package, id.target, id.name);
    if expected.contains(&name) || ignored.contains(&name) {
      return Err("ambiguous report identity".into());
    }
    if presence == Presence::Selected {
      expected.insert(name);
    } else {
      ignored.insert(name);
    }
  }
  let mut started = BTreeSet::new();
  // Nextest can emit several partial suite summaries per binary. Only terminal
  // per-test events establish coverage. Ignored cases may have only a start.
  for line in text.lines() {
    let row = unique::parse(line)?;
    match (field(&row, "type")?, field(&row, "event")?) {
      | ("suite", "started") | ("suite", "ok") if row["event"] == "started" || row["failed"] == 0 => {
        let meta = &row["nextest"];
        if !record
          .binaries
          .iter()
          .any(|b| meta["crate"] == b.package && meta["test_binary"] == b.target && meta["kind"] == b.kinds[0])
        {
          return Err("unknown result suite".into());
        }
      },
      | ("test", "started") => {
        let name = field(&row, "name")?;
        if !(expected.contains(name) || ignored.contains(name)) || !started.insert(name.to_owned()) {
          return Err("unexpected test start".into());
        }
      },
      | ("test", "ignored") if ignored.remove(field(&row, "name")?) => {},
      | ("test", "ok") if started.remove(field(&row, "name")?) && expected.remove(field(&row, "name")?) => {},
      | _ => return Err(format!("invalid result {row}").into()),
    }
  }
  if !expected.is_empty() {
    return Err(format!("{} missing passes", expected.len()).into());
  }
  Ok(())
}

pub(super) fn audit(cargo: &str, path: &str) -> Result<()> {
  report(&serde_json::from_slice(&fs::read(cargo)?)?, &fs::read_to_string(path)?)
}

pub(super) fn compare_files(cargo: &str, nextest: &str) -> Result<()> {
  compare(&serde_json::from_slice(&fs::read(cargo)?)?, &unique::parse(&fs::read_to_string(nextest)?)?)
}

fn write_record(dest: &Path, record: &Record) -> Result<()> {
  if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
    fs::create_dir_all(parent)?;
  }
  serde_json::to_writer(OpenOptions::new().write(true).create_new(true).open(dest)?, record)?;
  Ok(())
}

pub(super) fn live(path: Option<&Path>) -> Result<()> {
  if path.is_some_and(Path::exists) {
    return Err("evidence path already exists".into());
  }
  let record = collect()?;
  let list =
    output(Command::new("cargo").args(["nextest", "list", "--locked", "--workspace", "--message-format", "json"]))?;
  compare(&record, &unique::parse(&list)?)?;
  if let Some(dest) = path {
    if CheckPlan::lane(Obligation::Nextest) != LaneAssignment::Tests {
      return Err("wrong lane".into());
    }
    let text = output(Command::new("cargo").env("NEXTEST_EXPERIMENTAL_LIBTEST_JSON", "1").args([
      "nextest",
      "run",
      "--locked",
      "--workspace",
      "--no-fail-fast",
      "--retries",
      "0",
      "--message-format",
      "libtest-json-plus",
    ]))?;
    report(&record, &text)?;
    write_record(dest, &record)?;
  } else {
    println!("{}", json!(record));
  }
  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;
  use tempfile::tempdir;

  #[test]
  fn write_record_creates_missing_parent_directory() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("mbt-test-lists").join("workspace.json");
    assert!(!dest.parent().unwrap().exists());
    let record = Record {
      job:      "check".into(),
      step:     "cargo test".into(),
      command:  vec!["cargo".into(), "test".into(), "--locked".into(), "--workspace".into()],
      error:    Value::Null,
      binaries: vec![],
    };
    write_record(&dest, &record).unwrap();
    assert!(dest.is_file());
    let parsed: Record = serde_json::from_slice(&fs::read(&dest).unwrap()).unwrap();
    assert_eq!(parsed.job, "check");
    assert_eq!(parsed.step, "cargo test");
    assert!(write_record(&dest, &record).is_err(), "existing destination must be rejected");
  }
}
