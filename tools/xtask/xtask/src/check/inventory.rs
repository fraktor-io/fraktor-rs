// SPDX-License-Identifier: Apache-2.0
mod binary;
use super::unique;
use super::Result;
use binary::Binary;
use check_domain::{
  inventory_parity,
  merge_group_gate::{nextest_shards_complete, JobOutcome},
  CheckPlan, InventoryComparison, LaneAssignment, Obligation, Presence, TestIdentity,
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
#[serde(deny_unknown_fields)]
struct Record {
  job: String,
  step: String,
  command: Vec<String>,
  error: Value,
  binaries: Vec<Binary>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InventoryArtifact {
  revision: String,
  record: Record,
}

fn current_head_revision() -> Result<String> {
  let raw = output(Command::new("git").args(["rev-parse", "--verify", "HEAD^{commit}"]))?;
  let rev = raw.trim();
  if !crate::oid(rev) {
    return Err(format!("invalid checkout revision `{rev}`").into());
  }
  Ok(rev.to_owned())
}

fn validate_revision(actual: &str, expected: &str, label: &str) -> Result<()> {
  if !crate::oid(actual) {
    return Err(format!("invalid {label} revision `{actual}`").into());
  }
  if actual != expected {
    return Err(format!("{label} revision mismatch: got {actual}, expected {expected}").into());
  }
  Ok(())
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

fn read_verified_record(path: &Path, expected_revision: &str) -> Result<(Record, Tests)> {
  if !crate::oid(expected_revision) {
    return Err(format!("invalid checkout revision `{expected_revision}`").into());
  }
  let raw = fs::read_to_string(path)?;
  let value = unique::parse(&raw)?;
  let artifact: InventoryArtifact = serde_json::from_value(value)?;
  validate_revision(&artifact.revision, expected_revision, "inventory record")?;
  let tests = baseline(&artifact.record)?;
  Ok((artifact.record, tests))
}

fn selected_and_ignored_names(tests: Tests) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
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
  Ok((expected, ignored))
}

fn report(record: &Record, text: &str) -> Result<()> {
  let tests = baseline(record)?;
  let (mut expected, mut ignored) = selected_and_ignored_names(tests)?;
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

fn write_json_new<T: Serialize>(dest: &Path, value: &T) -> Result<()> {
  if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
    fs::create_dir_all(parent)?;
  }
  serde_json::to_writer(OpenOptions::new().write(true).create_new(true).open(dest)?, value)?;
  Ok(())
}

fn write_record(dest: &Path, record: &Record) -> Result<()> {
  write_json_new(dest, record)
}

fn write_inventory_artifact(dest: &Path, artifact: &InventoryArtifact) -> Result<()> {
  write_json_new(dest, artifact)
}

fn collect_and_compare() -> Result<Record> {
  let record = collect()?;
  let list =
    output(Command::new("cargo").args(["nextest", "list", "--locked", "--workspace", "--message-format", "json"]))?;
  compare(&record, &unique::parse(&list)?)?;
  Ok(record)
}

pub(super) fn write_live_record(dest: &Path) -> Result<()> {
  if dest.exists() {
    return Err("evidence path already exists".into());
  }
  let revision = current_head_revision()?;
  let record = collect_and_compare()?;
  write_inventory_artifact(dest, &InventoryArtifact { revision, record })
}

fn verify_record_for_revision(path: &Path, expected_revision: &str) -> Result<()> {
  let (_record, tests) = read_verified_record(path, expected_revision)?;
  selected_and_ignored_names(tests)?;
  Ok(())
}

pub(super) fn verify_record(path: &Path) -> Result<()> {
  let expected_revision = current_head_revision()?;
  verify_record_for_revision(path, &expected_revision)
}

pub(super) fn live(path: Option<&Path>) -> Result<()> {
  if path.is_some_and(Path::exists) {
    return Err("evidence path already exists".into());
  }
  let record = collect_and_compare()?;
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
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ShardReport {
  revision: String,
  shard: u32,
  total: u32,
  passed: Vec<String>,
  ignored: Vec<String>,
}

fn parse_partition(part: &str) -> Result<(u32, u32)> {
  let (s, n) = part.split_once('/').ok_or("partition must be <i>/<N>")?;
  let shard: u32 = s.parse()?;
  let total: u32 = n.parse()?;
  if shard == 0 || total == 0 || shard > total {
    return Err(format!("invalid partition {part}").into());
  }
  Ok((shard, total))
}

fn listed_shard_tests(list: &Value) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
  let mut expected = BTreeSet::new();
  let mut ignored = BTreeSet::new();
  for suite in list["rust-suites"].as_object().ok_or("no suites")?.values() {
    let pkg = field(suite, "package-name")?;
    let bin = field(suite, "binary-name")?;
    for (name, t) in suite["testcases"].as_object().ok_or("no tests")? {
      let id = format!("{pkg}::{bin}${name}");
      let filter = &t["filter-match"];
      match (t["ignored"].as_bool(), filter["status"].as_str()) {
        | (Some(false), Some("matches")) => {
          expected.insert(id);
        },
        | (Some(true), Some("mismatch")) if filter["reason"] == "ignored" => {
          ignored.insert(id);
        },
        | _ => {},
      }
    }
  }
  Ok((expected, ignored))
}

/// Builds `cargo nextest run` arguments for one PR workspace shard (#2070).
/// Keeps `--no-fail-fast` so contributors see all failures in one run, and passes
/// `--no-tests=pass` so an empty hash partition emits a valid empty shard receipt
/// instead of failing `check-tests`.
fn pr_shard_nextest_args(shard: u32, total: u32) -> Vec<String> {
  vec![
    "nextest".into(),
    "run".into(),
    "--locked".into(),
    "--workspace".into(),
    "--no-fail-fast".into(),
    "--retries".into(),
    "0".into(),
    "--no-tests=pass".into(),
    "--partition".into(),
    format!("hash:{shard}/{total}"),
    "--message-format".into(),
    "libtest-json-plus".into(),
  ]
}

fn verify_shard_output(
  revision: String,
  shard: u32,
  total: u32,
  mut expected: BTreeSet<String>,
  ignored_listed: &BTreeSet<String>,
  text: &str,
) -> Result<ShardReport> {
  let mut started = BTreeSet::new();
  let mut passed = BTreeSet::new();
  let mut ignored = BTreeSet::new();
  for line in text.lines() {
    let row = unique::parse(line)?;
    match (field(&row, "type")?, field(&row, "event")?) {
      | ("suite", "started") | ("suite", "ok") if row["event"] == "started" || row["failed"] == 0 => {},
      | ("test", "started") => {
        let name = field(&row, "name")?;
        if !(expected.contains(name) || ignored_listed.contains(name)) || !started.insert(name.to_owned()) {
          return Err(format!("unexpected test start {name}").into());
        }
      },
      | ("test", "ignored") => {
        let name = field(&row, "name")?;
        ignored.insert(name.to_owned());
      },
      | ("test", "ok") => {
        let name = field(&row, "name")?;
        if !started.remove(name) || !expected.remove(name) {
          return Err(format!("unexpected test pass {name}").into());
        }
        passed.insert(name.to_owned());
      },
      | _ => return Err(format!("invalid shard result {row}").into()),
    }
  }
  if !expected.is_empty() {
    return Err(format!("shard {shard}/{total}: {} missing passes", expected.len()).into());
  }
  Ok(ShardReport {
    revision,
    shard,
    total,
    passed: passed.into_iter().collect(),
    ignored: ignored.into_iter().collect(),
  })
}

/// Runs one nextest hash partition on the workspace (`--no-fail-fast`), verifies every test
/// listed in that partition passed, and writes a compact `ShardReport` JSON (#2070).
pub(super) fn run_shard(part: &str, report_path: &Path) -> Result<()> {
  if report_path.exists() {
    return Err("shard report path already exists".into());
  }
  let (shard, total) = parse_partition(part)?;
  let revision = current_head_revision()?;
  let partition_arg = format!("hash:{shard}/{total}");
  let list_text = output(Command::new("cargo").args([
    "nextest",
    "list",
    "--locked",
    "--workspace",
    "--partition",
    &partition_arg,
    "--message-format",
    "json",
  ]))?;
  let (expected, ignored_listed) = listed_shard_tests(&unique::parse(&list_text)?)?;
  let run_args = pr_shard_nextest_args(shard, total);
  let text = output(Command::new("cargo").env("NEXTEST_EXPERIMENTAL_LIBTEST_JSON", "1").args(&run_args))?;
  let receipt = verify_shard_output(revision, shard, total, expected, &ignored_listed, &text)?;
  write_json_new(report_path, &receipt)
}

/// Verifies that all workspace nextest shards succeeded and their merged passed tests cover
/// every selected test in the Cargo workspace inventory, then writes the MBT selection record
/// (#2070, #2146). When `inventory_path` is provided, reuses the verified inventory record from
/// shard 1 instead of rebuilding the workspace, after binding both the inventory and shard
/// reports to the current checkout revision.
pub(super) fn merge_shards(dest: &Path, shard_paths: &[&Path], inventory_path: Option<&Path>) -> Result<()> {
  let expected_revision = current_head_revision()?;
  merge_shards_for_revision(dest, shard_paths, inventory_path, &expected_revision)
}

fn merge_shards_for_revision(
  dest: &Path,
  shard_paths: &[&Path],
  inventory_path: Option<&Path>,
  expected_revision: &str,
) -> Result<()> {
  if dest.exists() {
    return Err("evidence path already exists".into());
  }
  if CheckPlan::lane(Obligation::Nextest) != LaneAssignment::Tests {
    return Err("wrong lane".into());
  }
  if shard_paths.len() != 2 {
    return Err("expected exactly 2 shard reports".into());
  }
  if !crate::oid(expected_revision) {
    return Err(format!("invalid checkout revision `{expected_revision}`").into());
  }
  let (record, tests) = match inventory_path {
    | Some(path) => read_verified_record(path, expected_revision)?,
    | None => {
      let record = collect_and_compare()?;
      let tests = baseline(&record)?;
      (record, tests)
    },
  };
  let (mut expected, _ignored) = selected_and_ignored_names(tests)?;
  let mut seen_shards = BTreeSet::new();
  for path in shard_paths {
    let raw = fs::read_to_string(path)?;
    let report: ShardReport = serde_json::from_value(unique::parse(&raw)?)?;
    validate_revision(&report.revision, expected_revision, "shard report")?;
    if report.total != 2 || report.shard == 0 || report.shard > 2 || !seen_shards.insert(report.shard) {
      return Err(format!("invalid or duplicate shard report {}", path.display()).into());
    }
    for name in report.passed {
      if !expected.remove(&name) {
        return Err(format!("unexpected or duplicate passed test {name}").into());
      }
    }
  }
  let s1 = if seen_shards.contains(&1) { JobOutcome::Success } else { JobOutcome::Skipped };
  let s2 = if seen_shards.contains(&2) { JobOutcome::Success } else { JobOutcome::Skipped };
  let all_accounted = expected.is_empty();
  if !nextest_shards_complete(s1, s2, all_accounted) {
    return Err(format!("incomplete shard merge: {} missing passes", expected.len()).into());
  }
  write_record(dest, &record)?;
  Ok(())
}

/// Builds `cargo nextest run` arguments for one `merge_group` Stage 2 shard (#2070).
/// Always passes `--workspace` to preserve full workspace feature unification, scopes
/// test execution via nextest `-E` package filtersets when `scope_mode == "selected"`,
/// and passes `--no-tests=pass` so empty hash partitions on small scopes do not fail.
fn merge_group_nextest_args(shard: u32, total: u32, scope_mode: &str, packages: &str) -> Vec<String> {
  let mut args = vec![
    "nextest".into(),
    "run".into(),
    "--locked".into(),
    "--workspace".into(),
    "--fail-fast".into(),
    "--retries".into(),
    "0".into(),
    "--no-tests=pass".into(),
    "--partition".into(),
    format!("hash:{shard}/{total}"),
  ];
  let pkgs: Vec<&str> = packages.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
  if scope_mode == "selected" && !pkgs.is_empty() {
    let filter = pkgs.into_iter().map(|pkg| format!("package({pkg})")).collect::<Vec<_>>().join(" | ");
    args.push("-E".into());
    args.push(filter);
  }
  args
}

/// Whether `merge_group` Stage 2 shard 1 must also run the feature-gated `fraktor-actor`
/// test suites (`tokio` `port_contract` and `tracing` logger tests) (#2070).
fn merge_group_needs_feature_tests(shard: u32, scope_mode: &str, packages: &str) -> bool {
  if shard != 1 {
    return false;
  }
  let pkgs: Vec<&str> = packages.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
  scope_mode != "selected" || pkgs.is_empty() || pkgs.contains(&"fraktor-actor")
}

/// Runs one fail-fast nextest shard for `merge_group` Stage 2, preserving workspace feature
/// unification (`--workspace` + `-E`), allowing empty partitions (`--no-tests=pass`), and
/// running the feature-gated `fraktor-actor` tests on shard 1 when affected (#2070).
pub(super) fn run_merge_group_shard(part: &str, scope_mode: &str, packages: &str) -> Result<()> {
  let (shard, total) = parse_partition(part)?;
  let nextest_args = merge_group_nextest_args(shard, total, scope_mode, packages);
  let status = Command::new("cargo").args(&nextest_args).status()?;
  if !status.success() {
    return Err(format!("merge-group shard {shard}/{total} exited {status}").into());
  }
  if merge_group_needs_feature_tests(shard, scope_mode, packages) {
    for extra in [
      &["test", "--locked", "-p", "fraktor-actor", "--features", "tokio", "--test", "port_contract"][..],
      &[
        "test",
        "--locked",
        "-p",
        "fraktor-actor",
        "-p",
        "fraktor-actor-adaptor-std",
        "--features",
        "tracing",
        "--lib",
        "--test",
        "slf4j_logger_spec",
        "--test",
        "tracing_logger_callsite_limit_test",
        "--test",
        "tracing_logger_marker_replay_test",
        "--test",
        "tracing_logger_message_mbt_test",
        "--test",
        "tracing_logger_test",
      ][..],
    ] {
      let extra_status = Command::new("cargo").args(extra).status()?;
      if !extra_status.success() {
        return Err(format!("merge-group feature test {:?} exited {extra_status}", extra).into());
      }
    }
  }
  Ok(())
}
#[cfg(test)]
mod tests {
  use super::*;
  use tempfile::tempdir;

  const REV_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const REV_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

  #[test]
  fn write_record_creates_missing_parent_directory() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("mbt-test-lists").join("workspace.json");
    assert!(!dest.parent().unwrap().exists());
    let record = Record {
      job: "check".into(),
      step: "cargo test".into(),
      command: vec!["cargo".into(), "test".into(), "--locked".into(), "--workspace".into()],
      error: Value::Null,
      binaries: vec![],
    };
    write_record(&dest, &record).unwrap();
    assert!(dest.is_file());
    let parsed: Record = serde_json::from_slice(&fs::read(&dest).unwrap()).unwrap();
    assert_eq!(parsed.job, "check");
    assert_eq!(parsed.step, "cargo test");
    assert!(write_record(&dest, &record).is_err(), "existing destination must be rejected");
  }

  #[test]
  fn selected_scope_uses_workspace_with_filterset_and_no_tests_pass() {
    let args = merge_group_nextest_args(2, 2, "selected", "fraktor-actor-kernel,fraktor-actor");
    assert!(args.contains(&"--workspace".to_string()));
    assert!(!args.contains(&"-p".to_string()));
    assert!(args.contains(&"--no-tests=pass".to_string()));
    assert!(args.contains(&"--fail-fast".to_string()));
    assert!(args.contains(&"hash:2/2".to_string()));
    let filter_pos = args.iter().position(|a| a == "-E").expect("expected -E filterset");
    assert_eq!(args[filter_pos + 1], "package(fraktor-actor-kernel) | package(fraktor-actor)");
  }

  #[test]
  fn full_scope_omits_filterset_and_keeps_no_tests_pass() {
    let args = merge_group_nextest_args(1, 2, "full", "");
    assert!(args.contains(&"--workspace".to_string()));
    assert!(args.contains(&"--no-tests=pass".to_string()));
    assert!(!args.contains(&"-E".to_string()));
  }

  #[test]
  fn pr_shard_nextest_args_allows_empty_partitions_and_keeps_no_fail_fast() {
    let args = pr_shard_nextest_args(2, 2);
    assert!(args.contains(&"--workspace".to_string()));
    assert!(args.contains(&"--no-fail-fast".to_string()));
    assert!(args.contains(&"--no-tests=pass".to_string()));
    assert!(args.contains(&"hash:2/2".to_string()));
    assert!(args.contains(&"libtest-json-plus".to_string()));
  }

  #[test]
  fn empty_pr_shard_produces_valid_empty_receipt() {
    let empty_list = json!({
      "rust-suites": {
        "demo::lib": {
          "package-name": "demo",
          "binary-name": "demo",
          "testcases": {}
        }
      }
    });
    let (expected, ignored_listed) = listed_shard_tests(&empty_list).unwrap();
    assert!(expected.is_empty());
    assert!(ignored_listed.is_empty());
    let report = verify_shard_output(REV_A.into(), 2, 2, expected, &ignored_listed, "").unwrap();
    assert_eq!(report.revision, REV_A);
    assert_eq!(report.shard, 2);
    assert_eq!(report.total, 2);
    assert!(report.passed.is_empty());
    assert!(report.ignored.is_empty());
    assert!(nextest_shards_complete(JobOutcome::Success, JobOutcome::Success, true));
  }

  #[test]
  fn feature_tests_run_only_on_shard_one_when_full_or_fraktor_actor_affected() {
    assert!(merge_group_needs_feature_tests(1, "full", ""));
    assert!(merge_group_needs_feature_tests(1, "selected", "fraktor-actor-kernel,fraktor-actor"));
    assert!(!merge_group_needs_feature_tests(1, "selected", "fraktor-config-domain"));
    assert!(!merge_group_needs_feature_tests(2, "full", ""));
    assert!(!merge_group_needs_feature_tests(2, "selected", "fraktor-actor"));
  }

  fn sample_record() -> Record {
    Record {
      job: "check".into(),
      step: "cargo test".into(),
      command: vec!["cargo".into(), "test".into(), "--locked".into(), "--workspace".into()],
      error: Value::Null,
      binaries: vec![Binary {
        package: "demo".into(),
        manifest: "crates/demo/Cargo.toml".into(),
        target: "demo".into(),
        kinds: ["lib".into()],
        listed: true,
        mode: "normal".into(),
        compiled: vec!["t1".into(), "t2".into(), "t3".into(), "ign".into()],
        ignored: vec!["ign".into()],
        selected: vec!["t1".into(), "t2".into(), "t3".into()],
      }],
    }
  }

  fn sample_artifact(revision: &str) -> InventoryArtifact {
    InventoryArtifact { revision: revision.into(), record: sample_record() }
  }

  fn write_shard(path: &Path, revision: &str, shard: u32, total: u32, passed: &[&str], ignored: &[&str]) {
    let report = ShardReport {
      revision: revision.into(),
      shard,
      total,
      passed: passed.iter().map(|s| (*s).to_owned()).collect(),
      ignored: ignored.iter().map(|s| (*s).to_owned()).collect(),
    };
    fs::write(path, serde_json::to_vec(&report).unwrap()).unwrap();
  }

  fn mutate_artifact(valid: &InventoryArtifact, patch: impl FnOnce(&mut Value)) -> Value {
    let mut v = serde_json::to_value(valid).unwrap();
    patch(&mut v);
    v
  }

  #[test]
  fn verify_record_accepts_valid_record_and_rejects_invalid_variants() {
    let dir = tempdir().unwrap();
    let valid_path = dir.path().join("valid.json");
    let valid = sample_artifact(REV_A);
    write_inventory_artifact(&valid_path, &valid).unwrap();
    verify_record_for_revision(&valid_path, REV_A).unwrap();

    assert!(verify_record_for_revision(&dir.path().join("missing.json"), REV_A).is_err());

    let dup_key = dir.path().join("dup_key.json");
    let raw = fs::read_to_string(&valid_path).unwrap();
    fs::write(&dup_key, raw.replacen("\"job\":\"check\"", "\"job\":\"check\",\"job\":\"check\"", 1)).unwrap();
    assert!(verify_record_for_revision(&dup_key, REV_A).unwrap_err().to_string().contains("duplicate key"));

    let unknown_field = dir.path().join("unknown_field.json");
    let with_extra = mutate_artifact(&valid, |v| v["record"]["extra"] = json!(true));
    fs::write(&unknown_field, with_extra.to_string()).unwrap();
    assert!(verify_record_for_revision(&unknown_field, REV_A).unwrap_err().to_string().contains("unknown field"));

    let ambiguous = {
      let mut a = sample_artifact(REV_A);
      a.record.binaries.push(Binary {
        package: "demo".into(),
        manifest: "crates/demo/Cargo.toml".into(),
        target: "demo".into(),
        kinds: ["bin".into()],
        listed: true,
        mode: "normal".into(),
        compiled: vec!["t1".into()],
        ignored: vec![],
        selected: vec!["t1".into()],
      });
      serde_json::to_value(&a).unwrap()
    };
    let cases = [
      ("bad_job", mutate_artifact(&valid, |v| v["record"]["job"] = json!("other")), "wrong Cargo evidence"),
      ("bad_step", mutate_artifact(&valid, |v| v["record"]["step"] = json!("other")), "wrong Cargo evidence"),
      (
        "bad_cmd",
        mutate_artifact(&valid, |v| v["record"]["command"] = json!(["cargo", "test"])),
        "wrong Cargo evidence",
      ),
      ("non_null_err", mutate_artifact(&valid, |v| v["record"]["error"] = json!("failed")), "wrong Cargo evidence"),
      ("empty_binaries", mutate_artifact(&valid, |v| v["record"]["binaries"] = json!([])), "empty selection"),
      (
        "only_ignored",
        mutate_artifact(&valid, |v| {
          v["record"]["binaries"][0]["compiled"] = json!(["ign"]);
          v["record"]["binaries"][0]["selected"] = json!([]);
        }),
        "empty selection",
      ),
      ("ambiguous_identity", ambiguous, "ambiguous report identity"),
    ];
    for (name, val, expected_err) in cases {
      let p = dir.path().join(format!("{name}.json"));
      fs::write(&p, val.to_string()).unwrap();
      let err = verify_record_for_revision(&p, REV_A).unwrap_err().to_string();
      assert!(err.contains(expected_err), "{name}: expected `{expected_err}`, got `{err}`");
    }
  }

  #[test]
  fn verify_record_rejects_mismatched_missing_and_empty_revisions() {
    let dir = tempdir().unwrap();
    let valid = sample_artifact(REV_A);
    let pinned = dir.path().join("pinned.json");
    write_inventory_artifact(&pinned, &valid).unwrap();

    let mismatch = verify_record_for_revision(&pinned, REV_B).unwrap_err().to_string();
    assert!(mismatch.contains("inventory record revision mismatch"), "got: {mismatch}");

    let missing_rev = mutate_artifact(&valid, |v| {
      v.as_object_mut().unwrap().remove("revision");
    });
    let empty_rev = mutate_artifact(&valid, |v| v["revision"] = json!(""));
    let zero_rev = mutate_artifact(&valid, |v| v["revision"] = json!("0".repeat(40)));
    let legacy_plain_record = serde_json::to_value(sample_record()).unwrap();
    for (name, val, expected_err) in [
      ("missing_rev", missing_rev, "missing field `revision`"),
      ("empty_rev", empty_rev, "invalid inventory record revision"),
      ("zero_rev", zero_rev, "invalid inventory record revision"),
      ("legacy_plain_record", legacy_plain_record, "unknown field"),
    ] {
      let p = dir.path().join(format!("{name}.json"));
      fs::write(&p, val.to_string()).unwrap();
      let err = verify_record_for_revision(&p, REV_A).unwrap_err().to_string();
      assert!(err.contains(expected_err), "{name}: expected `{expected_err}`, got `{err}`");
    }
  }

  #[test]
  fn merge_shards_with_inventory_round_trips_and_fails_closed() {
    let dir = tempdir().unwrap();
    let inv = dir.path().join("cargo-inventory.json");
    write_inventory_artifact(&inv, &sample_artifact(REV_A)).unwrap();

    let s1 = dir.path().join("shard-1.json");
    let s2 = dir.path().join("shard-2.json");
    write_shard(&s1, REV_A, 1, 2, &["demo::demo$t1", "demo::demo$t2"], &["demo::demo$ign"]);
    write_shard(&s2, REV_A, 2, 2, &["demo::demo$t3"], &[]);

    let dest = dir.path().join("workspace.json");
    merge_shards_for_revision(&dest, &[&s1, &s2], Some(&inv), REV_A).unwrap();
    assert_eq!(
      serde_json::from_slice::<Value>(&fs::read(&dest).unwrap()).unwrap(),
      serde_json::to_value(sample_record()).unwrap(),
    );

    let err = merge_shards_for_revision(&dest, &[&s1, &s2], Some(&inv), REV_A).unwrap_err().to_string();
    assert!(err.contains("evidence path already exists"), "got: {err}");
    assert!(merge_shards_for_revision(
      &dir.path().join("missing-inv.json"),
      &[&s1, &s2],
      Some(&dir.path().join("nope.json")),
      REV_A,
    )
    .is_err());

    let incomplete = dir.path().join("incomplete-s2.json");
    write_shard(&incomplete, REV_A, 2, 2, &[], &[]);
    let bad_total = dir.path().join("bad-total.json");
    write_shard(&bad_total, REV_A, 2, 3, &["demo::demo$t3"], &[]);
    let overlap = dir.path().join("overlap-s2.json");
    write_shard(&overlap, REV_A, 2, 2, &["demo::demo$t2", "demo::demo$t3"], &[]);
    let extra = dir.path().join("extra-s2.json");
    write_shard(&extra, REV_A, 2, 2, &["demo::demo$t3", "demo::demo$ghost"], &[]);
    let ignored_pass = dir.path().join("ignored-pass.json");
    write_shard(&ignored_pass, REV_A, 2, 2, &["demo::demo$t3", "demo::demo$ign"], &[]);

    for (idx, (second, expected_err)) in [
      (&incomplete, "incomplete shard merge: 1 missing passes"),
      (&s1, "invalid or duplicate shard report"),
      (&bad_total, "invalid or duplicate shard report"),
      (&overlap, "unexpected or duplicate passed test demo::demo$t2"),
      (&extra, "unexpected or duplicate passed test demo::demo$ghost"),
      (&ignored_pass, "unexpected or duplicate passed test demo::demo$ign"),
    ]
    .into_iter()
    .enumerate()
    {
      let out = dir.path().join(format!("out-{idx}.json"));
      let err = merge_shards_for_revision(&out, &[&s1, second], Some(&inv), REV_A).unwrap_err().to_string();
      assert!(err.contains(expected_err), "case {idx}: expected `{expected_err}`, got `{err}`");
      assert!(!out.exists(), "case {idx}: failed merge must not write destination");
    }
  }

  #[test]
  fn merge_shards_rejects_mismatched_missing_and_empty_revisions() {
    let dir = tempdir().unwrap();
    let inv = dir.path().join("cargo-inventory.json");
    write_inventory_artifact(&inv, &sample_artifact(REV_A)).unwrap();
    let s1 = dir.path().join("shard-1.json");
    let s2 = dir.path().join("shard-2.json");
    write_shard(&s1, REV_A, 1, 2, &["demo::demo$t1", "demo::demo$t2"], &["demo::demo$ign"]);
    write_shard(&s2, REV_A, 2, 2, &["demo::demo$t3"], &[]);

    let stale_out = dir.path().join("stale-out.json");
    let err = merge_shards_for_revision(&stale_out, &[&s1, &s2], Some(&inv), REV_B).unwrap_err().to_string();
    assert!(err.contains("inventory record revision mismatch"), "got: {err}");
    assert!(!stale_out.exists());

    let missing_inv = dir.path().join("missing-rev-inv.json");
    let mut no_rev = serde_json::to_value(sample_artifact(REV_A)).unwrap();
    no_rev.as_object_mut().unwrap().remove("revision");
    fs::write(&missing_inv, no_rev.to_string()).unwrap();

    let empty_inv = dir.path().join("empty-rev-inv.json");
    write_inventory_artifact(&empty_inv, &sample_artifact("")).unwrap();

    let stale_s2 = dir.path().join("stale-s2.json");
    write_shard(&stale_s2, REV_B, 2, 2, &["demo::demo$t3"], &[]);
    let empty_s2 = dir.path().join("empty-s2.json");
    write_shard(&empty_s2, "", 2, 2, &["demo::demo$t3"], &[]);
    let missing_s2 = dir.path().join("missing-s2.json");
    fs::write(&missing_s2, json!({"shard": 2, "total": 2, "passed": ["demo::demo$t3"], "ignored": []}).to_string())
      .unwrap();

    for (name, inv_path, second, expected_err) in [
      ("missing_inv_rev", &missing_inv, &s2, "missing field `revision`"),
      ("empty_inv_rev", &empty_inv, &s2, "invalid inventory record revision"),
      ("stale_shard", &inv, &stale_s2, "shard report revision mismatch"),
      ("empty_shard_rev", &inv, &empty_s2, "invalid shard report revision"),
      ("missing_shard_rev", &inv, &missing_s2, "missing field `revision`"),
    ] {
      let out = dir.path().join(format!("{name}.json"));
      let err = merge_shards_for_revision(&out, &[&s1, second], Some(inv_path), REV_A).unwrap_err().to_string();
      assert!(err.contains(expected_err), "{name}: expected `{expected_err}`, got `{err}`");
      assert!(!out.exists(), "{name}: failed merge must not write destination");
    }
  }
}
