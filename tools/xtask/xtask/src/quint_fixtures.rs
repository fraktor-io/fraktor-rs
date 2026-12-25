// SPDX-License-Identifier: Apache-2.0
//! xtask quint-fixtures [--check|--inspect] [--shard=K/N] [NAME ...]
mod registry;
mod simulation;

#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::{
  collections::BTreeMap,
  error::Error,
  fs,
  io::Write,
  path::{Path, PathBuf},
  process::{Command, ExitCode},
  time::Instant,
};

use quint_fixtures_domain::{self as domain, StateSource};
use serde::Deserialize;
use serde_json::{json, Value};
use tempfile::{tempdir, NamedTempFile, TempDir};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const GENERATOR: &str = "tools/xtask/xtask/src/quint_fixtures.rs";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
  spec:       String,
  out:        String,
  fields:     Vec<String>,
  projection: Projection,
  runs:       Vec<String>,
  #[serde(default)]
  mutants:    Vec<Mutant>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Projection {
  bigint:   Bigint,
  keys:     Option<Vec<String>>,
  prefixes: Option<Vec<String>>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Bigint {
  Integer,
  Raw,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mutant {
  name:     String,
  runs:     Vec<String>,
  edits:    Vec<Edit>,
  #[serde(default, deserialize_with = "deserialize_violates")]
  violates: Option<Value>,
}

fn deserialize_violates<'de, D>(deserializer: D) -> std::result::Result<Option<Value>, D::Error>
where
  D: serde::Deserializer<'de>, {
  let value = Value::deserialize(deserializer)?;
  if value.is_null() {
    return Err(serde::de::Error::custom("violates must be [term, action], got null"));
  }
  Ok(Some(value))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
  before: String,
  after:  String,
}

enum Generator {
  Tests { fields: Vec<String>, projection: Projection, runs: Vec<(String, Vec<String>)> },
  Simulation(simulation::Simulation),
}

struct Output {
  path:                    String,
  source:                  String,
  generator:               Generator,
  carries_fixed:           bool,
  carries_counterexamples: bool,
}

struct ViolationCheck {
  mutant: String,
  term:   String,
  action: String,
  source: String,
}

struct Plan {
  spec:       String,
  source:     String,
  outputs:    Vec<Output>,
  violations: Vec<ViolationCheck>,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
  Write,
  Check,
  Inspect,
}

fn select(args: &[String], plans: &BTreeMap<String, Plan>) -> Result<(Mode, usize, Vec<String>)> {
  let mut mode = Mode::Write;
  let mut shard = None;
  let mut names = Vec::new();
  for arg in args {
    match arg.as_str() {
      | "--inspect" if mode == Mode::Write => mode = Mode::Inspect,
      | "--check" if mode == Mode::Write => mode = Mode::Check,
      | flag if flag.starts_with("--shard=") && shard.is_none() => {
        let (k, n) = flag[8..].split_once('/').ok_or("expected --shard=K/N")?;
        let parse = |s: &str| s.parse::<usize>().ok().filter(|x| *x > 0 && x.to_string() == s);
        match (parse(k), parse(n)) {
          | (Some(k), Some(n)) if k <= n => shard = Some((k - 1, n)),
          | _ => return Err(format!("{flag} must be --shard=K/N with 1 <= K <= N").into()),
        }
      },
      | name if plans.contains_key(name) && !names.contains(arg) => names.push(arg.clone()),
      | _ => return Err(format!("unknown or repeated fixture or option: {arg}").into()),
    }
  }
  if names.is_empty() {
    names.extend(plans.keys().cloned());
  }
  let requested = names.len();
  if let Some((owner, count)) = shard {
    names =
      names.into_iter().enumerate().filter(|(i, _)| domain::shard(*i, count) == Some(owner)).map(|(_, n)| n).collect();
  }
  Ok((mode, requested, names))
}

fn decode_bigint(value: &mut Value) -> Result<()> {
  match value {
    | Value::Object(map) if map.contains_key("#bigint") => {
      let digits = map["#bigint"].as_str().filter(|_| map.len() == 1).ok_or("malformed ITF bigint")?;
      *value = if let Ok(n) = digits.parse::<i64>() {
        json!(n)
      } else {
        json!(digits.parse::<u64>().map_err(|_| format!("bigint {digits} does not fit in 64 bits"))?)
      };
    },
    | Value::Object(map) => {
      for v in map.values_mut() {
        decode_bigint(v)?;
      }
    },
    | Value::Array(items) => {
      for v in items {
        decode_bigint(v)?;
      }
    },
    | _ => {},
  }
  Ok(())
}

impl Projection {
  fn project(&self, mut value: Value) -> Result<Value> {
    if self.keys.is_some() || self.prefixes.is_some() {
      let map = value.as_object_mut().ok_or("projection needs a record")?;
      for key in self.keys.iter().flatten() {
        if !map.contains_key(key) {
          return Err(format!("missing projection key {key}").into());
        }
      }
      for prefix in self.prefixes.iter().flatten() {
        if !map.keys().any(|k| k.starts_with(prefix)) {
          return Err(format!("missing prefix {prefix}").into());
        }
      }
      map.retain(|k, _| {
        domain::include_key(
          true,
          self.keys.as_ref().is_some_and(|keys| keys.contains(k)),
          self.prefixes.iter().flatten().any(|prefix| k.starts_with(prefix)),
        )
      });
    }
    if matches!(self.bigint, Bigint::Integer) {
      decode_bigint(&mut value)?;
    }
    Ok(value)
  }
}

fn ascii_json(value: &Value) -> Result<String> {
  use std::fmt::Write;
  let mut out = String::new();
  for c in value.to_string().chars() {
    if (' '..='~').contains(&c) {
      out.push(c);
    } else {
      for unit in c.encode_utf16(&mut [0; 2]) {
        write!(out, "\\u{unit:04x}")?;
      }
    }
  }
  Ok(out)
}

fn rows(fields: &[String], projection: &Projection, run: &str, steps: &[String], states: &[Value]) -> Result<String> {
  if !domain::aligned(steps.len(), states.len()) {
    return Err(format!("{run}: {} actions but {} states", steps.len(), states.len()).into());
  }
  let mut rows = Vec::new();
  let mut previous = None;
  for (i, (step, state)) in steps.iter().zip(states).enumerate() {
    let missing = fields.iter().find(|k| state.get(k).is_none());
    let source = domain::state_source(missing.is_none(), previous.is_some());
    let state = match (source, previous, missing) {
      | (StateSource::Current, _, None) => state,
      | (StateSource::Previous, Some(prior), Some(_)) => prior,
      | (StateSource::Missing, None, Some(field)) => {
        return Err(format!("{run} step {i} {step}: missing {field}").into())
      },
      | _ => return Err(format!("{run} step {i} {step}: inconsistent state source").into()),
    };
    previous = Some(state);
    let mut row = format!("{{\"action\":{}", ascii_json(&json!(step))?);
    for field in fields {
      let value = projection.project(state[field].clone()).map_err(|e| format!("{run} step {i} {field}: {e}"))?;
      row.push_str(&format!(",\"{field}\":{}", ascii_json(&value)?));
    }
    row.push('}');
    rows.push(row);
  }
  Ok(format!("\"{run}\":[{}]", rows.join(",")))
}

fn link_qnt_tree(src_root: &Path, dst_root: &Path, skip: &Path) -> Result<()> {
  for entry in fs::read_dir(src_root)? {
    let entry = entry?;
    let name = entry.file_name();
    if name.to_string_lossy().starts_with('.') {
      continue;
    }
    let file_type = entry.file_type()?;
    let src = entry.path();
    if file_type.is_symlink() {
      return Err(format!("unexpected symlink in specs tree: {}", src.display()).into());
    }
    let dst = dst_root.join(&name);
    if file_type.is_dir() {
      fs::create_dir_all(&dst)?;
      link_qnt_tree(&src, &dst, skip)?;
    } else if file_type.is_file() && src.extension().is_some_and(|e| e == "qnt") && dst != skip {
      #[cfg(unix)]
      symlink(fs::canonicalize(&src)?, &dst)?;
      #[cfg(not(unix))]
      {
        fs::copy(&src, &dst)?;
      }
    }
  }
  Ok(())
}

fn link_qnt_siblings(parent: &Path, dst_root: &Path, skip: &Path) -> Result<()> {
  for entry in fs::read_dir(parent)? {
    let entry = entry?;
    let name = entry.file_name();
    if name.to_string_lossy().starts_with('.') {
      continue;
    }
    let src = entry.path();
    if src.extension().is_none_or(|e| e != "qnt") {
      continue;
    }
    let file_type = entry.file_type()?;
    if file_type.is_symlink() {
      return Err(format!("unexpected symlink in specs tree: {}", src.display()).into());
    }
    let dst = dst_root.join(&name);
    if file_type.is_file() && dst != skip {
      #[cfg(unix)]
      symlink(fs::canonicalize(&src)?, &dst)?;
      #[cfg(not(unix))]
      {
        fs::copy(&src, &dst)?;
      }
    }
  }
  Ok(())
}

fn spec_copy(spec_path: &str, source: &str) -> Result<(TempDir, PathBuf)> {
  let dir = tempdir()?;
  let spec_p = Path::new(spec_path);
  let normalized = spec_path.replace('\\', "/");
  let (specs_root, rel_in_specs, recursive) = if let Some((prefix, rel)) = normalized.rsplit_once("/specs/") {
    (PathBuf::from(prefix).join("specs"), PathBuf::from(rel), true)
  } else if let Some(rel) = normalized.strip_prefix("specs/") {
    (PathBuf::from("specs"), PathBuf::from(rel), true)
  } else {
    let parent = spec_p.parent().unwrap_or(Path::new(""));
    let parent = if parent.as_os_str().is_empty() { Path::new(".") } else { parent };
    let file = spec_p.file_name().ok_or("missing spec")?;
    (parent.to_path_buf(), PathBuf::from(file), false)
  };
  let spec = dir.path().join(&rel_in_specs);
  if let Some(parent) = spec.parent() {
    fs::create_dir_all(parent)?;
  }
  fs::write(&spec, source)?;
  if recursive {
    link_qnt_tree(&specs_root, dir.path(), &spec)?;
  } else {
    link_qnt_siblings(&specs_root, dir.path(), &spec)?;
  }
  Ok((dir, spec))
}

fn generate(spec_path: &str, output: &Output) -> Result<String> {
  let (fields, projection, runs) = match &output.generator {
    | Generator::Tests { fields, projection, runs } => (fields, projection, runs),
    | Generator::Simulation(simulation) => return simulation.generate(spec_path),
  };
  let (dir, spec) = spec_copy(spec_path, &output.source)?;
  let names = runs.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>();
  let child = Command::new("node_modules/.bin/quint")
    .args(["test", "--seed=0x739"])
    .arg(format!("--out-itf={}/{{test}}.itf.json", dir.path().display()))
    .arg(format!("--match=^({})$", names.join("|")))
    .arg(spec)
    .output()?;
  if !child.status.success() {
    return Err(
      format!(
        "{}: quint test {}: {}{}",
        output.path,
        child.status,
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
      )
      .into(),
    );
  }
  let mut lines = Vec::new();
  for (run, actions) in runs {
    let bytes = fs::read(dir.path().join(format!("{run}.itf.json"))).map_err(|e| format!("{run}: {e}"))?;
    let itf: Value = serde_json::from_slice(&bytes)?;
    let states = itf["states"].as_array().ok_or("ITF without states")?;
    lines.push(rows(fields, projection, run, actions, states)?);
  }
  Ok(format!("{{\n{}\n}}\n", lines.join(",\n")))
}

fn trace_action(states: &[Value]) -> Result<&str> {
  let last = states.last().ok_or("violation trace has no states")?;
  last.get("mbt::actionTaken").and_then(Value::as_str).ok_or_else(|| "violation trace has no mbt::actionTaken".into())
}

fn failing_trace(spec_path: &str, source: &str, invariant: &str) -> Result<Option<Vec<Value>>> {
  let (dir, spec) = spec_copy(spec_path, source)?;
  let itf = dir.path().join("violation.itf.json");
  let invariant_arg = format!("--invariant={invariant}");
  let itf_arg = format!("--out-itf={}", itf.display());
  let output = Command::new("node_modules/.bin/quint")
    .args([
      "run",
      invariant_arg.as_str(),
      "--max-steps=20",
      "--max-samples=10000",
      "--seed=0x739",
      "--mbt",
      itf_arg.as_str(),
    ])
    .arg(&spec)
    .env_remove("FORCE_COLOR")
    .env("NO_COLOR", "1")
    .output()?;
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  let text = format!("{stdout}{stderr}");
  if text.contains("[violation]") {
    let bytes = fs::read(&itf).map_err(|e| format!("{spec_path}: {e}"))?;
    let value: Value = serde_json::from_slice(&bytes)?;
    let states = value["states"].as_array().ok_or_else(|| format!("{spec_path}: ITF without states"))?.clone();
    return Ok(Some(states));
  }
  if output.status.success() && text.contains("[ok]") {
    return Ok(None);
  }
  Err(format!("quint run --invariant={invariant} on {spec_path} gave no result:\n{text}").into())
}

fn trace_outcome(action: Option<&str>) -> String {
  match action {
    | Some(action) => format!("fails after {action}"),
    | None => "holds".to_owned(),
  }
}

fn violation_errors(plan: &Plan) -> Result<Vec<String>> {
  if plan.violations.is_empty() {
    return Ok(Vec::new());
  }
  let spec = &plan.spec;
  let baseline = failing_trace(spec, &plan.source, "invariant")?;
  let baseline_action = baseline.as_deref().map(trace_action).transpose().map_err(|e| format!("{spec}: {e}"))?;
  let mut errors = Vec::new();
  if !domain::violation_baseline_holds(baseline.is_some()) {
    errors.push(format!("{}: invariant must hold, but fails after {}", spec, baseline_action.unwrap_or_default()));
  }
  for check in &plan.violations {
    let invariant = failing_trace(spec, &check.source, "invariant")?;
    let term = failing_trace(spec, &check.source, &check.term)?;
    let invariant_action = invariant.as_deref().map(trace_action).transpose().map_err(|e| format!("{spec}: {e}"))?;
    let term_action = term.as_deref().map(trace_action).transpose().map_err(|e| format!("{spec}: {e}"))?;
    let invariant_fails = invariant.is_some();
    let term_fails = term.is_some();
    let invariant_matches = invariant_action == Some(check.action.as_str());
    let term_matches = term_action == Some(check.action.as_str());
    let same_trace = matches!((&invariant, &term), (Some(left), Some(right)) if left == right);
    if !domain::violation_action_ok(invariant_fails, invariant_matches) {
      errors.push(format!(
        "mutant {} of {}: invariant must fail after {}, but {}",
        check.mutant,
        spec,
        check.action,
        trace_outcome(invariant_action)
      ));
    }
    if !domain::violation_action_ok(term_fails, term_matches) {
      errors.push(format!(
        "mutant {} of {}: {} must fail after {}, but {}",
        check.mutant,
        spec,
        check.term,
        check.action,
        trace_outcome(term_action)
      ));
    }
    if !domain::violation_traces_agree(invariant_fails && term_fails, same_trace) {
      let invariant_step = invariant.as_ref().map_or(0, |states| states.len().saturating_sub(1));
      let term_step = term.as_ref().map_or(0, |states| states.len().saturating_sub(1));
      errors.push(format!(
        "mutant {} of {}: {} fails at step {} on a different state than invariant (step {})",
        check.mutant, spec, check.term, term_step, invariant_step
      ));
    }
  }
  Ok(errors)
}

fn process(name: &str, plan: &Plan, mode: Mode) -> Result<bool> {
  let start = Instant::now();
  let mut matches = true;
  for output in &plan.outputs {
    if mode == Mode::Inspect {
      let line = match &output.generator {
        | Generator::Tests { runs, .. } => json!({"name":name,"spec":plan.spec,"out":output.path,"runs":runs}),
        | Generator::Simulation(simulation) => {
          json!({"name":name,"spec":plan.spec,"out":output.path,"simulation":simulation})
        },
      };
      println!("{line}");
      continue;
    }
    let text = generate(&plan.spec, output)?;
    if mode == Mode::Check {
      if fs::read(&output.path).ok().as_deref() != Some(text.as_bytes()) {
        eprintln!("{} differs from {}; rerun xtask quint-fixtures {name}", output.path, plan.spec);
        matches = false;
      }
    } else {
      let parent = Path::new(&output.path).parent().ok_or_else(|| format!("invalid output path: {}", output.path))?;
      let mut tmp = NamedTempFile::new_in(if parent.as_os_str().is_empty() { Path::new(".") } else { parent })?;
      tmp.write_all(text.as_bytes())?;
      tmp.persist(&output.path)?;
    }
  }
  if mode != Mode::Inspect {
    let errors = violation_errors(plan)?;
    for error in &errors {
      eprintln!("{error}");
    }
    if !errors.is_empty() {
      matches = false;
    }
    let ms = start.elapsed().as_millis();
    println!("[fixture] {name}: {ms}ms ({}.{:01}s)", ms / 1000, ms % 1000 / 100);
  }
  Ok(matches)
}

pub fn execute(args: &[String]) -> ExitCode {
  let prepare = || -> Result<_> {
    let plans = registry::load()?;
    let (mode, requested, names) = select(args, &plans)?;
    Ok((plans, mode, requested, names))
  };
  let (plans, mode, requested, names) = match prepare() {
    | Ok(selection) => selection,
    | Err(e) => {
      eprintln!("{e}");
      return ExitCode::from(2);
    },
  };
  if requested == 0 {
    eprintln!("empty fixture selection");
  }
  let mut failed = false;
  for name in names {
    match process(&name, &plans[&name], mode) {
      | Ok(true) => {},
      | Ok(false) => failed = true,
      | Err(e) => {
        eprintln!("{name}: {e}");
        failed = true;
      },
    }
  }
  ExitCode::from(domain::status(requested, failed))
}
