// SPDX-License-Identifier: Apache-2.0
//! xtask quint-fixtures [--check|--inspect] [--shard=K/N] [NAME ...]
mod registry;

use std::{
  collections::BTreeMap,
  error::Error,
  fs,
  io::Write,
  path::Path,
  process::{Command, ExitCode},
  time::Instant,
};

use quint_fixtures_domain::{self as domain, StateSource};
use serde::Deserialize;
use serde_json::{json, Value};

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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Projection {
  bigint:   Bigint,
  keys:     Option<Vec<String>>,
  prefixes: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Bigint {
  Integer,
  Raw,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mutant {
  name:  String,
  runs:  Vec<String>,
  edits: Vec<Edit>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
  before: String,
  after:  String,
}

struct Output {
  path:   String,
  source: String,
  runs:   Vec<(String, Vec<String>)>,
}

struct Plan {
  fixture: Fixture,
  outputs: Vec<Output>,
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

fn rows(fixture: &Fixture, run: &str, steps: &[String], states: &[Value]) -> Result<String> {
  if !domain::aligned(steps.len(), states.len()) {
    return Err(format!("{run}: {} actions but {} states", steps.len(), states.len()).into());
  }
  let mut rows = Vec::new();
  let mut previous = None;
  for (i, (step, state)) in steps.iter().zip(states).enumerate() {
    let missing = fixture.fields.iter().find(|k| state.get(k).is_none());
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
    for field in &fixture.fields {
      let value =
        fixture.projection.project(state[field].clone()).map_err(|e| format!("{run} step {i} {field}: {e}"))?;
      row.push_str(&format!(",\"{field}\":{}", ascii_json(&value)?));
    }
    row.push('}');
    rows.push(row);
  }
  Ok(format!("\"{run}\":[{}]", rows.join(",")))
}

fn generate(fixture: &Fixture, output: &Output) -> Result<String> {
  let dir = tempfile::tempdir()?;
  let spec = dir.path().join(Path::new(&fixture.spec).file_name().ok_or("missing spec")?);
  fs::write(&spec, &output.source)?;
  let names = output.runs.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>();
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
  for (run, actions) in &output.runs {
    let bytes = fs::read(dir.path().join(format!("{run}.itf.json"))).map_err(|e| format!("{run}: {e}"))?;
    let itf: Value = serde_json::from_slice(&bytes)?;
    let states = itf["states"].as_array().ok_or("ITF without states")?;
    lines.push(rows(fixture, run, actions, states)?);
  }
  Ok(format!("{{\n{}\n}}\n", lines.join(",\n")))
}

fn process(name: &str, plan: &Plan, mode: Mode) -> Result<bool> {
  let start = Instant::now();
  let mut matches = true;
  for output in &plan.outputs {
    if mode == Mode::Inspect {
      println!("{}", json!({"name":name,"spec":plan.fixture.spec,"out":output.path,"runs":output.runs}));
      continue;
    }
    let text = generate(&plan.fixture, output)?;
    if mode == Mode::Check {
      if fs::read(&output.path).ok().as_deref() != Some(text.as_bytes()) {
        eprintln!("{} differs from {}; rerun xtask quint-fixtures {name}", output.path, plan.fixture.spec);
        matches = false;
      }
    } else {
      let parent = Path::new(&output.path).parent().ok_or_else(|| format!("invalid output path: {}", output.path))?;
      let mut tmp =
        tempfile::NamedTempFile::new_in(if parent.as_os_str().is_empty() { Path::new(".") } else { parent })?;
      tmp.write_all(text.as_bytes())?;
      tmp.persist(&output.path)?;
    }
  }
  if mode != Mode::Inspect {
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
