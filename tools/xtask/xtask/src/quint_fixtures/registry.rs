// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
};

use quint_fixtures_domain as domain;
use serde_json::Value;

use super::{
  simulation::{SimulationFixture, FIXED_KEY, FIXED_STEP},
  Fixture, Generator, Output, Plan, Result, ViolationCheck, GENERATOR,
};

fn identifiers(names: &[String]) -> Result<()> {
  let mut seen = BTreeSet::new();
  if names.is_empty() || names.iter().any(|n| !veil_domain::name(n.as_bytes()) || !seen.insert(n)) {
    return Err(format!("empty, invalid or duplicate names: {names:?}").into());
  }
  Ok(())
}

fn safe_stem<'a>(path: &'a str, suffix: &str) -> Result<&'a str> {
  let mut current = PathBuf::new();
  for part in path.split('/') {
    current.push(part);
    if part.is_empty()
      || part == "."
      || part == ".."
      || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
      || current.is_symlink()
    {
      return Err(format!("invalid path: {path}").into());
    }
  }
  path.strip_suffix(suffix).ok_or_else(|| format!("expected {suffix}: {path}").into())
}

fn output(fixture: &Fixture, path: String, source: String, runs: &[String], positive: bool) -> Result<Output> {
  identifiers(runs)?;
  let mut steps = Vec::new();
  for run in runs {
    steps.push((run.clone(), domain::actions(&source, run)?));
  }
  let generator =
    Generator::Tests { fields: fixture.fields.clone(), projection: fixture.projection.clone(), runs: steps };
  Ok(Output { path, source, generator, carries_fixed: positive, carries_counterexamples: !positive })
}

fn violates(name: &str, value: &Value) -> Result<(String, String)> {
  let invalid = || format!("{name}: violates must be [term, action], got {value}");
  let parts = value.as_array().filter(|parts| parts.len() == 2).ok_or_else(invalid)?;
  let term = parts[0].as_str().ok_or_else(invalid)?;
  let action = parts[1].as_str().ok_or_else(invalid)?;
  if term.is_empty() || action.is_empty() {
    return Err(format!("{name}: violates term and action must be non-empty").into());
  }
  Ok((term.to_owned(), action.to_owned()))
}

fn plan(fixture: Fixture) -> Result<Plan> {
  safe_stem(&fixture.spec, ".qnt")?;
  identifiers(&fixture.fields)?;
  if fixture.fields.iter().any(|f| f == "action") {
    return Err("action is reserved".into());
  }
  match (&fixture.projection.keys, &fixture.projection.prefixes) {
    | (None, None) => {},
    | (Some(keys), None) | (None, Some(keys)) if fixture.fields.len() == 1 => identifiers(keys)?,
    | _ => return Err("expected one field and either keys or prefixes".into()),
  }
  let source = fs::read_to_string(&fixture.spec).map_err(|e| format!("{}: {e}", fixture.spec))?;
  let base = safe_stem(&fixture.out, "_traces.json")?;
  let mut outputs = vec![output(&fixture, fixture.out.clone(), source.clone(), &fixture.runs, true)?];
  let mut violations = Vec::new();
  for mutant in &fixture.mutants {
    identifiers(std::slice::from_ref(&mutant.name))?;
    let mut edited = source.clone();
    for edit in &mutant.edits {
      edited = domain::replace(&edited, &edit.before, &edit.after).map_err(|e| format!("{}: {e}", mutant.name))?;
    }
    if let Some(value) = &mutant.violates {
      let (term, action) = violates(&mutant.name, value)?;
      violations.push(ViolationCheck { mutant: mutant.name.clone(), term, action, source: edited.clone() });
    }
    let path = format!("{base}_{}_traces.json", mutant.name);
    safe_stem(&path, "_traces.json")?;
    outputs.push(output(&fixture, path, domain::without_expects(&edited)?, &mutant.runs, false)?);
  }
  Ok(Plan { spec: fixture.spec, source, outputs, violations })
}

fn seed(seed: &str) -> bool {
  let digits = seed.strip_prefix("0x").map_or((seed, 10), |hex| (hex, 16));
  !digits.0.is_empty() && digits.0.chars().all(|c| c.is_digit(digits.1))
}

fn simulation_plan(fixture: SimulationFixture) -> Result<Plan> {
  safe_stem(&fixture.spec, ".qnt")?;
  safe_stem(&fixture.out, ".json")?;
  let simulation = fixture.simulation;
  if !seed(&simulation.seed) {
    return Err(format!("seed must be decimal or 0x-prefixed hexadecimal: {}", simulation.seed).into());
  }
  identifiers(&simulation.keys)?;
  if !simulation.counterexamples.is_empty() {
    identifiers(&simulation.counterexamples)?;
  }
  if simulation.counterexamples.iter().any(|step| step == FIXED_STEP || step == FIXED_KEY) {
    return Err(format!("{FIXED_STEP} and {FIXED_KEY} are reserved counterexample names").into());
  }
  let source = fs::read_to_string(&fixture.spec).map_err(|e| format!("{}: {e}", fixture.spec))?;
  let carries_counterexamples = !simulation.counterexamples.is_empty();
  let output = Output {
    path: fixture.out,
    source: source.clone(),
    generator: Generator::Simulation(simulation),
    carries_fixed: true,
    carries_counterexamples,
  };
  Ok(Plan { spec: fixture.spec, source, outputs: vec![output], violations: Vec::new() })
}

fn files(directory: &str) -> Result<Vec<PathBuf>> {
  if Path::new(directory).is_symlink() {
    return Err(format!("invalid directory {directory}").into());
  }
  let mut paths = Vec::new();
  for entry in fs::read_dir(directory)? {
    let path = entry?.path();
    if path.extension().is_some_and(|e| e == "json") {
      if path.is_symlink() {
        return Err(format!("unexpected link {}", path.display()).into());
      }
      paths.push(path);
    }
  }
  paths.sort();
  Ok(paths)
}

fn registrations(plans: &BTreeMap<String, Plan>) -> Result<()> {
  let mut owners = BTreeMap::new();
  for plan in plans.values() {
    for output in &plan.outputs {
      if owners.insert(output.path.as_str(), (&plan.spec, output)).is_some() {
        return Err(format!("duplicate output {}", output.path).into());
      }
    }
  }
  let mut seen = BTreeSet::new();
  for path in files("mbt-replays")? {
    let entry: Value = serde_json::from_slice(&fs::read(&path)?)?;
    let ours = entry["generator"] == GENERATOR;
    let single = entry.get("fixture");
    let plural = entry.get("fixtures").and_then(Value::as_array);
    let paths: Vec<_> = single.into_iter().chain(plural.into_iter().flatten()).collect();
    if !ours && !paths.iter().any(|p| p.as_str().is_some_and(|s| owners.contains_key(s))) {
      continue;
    }
    if single.is_some() == entry.get("fixtures").is_some() || paths.is_empty() {
      return Err(format!("invalid fixture list in {}", path.display()).into());
    }
    let mut unique = BTreeSet::new();
    for p in paths {
      let file = p.as_str().ok_or("invalid registered path")?;
      let Some((spec, output)) = owners.get(file) else { return Err(format!("no producer for {file}").into()) };
      let role = entry["role"].as_str().filter(|role| ["positive", "negative"].contains(role));
      let carried = role.is_some_and(|role| {
        domain::role_carried(role == "negative", output.carries_fixed, output.carries_counterexamples)
      });
      if !unique.insert(file) || !domain::bound(entry["spec"] == **spec, carried, ours) {
        return Err(format!("wrong registration for {file} in {}", path.display()).into());
      }
      seen.insert(file.to_owned());
    }
  }
  for path in owners.keys() {
    if !seen.contains(*path) {
      return Err(format!("unregistered output {path}").into());
    }
  }
  Ok(())
}

pub(super) fn load() -> Result<BTreeMap<String, Plan>> {
  let mut plans = BTreeMap::new();
  for path in files("quint-fixtures")? {
    let name = path.file_stem().and_then(|s| s.to_str()).ok_or("invalid fixture name")?.to_owned();
    identifiers(std::slice::from_ref(&name))?;
    let bytes = fs::read(&path)?;
    let simulated =
      serde_json::from_slice::<Value>(&bytes).map_err(|e| format!("{name}: {e}"))?.get("simulation").is_some();
    let planned = if simulated {
      simulation_plan(serde_json::from_slice(&bytes).map_err(|e| format!("{name}: {e}"))?)
    } else {
      plan(serde_json::from_slice(&bytes).map_err(|e| format!("{name}: {e}"))?)
    };
    plans.insert(name.clone(), planned.map_err(|e| format!("{name}: {e}"))?);
  }
  registrations(&plans)?;
  Ok(plans)
}
