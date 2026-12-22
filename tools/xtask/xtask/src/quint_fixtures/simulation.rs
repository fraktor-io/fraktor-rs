// SPDX-License-Identifier: Apache-2.0
//! A `quint run` simulation fixture: the fixed step's states and each counterexample's final state.
use std::{fs, process::Command};

use quint_fixtures_domain as domain;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{ascii_json, Result};

pub(super) const FIXED_STEP: &str = "step";
pub(super) const FIXED_KEY: &str = "fixed";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SimulationFixture {
  pub(super) spec:       String,
  pub(super) out:        String,
  pub(super) simulation: Simulation,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Simulation {
  pub(super) seed:            String,
  pub(super) keys:            Vec<String>,
  #[serde(default)]
  pub(super) counterexamples: Vec<String>,
}

impl Simulation {
  fn states(&self, spec: &str, step: &str, dir: &std::path::Path) -> Result<Vec<Value>> {
    let itf = dir.join(format!("{step}.itf.json"));
    let output = Command::new("node_modules/.bin/quint")
      .arg("run")
      .arg(std::path::Path::new(".").join(spec))
      .arg("--backend=typescript")
      .arg(format!("--seed={}", self.seed))
      .args(["--max-steps=32", "--invariant=invariant", "--observation=complete"])
      .arg(format!("--step={step}"))
      .arg(format!("--out-itf={}", itf.display()))
      .env_remove("FORCE_COLOR")
      .env("NO_COLOR", "1")
      .output()?;
    let text = format!("{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    let counterexample = step != FIXED_STEP;
    let code = output.status.code().unwrap_or(-1);
    if !domain::simulation_outcome_ok(
      counterexample,
      code,
      text.contains("Observed complete"),
      text.contains("Invariant violated"),
    ) {
      let expected = if counterexample { "exit 1 and Invariant violated" } else { "exit 0 and Observed complete" };
      return Err(format!("{spec} --step={step}: expected {expected}, got exit {code}\n{text}").into());
    }
    let bytes = fs::read(&itf).map_err(|e| format!("{spec} --step={step}: {e}"))?;
    let trace: Value = serde_json::from_slice(&bytes)?;
    let states = trace["states"].as_array().ok_or_else(|| format!("{spec} --step={step}: ITF without states"))?;
    if !domain::simulation_has_rows(states.len()) {
      return Err(format!("{spec} --step={step}: no state after the initial one").into());
    }
    states[1..]
      .iter()
      .map(|state| {
        let mut row = Map::new();
        for key in &self.keys {
          let value = state.get(key).ok_or_else(|| format!("{spec} --step={step}: missing {key}"))?;
          row.insert(key.clone(), value.clone());
        }
        Ok(Value::Object(row))
      })
      .collect()
  }

  pub(super) fn generate(&self, spec: &str) -> Result<String> {
    let dir = tempfile::tempdir()?;
    let fixed = self.states(spec, FIXED_STEP, dir.path())?;
    let rows = fixed.iter().map(python_json).collect::<Result<Vec<_>>>()?;
    let mut entries = vec![format!("  \"{FIXED_KEY}\": [\n    {}\n  ]", rows.join(",\n    "))];
    for step in &self.counterexamples {
      let states = self.states(spec, step, dir.path())?;
      let last = states.last().ok_or_else(|| format!("{spec} --step={step}: no final state"))?;
      entries.push(format!("  {}: {}", ascii_json(&Value::from(step.as_str()))?, python_json(last)?));
    }
    Ok(format!("{{\n{}\n}}\n", entries.join(",\n")))
  }
}

/// The text Python's `json.dumps(value, sort_keys=True)` writes for ITF values.
fn python_json(value: &Value) -> Result<String> {
  Ok(match value {
    | Value::Array(items) => format!("[{}]", items.iter().map(python_json).collect::<Result<Vec<_>>>()?.join(", ")),
    | Value::Object(map) => {
      let mut entries = map.iter().collect::<Vec<_>>();
      entries.sort_by(|left, right| left.0.cmp(right.0));
      let entries = entries
        .into_iter()
        .map(|(key, item)| Ok(format!("{}: {}", ascii_json(&Value::from(key.as_str()))?, python_json(item)?)))
        .collect::<Result<Vec<_>>>()?;
      format!("{{{}}}", entries.join(", "))
    },
    | Value::Number(number) if !number.is_i64() && !number.is_u64() => {
      return Err(format!("non-integer number {number}").into())
    },
    | scalar => ascii_json(scalar)?,
  })
}
