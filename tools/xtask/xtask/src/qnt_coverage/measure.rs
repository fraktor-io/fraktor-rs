// SPDX-License-Identifier: Apache-2.0
//! Compares the declared variants of one spec with those its traces show.

use std::{collections::BTreeSet, path::Path};

use serde_json::Value;

use super::{
  model::{Model, Variant},
  report::{ActionSource, Coverage, SpecReport},
  trace::{read_states, SpecTraces},
};

/// The variable that `quint run --mbt` adds to name the action it took.
const ACTION_TAKEN: &str = "mbt::actionTaken";

/// What the traces of one spec show.
#[derive(Default)]
pub(super) struct Observed {
  vars:     BTreeSet<String>,
  variants: BTreeSet<Variant>,
  taken:    BTreeSet<String>,
}

impl Observed {
  pub(super) fn merge(&mut self, other: Self) {
    self.vars.extend(other.vars);
    self.variants.extend(other.variants);
    self.taken.extend(other.taken);
  }

  /// Adds every state of one cached trace file.
  pub(super) fn read(&mut self, root: &Path, trace: &str, model: &Model<'_>) -> Result<(), String> {
    for state in read_states(root, trace)? {
      for (name, value) in &state {
        self.add(model, name, value);
      }
    }
    Ok(())
  }

  fn add(&mut self, model: &Model<'_>, name: &str, value: &Value) {
    if name == ACTION_TAKEN {
      self.taken.insert(unqualified(value.as_str().unwrap_or_default()).to_owned());
    } else if !name.starts_with("mbt::") && !name.starts_with('#') {
      let var = unqualified(name);
      if !self.vars.contains(var) {
        self.vars.insert(var.to_owned());
      }
      model.observe(var, value, &mut self.variants);
    }
  }
}

/// A name without the instance that qualifies it.
fn unqualified(name: &str) -> &str {
  name.rsplit("::").next().unwrap_or(name)
}

pub(super) fn report(
  path: &str,
  traces: &SpecTraces,
  model: Result<&Model<'_>, &String>,
  observed: &Observed,
) -> SpecReport {
  let mut report = SpecReport::new(path, traces.positive.len(), traces.mutant_count);
  let model = match model {
    | Ok(model) => model,
    | Err(reason) => {
      report.error = Some(reason.clone());
      return report;
    },
  };
  let states = model.state_variants(&observed.vars);
  report.states = Coverage::new(&states, &observed.variants, |(ty, variant)| format!("{ty}::{variant}"));
  if let Some(name) = model.action_type {
    report.action_source = Some(ActionSource::Variable);
    report.actions = Coverage::new(&model.variants_of(name), &observed.variants, |(_, variant)| variant.clone());
  } else if !observed.taken.is_empty() && !model.step_actions.is_empty() {
    report.action_source = Some(ActionSource::ActionTaken);
    report.actions = Coverage::new(&model.step_actions, &observed.taken, Clone::clone);
  }
  report
}
