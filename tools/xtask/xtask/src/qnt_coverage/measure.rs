// SPDX-License-Identifier: Apache-2.0
//! Compares the declared variants of one spec with those its traces show.

use std::{
  collections::{BTreeMap, BTreeSet},
  path::Path,
};

use check_domain::qnt_coverage::{action_origin, ActionOrigin};

use super::{
  actions::ActionId,
  model::{Model, VarId},
  report::{ActionSource, Coverage, SpecReport},
  shape::{Sighting, TypeId, Variant},
  trace::{read_states, SpecTraces, TracePath},
};

/// The variable that `quint run --mbt` adds to name the action it took.
const ACTION_TAKEN: &str = "mbt::actionTaken";

/// What the traces of one spec show.
#[derive(Default)]
pub(super) struct Observed<'a> {
  vars:      BTreeSet<VarId<'a>>,
  sightings: BTreeSet<Sighting>,
  /// The names in `mbt::actionTaken`, each with the module that ran.
  taken:     BTreeSet<(Option<String>, String)>,
}

impl<'a> Observed<'a> {
  pub(super) fn merge(&mut self, other: Self) {
    self.vars.extend(other.vars);
    self.sightings.extend(other.sightings);
    self.taken.extend(other.taken);
  }

  /// Adds every state of one cached trace file. Without a model the file is only checked.
  pub(super) fn read(&mut self, root: &Path, trace: &TracePath, model: Option<&Model<'a>>) -> Result<(), String> {
    let states = read_states(root, &trace.path)?;
    let Some(model) = model else { return Ok(()) };
    let mut known: BTreeMap<String, Vec<VarId<'a>>> = BTreeMap::new();
    for state in states {
      for (name, value) in &state {
        if name == ACTION_TAKEN {
          self.taken.insert((trace.main.clone(), unqualified(value.as_str().unwrap_or_default()).to_owned()));
        } else if !name.starts_with("mbt::") && !name.starts_with('#') {
          if !known.contains_key(name) {
            let vars = model.vars_named(trace.main.as_deref(), name);
            self.vars.extend(vars.iter().copied());
            known.insert(name.clone(), vars);
          }
          known[name].iter().for_each(|var| model.observe(var, value, &mut self.sightings));
        }
      }
    }
    Ok(())
  }

  /// The variants seen anywhere but in the payload of an action, which is an input.
  fn variants(&self, actions: &BTreeSet<TypeId>) -> BTreeSet<Variant> {
    let counted = self.sightings.iter().filter(|seen| seen.inside.iter().all(|ty| !actions.contains(ty)));
    counted.map(|seen| seen.variant.clone()).collect()
  }
}

/// A name without the instance that qualifies it.
fn unqualified(name: &str) -> &str {
  name.rsplit("::").next().unwrap_or(name)
}

pub(super) fn report<'a>(
  path: &str,
  traces: &SpecTraces,
  model: Result<&Model<'a>, &String>,
  observed: &Observed<'a>,
) -> SpecReport {
  let mut report = SpecReport::new(path, traces.positive.len(), traces.mutant_count);
  let model = match model {
    | Ok(model) => model,
    | Err(reason) => {
      report.error = Some(reason.clone());
      return report;
    },
  };
  let actions = model.action_variants(&observed.vars);
  let action_types = actions.iter().map(|variant| variant.ty.clone()).collect();
  let states = model.state_variants(&observed.vars, &action_types);
  let seen = observed.variants(&action_types);
  let name = |variant: &Variant| variant.name.clone();
  report.states = Coverage::new(&states, &seen, name, |variant| model.label(variant, &states));
  let origin = action_origin(!actions.is_empty(), !observed.taken.is_empty(), !model.step_actions.is_empty());
  match origin {
    | ActionOrigin::Variable => {
      report.action_source = Some(ActionSource::Variable);
      report.actions = Coverage::new(&actions, &seen, name, |variant| model.action_label(variant, &actions));
    },
    | ActionOrigin::ActionTaken => {
      report.action_source = Some(ActionSource::ActionTaken);
      let taken = observed.taken.iter().flat_map(|(main, name)| model.actions_named(main.as_deref(), name)).collect();
      let name = |(name, _): &ActionId<'a>| (*name).to_owned();
      report.actions = Coverage::new(&model.step_actions, &taken, name, |action| model.step_action_label(action));
    },
    | ActionOrigin::Unknown => {},
  }
  report
}
