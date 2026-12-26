// SPDX-License-Identifier: Apache-2.0

//! Retained results of the substitutions in merge stacks (#1015).

use alloc::{collections::BTreeMap, vec::Vec};

use crate::{
  resolve::ResolvedSlot,
  value::{ConfigPath, ConfigValue},
};

/// Results of merge-stack layers that contain a substitution.
///
/// `HOCON.md` lines 794-800: each occurrence of a substitution is resolved once, with the result
/// retained. An occurrence is a definition at a path, together with the layers below it. Those tell
/// equal definitions at different places of one stack apart.
#[derive(Debug, Clone, Default)]
pub(crate) struct RetainedLayers(BTreeMap<ConfigPath, Vec<(ConfigValue, Vec<ConfigValue>, ResolvedSlot)>>);

impl RetainedLayers {
  pub(crate) fn get(
    &self,
    path: &ConfigPath,
    definition: &ConfigValue,
    below: &[ConfigValue],
  ) -> Option<&ResolvedSlot> {
    let known = self.0.get(path)?;
    let below = distinct_layers(below);
    let same = known.iter().find(|(layer, lower, _)| layer.is_same_occurrence(definition) && *lower == below);
    same.map(|(_, _, slot)| slot)
  }

  pub(crate) fn insert(
    &mut self,
    path: &ConfigPath,
    definition: &ConfigValue,
    below: &[ConfigValue],
    slot: ResolvedSlot,
  ) {
    self.0.entry(path.clone()).or_default().push((definition.clone(), distinct_layers(below), slot));
  }
}

/// Leaves out a literal layer that repeats an earlier one. A stack that is looked up through an object
/// merged with its own lower layers holds such literals twice, with the same outcome.
fn distinct_layers(layers: &[ConfigValue]) -> Vec<ConfigValue> {
  let mut distinct: Vec<ConfigValue> = Vec::with_capacity(layers.len());
  for layer in layers {
    if matches!(layer, ConfigValue::Unresolved(_)) || !distinct.contains(layer) {
      distinct.push(layer.clone());
    }
  }
  distinct
}
