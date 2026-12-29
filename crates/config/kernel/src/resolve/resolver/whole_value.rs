// SPDX-License-Identifier: Apache-2.0

//! Concatenations that a path leads through. Each one is evaluated as a whole, and once (#3668).

use alloc::string::String;
use core::mem::replace;

use fraktor_config_domain::resolve::cycle::ReferenceVisits;

use super::{LayersLeft, Resolver, Visit};
use crate::{
  config_error::ConfigError,
  resolve::{remembered::Remembered, resolved_slot::ResolvedSlot},
  value::{ConfigPath, ConfigValue, Unresolved},
};

/// What a path finds at a concatenation.
#[derive(Debug, Clone)]
pub(super) enum WholeValue {
  Has(ConfigValue),
  HasNone,
  /// The concatenation is being evaluated.
  IsActive,
  /// A partial resolve cannot join the operands yet, so the path reads them one by one.
  StaysOpen,
}

impl Resolver<'_> {
  /// The value of `concatenation`, which the current lookup has met at `field`.
  pub(super) fn whole_value(
    &mut self,
    field: &[String],
    concatenation: &ConfigValue,
  ) -> Result<WholeValue, ConfigError> {
    let path = ConfigPath::from_segments(field.to_vec())?;
    if self.is_active_value(&path) {
      // What the path finds without this value holds only while the field is being evaluated.
      let mut visits = self.visit_stack.as_slice().iter();
      if let Some(place) = visits.position(|&id| self.id_paths[id as usize] == path) {
        self.cycle_cut.cut(place);
      }
      return Ok(WholeValue::IsActive);
    }
    let layer = self.layer_of_walk(field);
    let visit = self.intern(&path, self.layers_of_walk(field));
    if let Some((_, value)) = self.whole_values.get(&visit).filter(|(definition, _)| definition == concatenation) {
      return Ok(value.clone());
    }
    if let (None, Some(cached)) = (layer, self.memo.get(&path).filter(|cached| cached.is_made_of(concatenation))) {
      return Ok(WholeValue::of(cached.slot.clone()));
    }
    self.push_node(visit)?;
    // A stack that the lookup has walked through is complete, so nothing from before the walk adds to it.
    let scope = layer.map(|place| replace(&mut self.active_layers[place].scope, self.scope.whole()));
    let chain = self.chain.follow(self.active_layers.len());
    let reference_visits = replace(&mut self.reference_visits, ReferenceVisits::new());
    let result = self.in_chain(chain, |resolver| {
      if layer.is_some() {
        resolver.eval_value(&path, concatenation, false)
      } else {
        resolver.eval_entry(&path, concatenation, true, true)
      }
    });
    self.reference_visits = reference_visits;
    if let (Some(place), Some(scope)) = (layer, scope) {
      self.active_layers[place].scope = scope;
    }
    let is_settled = self.pop_node(visit);
    let slot = result?;
    if layer.is_none() && slot.is_memoized(is_settled) {
      self.memo.insert(path.clone(), Remembered::new(slot.clone(), &path, concatenation.clone()));
    }
    let is_kept = is_settled || matches!(slot, ResolvedSlot::Value(_));
    let value = WholeValue::of(slot);
    if is_kept {
      self.whole_values.insert(visit, (concatenation.clone(), value.clone()));
    }
    Ok(value)
  }

  /// The value of the layer at `index` of the merge stack of `field`, when a path has led through it before.
  pub(super) fn known_layer(&self, field: &ConfigPath, layers: &[ConfigValue], index: usize) -> Option<ConfigValue> {
    let visit = Visit { path: field.clone(), layers_left: Some((field.len(), layers.len() - index)) };
    match self.whole_values.get(self.visit_ids.get(&visit)?)? {
      | (definition, WholeValue::Has(value)) if *definition == layers[index] => Some(value.clone()),
      | _ => None,
    }
  }

  /// Keeps `value` for the paths that lead through the layer at `index` later.
  pub(super) fn know_layer(&mut self, field: &ConfigPath, layers: &[ConfigValue], index: usize, value: &ConfigValue) {
    let definition = &layers[index];
    if matches!(definition, ConfigValue::Unresolved(Unresolved::Concatenation(..))) && value.is_resolved() {
      let visit = self.intern(field, Some((field.len(), layers.len() - index)));
      self.whole_values.entry(visit).or_insert_with(|| (definition.clone(), WholeValue::Has(value.clone())));
    }
  }

  /// Whether the value that the current lookup has met at `field` is being evaluated.
  pub(super) fn is_active_value(&self, field: &ConfigPath) -> bool {
    let layers_left = self.layers_of_walk(field.segments());
    let visit = Visit { path: field.clone(), layers_left };
    let is_visited = self.visit_ids.get(&visit).is_some_and(|&id| self.visit_stack.contains(id));
    is_visited || layers_left.is_some_and(|(_, left)| self.is_active_layer(field.segments(), left))
  }

  /// Whether the layer with which `left` layers of `field` begin was active before the current lookup.
  fn is_active_layer(&self, field: &[String], left: usize) -> bool {
    let is_before = |place| self.walks.last().is_none_or(|walk| !walk.owns(place));
    let layers = self.active_layers.iter().enumerate().take_while(|&(place, _)| is_before(place));
    layers
      .map(|(_, layer)| layer)
      .any(|layer| layer.field == field && layer.looks_back && layer.below.len() + 1 == left)
  }

  /// The place of the layer of `field` that the current lookup reads, unless the field has one definition only.
  fn layer_of_walk(&self, field: &[String]) -> Option<usize> {
    let place = self.active_layers.len().checked_sub(1)?;
    let is_own = self.walks.last().is_some_and(|walk| walk.owns(place)) && self.active_layers[place].field == field;
    is_own.then_some(place)
  }

  /// The layers of `field` from that one on.
  fn layers_of_walk(&self, field: &[String]) -> Option<LayersLeft> {
    self.layer_of_walk(field).map(|place| (field.len(), self.active_layers[place].below.len() + 1))
  }
}

impl WholeValue {
  fn of(slot: ResolvedSlot) -> Self {
    match slot {
      | ResolvedSlot::Value(value) if value.is_resolved() => Self::Has(value),
      | ResolvedSlot::Value(_) => Self::StaysOpen,
      | ResolvedSlot::Omitted => Self::HasNone,
    }
  }
}
