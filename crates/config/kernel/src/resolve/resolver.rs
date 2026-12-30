// SPDX-License-Identifier: Apache-2.0

//! Lazy memoized substitution resolver backed by `fraktor-config-domain::resolve`.

mod lookup;
mod omissions;
mod whole_value;

use alloc::{
  borrow::Cow,
  collections::{BTreeMap, BTreeSet},
  string::String,
  vec::Vec,
};

use core::mem::replace;

use fraktor_config_domain::{
  concat::{ConcatDecision, ConcatKind},
  env::{FieldOrder, OmissionMemory},
  merge::{OperandJoin, ValueKind},
  resolve::{
    cycle::{BackReference, CopiedEntry, CopiedReading, CycleEnd, ReferenceVisits},
    CycleCut, ExpansionBudget, ExpansionError, LookupPlace, LookupVisibility, ObjectCarriers, PathWalk, ReferenceChain,
    ResolveVerdict, StackScope, VisitError, VisitStack,
  },
};
use fraktor_config_port::EnvProvider;

use self::{lookup::Lookup, whole_value::WholeValue};
use crate::{
  config_error::ConfigError,
  resolve::{active_layer::ActiveLayer, remembered::Remembered, resolved_slot::ResolvedSlot, ResolveOptions},
  value::{indexed_values, ConcatPart, ConfigObject, ConfigPath, ConfigValue, Origin, Unresolved},
};

/// A path together with the layers that are left to a reference to it, which looks back when they are not `None`. The
/// same path with fewer layers left is another visit and closes no cycle.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Visit {
  path: ConfigPath,
  layers_left: Option<LayersLeft>,
}

/// The object at `path` whose entries are being evaluated.
#[derive(Debug, Clone)]
struct EnteredObject {
  path: Vec<String>,
  carriers: ObjectCarriers,
}

/// The number of segments of the field that looks back, and the number of its layers below the current one.
type LayersLeft = (usize, usize);

/// A substitution as it is written, and the place at which it is looked up.
#[derive(Clone, Copy)]
struct Reference<'a> {
  path: &'a ConfigPath,
  /// See [`Unresolved::Substitution`].
  include_keys: usize,
  /// The path from the root, once an included reference has found nothing at `path`.
  from_root: Option<&'a ConfigPath>,
  optional: bool,
  list_suffix: bool,
  origin: &'a Origin,
}

impl<'a> Reference<'a> {
  /// The place at which the reference is looked up now.
  fn place(self) -> LookupPlace {
    if self.from_root.is_some() {
      LookupPlace::Root
    } else {
      LookupPlace::first(self.include_keys)
    }
  }

  /// The path at that place.
  fn target(self) -> &'a ConfigPath {
    self.from_root.unwrap_or(self.path)
  }

  fn path_from_root(self) -> Result<ConfigPath, ConfigError> {
    let skipped = LookupPlace::Root.skipped_keys(self.include_keys);
    ConfigPath::from_segments(self.path.segments().iter().skip(skipped).cloned().collect())
  }
}

/// Resolves `root`. Without `env`, nothing falls back to the environment.
pub(crate) fn resolve_object(
  root: &ConfigObject,
  options: ResolveOptions,
  env: Option<&dyn EnvProvider>,
) -> Result<ConfigObject, ConfigError> {
  let mut resolver = Resolver {
    root,
    options,
    env: env.filter(|_| options.use_env_fallback()),
    visit_stack: VisitStack::new(options.max_depth()),
    budget: ExpansionBudget::new(options.max_bytes(), options.max_steps()),
    visit_ids: BTreeMap::new(),
    id_paths: Vec::new(),
    memo: BTreeMap::new(),
    whole_values: BTreeMap::new(),
    gone: BTreeSet::new(),
    settled: BTreeMap::new(),
    omissions: OmissionMemory::Shared,
    private_omissions: 0,
    exposures: 0,
    active_layers: Vec::new(),
    walks: Vec::new(),
    walk_cut: CycleCut::new(),
    entered: Vec::new(),
    carriers: ObjectCarriers::new(),
    scope: StackScope::document(),
    chain: ReferenceChain::new(),
    reference_visits: ReferenceVisits::new(),
    cycle_cut: CycleCut::new(),
    cut_links: 0,
    has_failed: false,
  };
  let mut prefix = Vec::new();
  resolver.resolve_entries(root, &mut prefix, true)
}

struct Resolver<'a> {
  root: &'a ConfigObject,
  options: ResolveOptions,
  env: Option<&'a dyn EnvProvider>,
  visit_stack: VisitStack,
  budget: ExpansionBudget,
  visit_ids: BTreeMap<Visit, u32>,
  id_paths: Vec<ConfigPath>,
  memo: BTreeMap<ConfigPath, Remembered>,
  /// The concatenations that a path has led through, by their visit.
  whole_values: BTreeMap<u32, (ConfigValue, WholeValue)>,
  /// The nested fields without a value that the object around them has lost. Only filled with an environment.
  gone: BTreeSet<ConfigPath>,
  /// Whether the first reader of a path that shares its omissions found the field gone.
  settled: BTreeMap<ConfigPath, bool>,
  /// Whether the value being read shares its omissions.
  omissions: OmissionMemory,
  /// How many omissions were found that are not shared.
  private_omissions: u64,
  /// Grows whenever a variable may have become visible.
  exposures: u64,
  active_layers: Vec<ActiveLayer>,
  /// The lookups that are under way, the outermost first.
  walks: Vec<PathWalk>,
  /// The layers of the outermost lookup from which it looked back. What it found above one of them holds only there.
  walk_cut: CycleCut,
  /// The objects around the entry that is being evaluated, the outermost first.
  entered: Vec<EnteredObject>,
  /// The layers that the innermost list or object is the value of.
  carriers: ObjectCarriers,
  /// The layers of the current reading of the document.
  scope: StackScope,
  /// The chain of references that led to the value being read.
  chain: ReferenceChain,
  /// The visits that began before the last reference of that chain.
  reference_visits: ReferenceVisits,
  /// The fields that an optional reference read as omitted while they were being evaluated. A field above one of
  /// them which is omitted for this reason is evaluated again later.
  cycle_cut: CycleCut,
  /// How many links were read as missing because they were being followed already.
  cut_links: u64,
  /// Whether a required reference to an object that is being resolved has failed ([`BackReference::Fails`]).
  has_failed: bool,
}

impl Resolver<'_> {
  fn resolve_entries(
    &mut self,
    obj: &ConfigObject,
    prefix: &mut Vec<String>,
    use_memo: bool,
  ) -> Result<ConfigObject, ConfigError> {
    let entries = obj.entries().iter();
    if self.env.is_none() {
      return self.resolve_in_order(obj, entries, prefix, use_memo);
    }
    let mut ordered: Vec<_> = entries.collect();
    let mask = FieldOrder::mask(ordered.len());
    ordered.sort_by_cached_key(|(key, value)| {
      let hash = key.encode_utf16().fold(0, FieldOrder::extend);
      (FieldOrder::rank(hash, mask), value.first_position())
    });
    self.resolve_in_order(obj, ordered, prefix, use_memo)
  }

  fn resolve_in_order<'v>(
    &mut self,
    obj: &ConfigObject,
    entries: impl IntoIterator<Item = (&'v String, &'v ConfigValue)>,
    prefix: &mut Vec<String>,
    use_memo: bool,
  ) -> Result<ConfigObject, ConfigError> {
    let mut out = BTreeMap::new();
    let mut omitted = Vec::new();
    for (key, value) in entries {
      prefix.push(key.clone());
      let path = ConfigPath::from_segments(prefix.clone())?;
      let slot = match self.recall(&path) {
        | Some(cached)
          if !self.is_evaluated_inside(&path)
            && self
              .visibility(path.segments(), self.chain.start())
              .reuses_entry(use_memo, cached.is_made_of(value)) =>
        {
          cached.slot
        },
        | _ => self.resolve_entry_value(&path, value, prefix, use_memo)?,
      };
      prefix.pop();
      if let ResolvedSlot::Value(resolved) = slot {
        out.insert(key.clone(), resolved);
      } else if use_memo && self.env.is_some() && self.memo.contains_key(&path) {
        omitted.push(path);
      }
    }
    self.lose(omitted);
    Ok(obj.with_entries(out))
  }

  fn resolve_entry_value(
    &mut self,
    path: &ConfigPath,
    value: &ConfigValue,
    prefix: &mut Vec<String>,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    match value {
      | ConfigValue::Object(child) => {
        let resolved_child = self.resolve_entries(child, prefix, use_memo)?;
        Ok(ResolvedSlot::Value(ConfigValue::Object(resolved_child)))
      },
      | _ => self.resolve_field(path, value, use_memo),
    }
  }

  fn resolve_field(
    &mut self,
    path: &ConfigPath,
    value: &ConfigValue,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    if value.is_resolved() {
      return Ok(ResolvedSlot::Value(value.clone()));
    }
    let node_id = self.intern(path, None);
    if let Some(place) = self.place_of(node_id) {
      // A copy inside the field that has an entry with the same path. It is written there, and ends.
      if !self.reference_visits.closes_cycle(place) {
        return self.eval_entry(path, value, false, false);
      }
      // Re-entering the field while resolving its parent reads the field's own lower layers.
      if let Some(place) = self.visibility(path.segments(), self.chain.reentry_start()).looks_back_from() {
        let below = self.layers_below(place, &mut Vec::new())?;
        return match self.eval_delayed_merge(path, &below, value.origin())? {
          | ResolvedSlot::Omitted => Err(ConfigError::Cycle { chain: self.build_cycle_chain(node_id) }),
          | slot => Ok(slot),
        };
      }
    }
    self.push_node(node_id)?;
    let private_before = self.private_omissions;
    let result = self.eval_entry(path, value, use_memo, false);
    let is_final = self.pop_node(node_id);
    let slot = result?;
    if use_memo {
      self.remember(path, &slot, value, is_final, private_before);
    }
    Ok(slot)
  }

  /// Evaluates the value at `path`. When an object around it is the value of other fields as well, `a = ${b}`, the
  /// entry of `b` is also an entry of `a`, and a reference to that entry of `a` reads the layers below it.
  /// `is_looked_up` tells a value that a lookup found from one that stands in the layer that is being evaluated.
  fn eval_entry(
    &mut self,
    path: &ConfigPath,
    value: &ConfigValue,
    use_memo: bool,
    is_looked_up: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    let depth = self.active_layers.len();
    let result = match self.push_entry_layers(path, is_looked_up) {
      | Ok(()) if self.active_layers.len() > depth => self.eval_carried_entry(path, value, use_memo),
      | Ok(()) => self.eval_value(path, value, use_memo),
      | Err(err) => Err(err),
    };
    self.active_layers.truncate(depth);
    result
  }

  /// Evaluates an entry below the layers of the fields that it is the value of, as if they referred to it.
  fn eval_carried_entry(
    &mut self,
    path: &ConfigPath,
    value: &ConfigValue,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    let place = self.visibility(path.segments(), self.chain.start()).looks_back_from();
    let visit = self.intern(path, self.layers_left(place));
    let chain = self.chain.follow(self.active_layers.len());
    if place.is_none() || self.visit_stack.contains(visit) {
      return self.in_chain(chain, |resolver| resolver.eval_value(path, value, use_memo));
    }
    self.push_node(visit)?;
    let result = self.in_chain(chain, |resolver| resolver.eval_value(path, value, use_memo));
    self.pop_node(visit);
    result
  }

  /// Adds a layer for the entry at `path` of every field that the innermost object around it is the value of.
  fn push_entry_layers(&mut self, path: &ConfigPath, is_looked_up: bool) -> Result<(), ConfigError> {
    let is_around =
      |object: &&EnteredObject| path.len() > object.path.len() && path.segments().starts_with(&object.path);
    let Some(object) = self.entered.iter().rev().find(is_around).cloned() else {
      return Ok(());
    };
    let depth = self.active_layers.len();
    for place in 0..depth {
      let layer = &self.active_layers[place];
      let is_innermost = self.active_layers[place + 1..depth].iter().all(|inner| inner.field != layer.field);
      let has_below = is_looked_up && layer.field == object.path;
      if !object.carriers.carries_entry(place, layer.looks_back, is_innermost, has_below) {
        continue;
      }
      let field = [&layer.field, &path.segments()[object.path.len()..]].concat();
      let below = self.entry_below(place, &field);
      if !below.is_empty() {
        self.reserve_layer()?;
        self.active_layers.push(ActiveLayer::of_entry(field, below, self.scope));
      }
    }
    Ok(())
  }

  fn eval_value(
    &mut self,
    current_path: &ConfigPath,
    value: &ConfigValue,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    self.consume_budget(0, 1)?;
    match value {
      | ConfigValue::Null(_)
      | ConfigValue::Bool(_, _)
      | ConfigValue::Int(_, _)
      | ConfigValue::BigInt(_, _)
      | ConfigValue::Double(_, _)
      | ConfigValue::String(_, _) => Ok(ResolvedSlot::Value(value.clone())),
      | ConfigValue::List(items, origin) => {
        let carriers = self.carriers.enter(self.active_layers.len());
        let around = replace(&mut self.carriers, carriers);
        let list = self.with_omissions(self.omissions.enter_container(), |resolver| {
          resolver.in_chain(resolver.chain.enter_list(), |resolver| resolver.eval_list(current_path, items, origin))
        });
        self.carriers = around;
        list
      },
      | ConfigValue::Object(obj) => self.eval_object(current_path, obj, use_memo),
      | ConfigValue::Unresolved(unresolved) => self.eval_unresolved(current_path, unresolved),
    }
  }

  fn eval_object(
    &mut self,
    current_path: &ConfigPath,
    obj: &ConfigObject,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut prefix = current_path.segments().to_vec();
    let depth = self.active_layers.len();
    let carriers = self.carriers.enter(depth);
    let around = replace(&mut self.carriers, carriers);
    self.entered.push(EnteredObject { path: prefix.clone(), carriers });
    let resolved = self.with_omissions(self.omissions.enter_container(), |resolver| {
      resolver
        .in_chain(resolver.chain.enter_object(depth), |resolver| resolver.resolve_entries(obj, &mut prefix, use_memo))
    });
    self.entered.pop();
    self.carriers = around;
    resolved.map(|entries| ResolvedSlot::Value(ConfigValue::Object(entries)))
  }

  /// Runs `read` at `chain`, and goes back to the current one after it.
  fn in_chain<T>(&mut self, chain: ReferenceChain, read: impl FnOnce(&mut Self) -> T) -> T {
    let outer = self.chain;
    self.chain = chain;
    let result = read(self);
    self.chain = outer;
    result
  }

  fn eval_list(
    &mut self,
    current_path: &ConfigPath,
    items: &[ConfigValue],
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
      if let ResolvedSlot::Value(v) = self.eval_value(current_path, item, false)? {
        out.push(v);
      }
    }
    Ok(ResolvedSlot::Value(ConfigValue::List(out, origin.clone())))
  }

  fn eval_unresolved(
    &mut self,
    current_path: &ConfigPath,
    unresolved: &Unresolved,
  ) -> Result<ResolvedSlot, ConfigError> {
    match unresolved {
      | Unresolved::Substitution { path, include_keys, optional, list_suffix, origin } => {
        self.eval_substitution(Reference {
          path,
          include_keys: *include_keys,
          from_root: None,
          optional: *optional,
          list_suffix: *list_suffix,
          origin,
        })
      },
      | Unresolved::Concatenation(parts, origin) => self.eval_concat(current_path, parts, origin),
      | Unresolved::DelayedMerge(layers, origin) => self.eval_delayed_merge(current_path, layers, origin),
      | Unresolved::Copied { field, value, reading } => self.eval_copied(field, value, *reading),
    }
  }

  /// Evaluates a value that was copied from `field` in that field.
  fn eval_copied(
    &mut self,
    field: &ConfigPath,
    value: &ConfigValue,
    reading: CopiedReading,
  ) -> Result<ResolvedSlot, ConfigError> {
    let node_id = self.intern(field, None);
    let is_entered = !self.visit_stack.contains(node_id);
    if is_entered {
      self.push_node(node_id)?;
    }
    let depth = self.active_layers.len();
    let result = self.in_chain(self.chain.follow(depth), |resolver| {
      resolver.in_scope(StackScope::copied(depth), |resolver| {
        resolver.eval_delayed_merge(field, value.merge_layers(), value.origin())
      })
    });
    if is_entered {
      self.pop_node(node_id);
    } else if matches!(result, Ok(ResolvedSlot::Omitted)) && self.ends_copy_of(node_id) == CopiedEntry::ClosesCycle {
      self.cut(node_id);
      return Err(ConfigError::Cycle { chain: self.build_cycle_chain(node_id) });
    }
    let slot = match result {
      | Err(ConfigError::Cycle { chain }) if reading.ends_cycle(is_entered, self.is_omitted_in(&chain)) => {
        return Ok(ResolvedSlot::Omitted);
      },
      | result => result?,
    };
    self.finish_copy(
      slot,
      reading,
      Reference {
        path: field,
        include_keys: 0,
        from_root: None,
        optional: !reading.needs_value(is_entered),
        list_suffix: false,
        origin: value.origin(),
      },
    )
  }

  /// The end of the entry `node_id`, which is being evaluated and has no value in the current layer.
  fn ends_copy_of(&self, node_id: u32) -> CopiedEntry {
    let closes_cycle = self.place_of(node_id).is_some_and(|place| self.reference_visits.closes_cycle(place));
    let field = self.id_paths[node_id as usize].segments();
    let (is_own_layer, has_below) =
      self.active_layers.last().map_or((true, false), |layer| (layer.field == field, !layer.below.is_empty()));
    CopiedEntry::decide(closes_cycle, is_own_layer, has_below)
  }

  fn eval_substitution(&mut self, reference: Reference<'_>) -> Result<ResolvedSlot, ConfigError> {
    let (target_path, optional) = (reference.target(), reference.optional);
    let visibility = self.visibility(target_path.segments(), self.chain.start());
    let place = visibility.looks_back_from();
    // An object around a field that is being evaluated holds what stands below the current layer of that field.
    let narrowed = place.or(visibility.active_layer_inside());
    let is_final = narrowed.is_none();
    let field_id = self.intern(target_path, None);
    // A field that is evaluated once more, in another field that has it as well, does not read a final value that it
    // is part of (`HOCON.md:684-694`).
    if is_final && !self.reads_removed_child(target_path) && !self.is_evaluated_inside(target_path) {
      if let Some(cached) = self.recall(target_path) {
        return self.finish_substitution(cached.slot, reference);
      }
    }
    let around = self.visit_around(target_path.segments());
    if let Some(slot) = self.end_back_reference(
      BackReference::to_whole_value(optional, around.is_some(), !is_final),
      reference,
      around,
    )? {
      return self.finish_substitution(slot, reference);
    }
    let raw_target = match self.lookup(reference, &mut Vec::new())? {
      | Lookup::Tree(value) => Some(value),
      | Lookup::Environment(value) => return self.finish_substitution(ResolvedSlot::Value(value), reference),
      | Lookup::Missing => None,
      | end @ (Lookup::ClosesCycle | Lookup::LeadsBack(_)) => {
        let around = if let Lookup::LeadsBack(place) = end { Some(place) } else { None };
        let end = BackReference::behind(optional, false);
        let slot = self.end_back_reference(end, reference, around)?.unwrap_or(ResolvedSlot::Omitted);
        return self.finish_substitution(slot, reference);
      },
      | Lookup::NotAtInclude => {
        let path = reference.path_from_root()?;
        return self.eval_substitution(Reference { from_root: Some(&path), ..reference });
      },
      | Lookup::Unresolvable => return self.unresolved_or_err(reference),
    };
    // The field that is being evaluated is entered once more below its current layer. Each time fewer layers are left.
    let is_entered_again = place.is_some_and(|place| self.active_layers[place].field == target_path.segments())
      && self.visit_stack.contains(field_id);
    let target_id = if is_entered_again { field_id } else { self.intern(target_path, self.layers_left(narrowed)) };
    let Some(raw_target) = raw_target else {
      return self.finish_missing(target_id, is_entered_again, reference);
    };
    let visits = self.visit_stack.len();
    if !is_entered_again {
      match self.visit_stack.push(target_id) {
        | Ok(()) => {},
        | Err(VisitError::Cycle) => {
          if optional {
            self.cut(target_id);
            return self.finish_substitution(ResolvedSlot::Omitted, reference);
          }
          return Err(ConfigError::Cycle { chain: self.build_cycle_chain(target_id) });
        },
        | Err(VisitError::DepthExceeded) => {
          return Err(ConfigError::ExpansionExceeded { limit: self.visit_stack.capacity() as u64 });
        },
      }
    }
    let chain = self.chain.follow(self.active_layers.len());
    let private_before = self.private_omissions;
    let reference_visits = replace(&mut self.reference_visits, ReferenceVisits::follow(visits));
    let result = self.with_omissions(self.omissions.follow(), |resolver| {
      resolver.in_chain(chain, |resolver| {
        if is_final {
          resolver.eval_entry(target_path, &raw_target, true, true)
        } else {
          resolver.eval_value(target_path, &raw_target, false)
        }
      })
    });
    self.reference_visits = reference_visits;
    if is_entered_again {
      return match result? {
        | ResolvedSlot::Omitted => self.finish_missing(target_id, true, reference),
        | slot => self.finish_substitution(slot, reference),
      };
    }
    let is_settled = self.pop_node(target_id);
    match result {
      | Ok(slot) => {
        if is_final {
          self.remember(target_path, &slot, &raw_target, is_settled, private_before);
        }
        self.finish_substitution(slot, reference)
      },
      | Err(ConfigError::Cycle { chain }) if optional && self.is_omitted_in(&chain) => {
        self.finish_substitution(ResolvedSlot::Omitted, reference)
      },
      | Err(err) => Err(err),
    }
  }

  /// Whether the field at `path`, or one inside it, is being evaluated.
  fn is_evaluated_inside(&self, path: &ConfigPath) -> bool {
    let visits = self.visit_stack.as_slice().iter();
    visits.filter_map(|&id| self.id_paths.get(id as usize)).any(|visit| visit.segments().starts_with(path.segments()))
  }

  /// The place on the visit stack of the first field that is inside the object at `path`, when a reference to that
  /// object reads its final value.
  fn visit_around(&self, path: &[String]) -> Option<usize> {
    let visibility = self.visibility(path, self.chain.start());
    if visibility.looks_back_from().or(visibility.active_layer_inside()).is_some() {
      return None;
    }
    self.visit_stack.as_slice().iter().position(|&id| {
      let visit = self.id_paths[id as usize].segments();
      visit.len() > path.len() && visit.starts_with(path)
    })
  }

  /// In `a = ${b} {m = 1}`, the visit of `b.l` evaluates `a.l` as well. The two names identify the same entry
  /// only when the lookup reads the final value of both fields.
  fn visit_of_referenced_entry(&self, target: &[String]) -> Option<usize> {
    let object = &self.entered.last()?.path;
    let visits = self.visit_stack.as_slice();
    let path = |id: u32| self.id_paths[id as usize].segments();
    let operand = visits.iter().rposition(|&id| path(id) == object)?;
    let rest = visits[..operand].iter().rev().find_map(|&id| target.strip_prefix(path(id)))?;
    let entry = [object.as_slice(), rest].concat();
    if !self.visibility(target, self.chain.start()).reads_final_value()
      || !self.visibility(&entry, self.chain.start()).reads_final_value()
    {
      return None;
    }
    visits.iter().rposition(|&id| path(id) == entry)
  }

  /// Ends `reference` as `end` says. `around` is the place of the visit inside its target that it leads back to, if
  /// there is one. Returns nothing when the reference reads its target.
  fn end_back_reference(
    &mut self,
    end: BackReference,
    reference: Reference<'_>,
    around: Option<usize>,
  ) -> Result<Option<ResolvedSlot>, ConfigError> {
    match end {
      | BackReference::Reads => return Ok(None),
      | BackReference::Missing => {
        if let Some(place) = around {
          self.cycle_cut.cut(place);
        }
        return Ok(Some(ResolvedSlot::Omitted));
      },
      | BackReference::HandsOn | BackReference::Fails => {},
    }
    let target = self.intern(reference.target(), None);
    let place = around
      .or_else(|| self.place_of(target))
      .or_else(|| self.visit_of_referenced_entry(reference.target().segments()));
    let Some(place) = place else {
      return Err(unresolved_error(reference));
    };
    self.has_failed = BackReference::stays_failed(self.options.allow_unresolved(), self.visit_stack.contains(target));
    let start = self.visit_stack.as_slice()[place];
    let mut chain = self.build_cycle_chain(start);
    if start != target {
      chain.insert(chain.len() - 1, reference.target().render());
    }
    Err(ConfigError::Cycle { chain })
  }

  fn visibility(&self, path: &[String], chain_start: usize) -> LookupVisibility {
    let mut visibility = LookupVisibility::new(chain_start);
    for (place, layer) in self.active_layers.iter().enumerate() {
      if self.walks.iter().any(|walk| walk.has_left(place)) {
        continue;
      }
      visibility.observe(place, path.starts_with(&layer.field), layer.field.starts_with(path), layer.looks_back);
    }
    visibility
  }

  fn layers_left(&self, place: Option<usize>) -> Option<LayersLeft> {
    place.map(|place| &self.active_layers[place]).map(|layer| (layer.field.len(), layer.below.len()))
  }

  /// A reference whose target has no value. When the target is being evaluated, the reference closes a cycle that
  /// looking back did not break (`HOCON.md:849-853`).
  fn finish_missing(
    &mut self,
    target_id: u32,
    closes_cycle: bool,
    reference: Reference<'_>,
  ) -> Result<ResolvedSlot, ConfigError> {
    if closes_cycle {
      let is_apart = self.leads_back_to_apart(reference.target());
      match CycleEnd::decide(reference.optional, self.options.allow_unresolved(), is_apart) {
        | CycleEnd::Fails => return Err(ConfigError::Cycle { chain: self.build_cycle_chain(target_id) }),
        | CycleEnd::Omitted => {
          self.cut(target_id);
          if reference.optional {
            return self.finish_substitution(ResolvedSlot::Omitted, reference);
          }
          return Ok(ResolvedSlot::Omitted);
        },
        | CycleEnd::StaysWritten => self.cut(target_id),
      }
    }
    // The lookup already tried the environment with the active layer in scope.
    self.finish_copy(ResolvedSlot::Omitted, CopiedReading::of_reference(reference.optional), reference)
  }

  /// Whether a reference to `path` reads the layers below a value that stands apart from its merge stack.
  fn leads_back_to_apart(&self, path: &ConfigPath) -> bool {
    let place = self.visibility(path.segments(), self.chain.start()).looks_back_from();
    let around = place.and_then(|place| self.active_layers[..place].last());
    around.is_some_and(|layer| layer.is_apart && layer.field == path.segments())
  }

  fn finish_substitution(&mut self, slot: ResolvedSlot, reference: Reference<'_>) -> Result<ResolvedSlot, ConfigError> {
    // A replacing object exposes an omitted child only after the original reference has passed the cycle checks.
    let reading = CopiedReading::of_reference(reference.optional);
    if matches!(slot, ResolvedSlot::Omitted) && self.is_in_replacing_object(reference.target().segments()) {
      if let Some(variable) = self.read_env(reference, None)? {
        return self.finish_copy(ResolvedSlot::Value(variable), reading, reference);
      }
    }
    self.finish_copy(slot, reading, reference)
  }

  /// Hands on the value of the field that `reference` names. A copy that is left behind remembers its `reading`.
  fn finish_copy(
    &mut self,
    slot: ResolvedSlot,
    reading: CopiedReading,
    reference: Reference<'_>,
  ) -> Result<ResolvedSlot, ConfigError> {
    match slot {
      | ResolvedSlot::Omitted => match ResolveVerdict::decide(reference.optional, false, false, false) {
        | ResolveVerdict::OmitOptional => Ok(ResolvedSlot::Omitted),
        | _ => self.unresolved_or_err(reference),
      },
      | ResolvedSlot::Value(v) => {
        self.consume_budget(v.estimated_bytes(), 0)?;
        // A partial resolve leaves layers behind that are evaluated later.
        if self.options.allow_unresolved() {
          let copy = v.copied_from(&mut reference.target().segments().to_vec())?;
          return Ok(ResolvedSlot::Value(copy.read_by(reading)));
        }
        Ok(ResolvedSlot::Value(v))
      },
    }
  }

  fn unresolved_or_err(&self, reference: Reference<'_>) -> Result<ResolvedSlot, ConfigError> {
    if self.options.allow_unresolved() {
      Ok(ResolvedSlot::Value(ConfigValue::Unresolved(Unresolved::Substitution {
        path: reference.path.clone(),
        include_keys: reference.include_keys,
        optional: reference.optional,
        list_suffix: reference.list_suffix,
        origin: reference.origin.clone(),
      })))
    } else {
      Err(unresolved_error(reference))
    }
  }

  /// Runs `read` in `scope`, and goes back to the current one after it.
  fn in_scope<T>(&mut self, scope: StackScope, read: impl FnOnce(&mut Self) -> T) -> T {
    let around = replace(&mut self.scope, scope);
    let result = read(self);
    self.scope = around;
    result
  }

  /// Fails when one more merge layer would be deeper than the limit.
  fn reserve_layer(&self) -> Result<(), ConfigError> {
    let limit = self.options.max_depth();
    if self.active_layers.len() < limit {
      Ok(())
    } else {
      Err(ConfigError::ExpansionExceeded { limit: limit as u64 })
    }
  }

  /// Runs `read` while the layer at `index` of the merge stack of `field` is the current one.
  fn in_layer<T>(
    &mut self,
    field: &[String],
    layers: &[ConfigValue],
    index: usize,
    read: impl FnOnce(&mut Self) -> Result<T, ConfigError>,
  ) -> Result<T, ConfigError> {
    self.reserve_layer()?;
    self.active_layers.push(ActiveLayer::of_stack(field, layers, index, self.scope));
    let result = read(self);
    self.active_layers.pop();
    result
  }

  fn eval_concat(
    &mut self,
    current_path: &ConfigPath,
    parts: &[ConcatPart],
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut slots = Vec::with_capacity(parts.len());
    for part in parts {
      slots.push((part, self.eval_value(current_path, part.value(), false)?));
    }
    if slots.iter().any(|(_, slot)| matches!(slot, ResolvedSlot::Value(v) if !v.is_resolved()))
      && join_of(&slots, current_path) == OperandJoin::Later
    {
      let kept = slots.into_iter().map(|(part, slot)| match slot {
        | ResolvedSlot::Value(value) => part.evaluated(value),
        | ResolvedSlot::Omitted => part.clone(),
      });
      return Ok(ResolvedSlot::Value(ConfigValue::Unresolved(Unresolved::Concatenation(
        kept.collect(),
        origin.clone(),
      ))));
    }
    let mut acc: Option<ConfigValue> = None;
    let mut gap = String::new();
    for (part, slot) in slots {
      gap.push_str(part.gap());
      let ResolvedSlot::Value(next) = slot else {
        continue;
      };
      acc = Some(match acc {
        | Some(left) => self.concat_resolved(current_path, left, &gap, next)?,
        | None => self.join_gap(&gap, next, true)?,
      });
      gap.clear();
    }
    match acc {
      | Some(value) => self.join_gap(&gap, value, false).map(ResolvedSlot::Value),
      | None if gap.is_empty() => Ok(ResolvedSlot::Omitted),
      | None => Ok(ResolvedSlot::Value(ConfigValue::String(gap, origin.clone()))),
    }
  }

  /// Joins the whitespace next to an omitted substitution, which stands for an empty string beside
  /// a simple value and for an empty list or object beside a list or object.
  fn join_gap(&mut self, gap: &str, value: ConfigValue, leading: bool) -> Result<ConfigValue, ConfigError> {
    if gap.is_empty() || matches!(value, ConfigValue::List(..) | ConfigValue::Object(_)) {
      return Ok(value);
    }
    let text = value_to_concat_string(&value);
    let joined = if leading { [gap, &text].concat() } else { [&text, gap].concat() };
    self.consume_budget(joined.len() as u64, 0)?;
    Ok(ConfigValue::String(joined, value.origin().clone()))
  }

  fn concat_resolved(
    &mut self,
    current_path: &ConfigPath,
    left: ConfigValue,
    gap: &str,
    right: ConfigValue,
  ) -> Result<ConfigValue, ConfigError> {
    let left_kind = left.concat_kind_with(&right);
    let right_kind = right.concat_kind_with(&left);
    match (ConcatDecision::decide(left_kind, right_kind), left, right) {
      | (ConcatDecision::JoinStrings, l, r) => {
        let origin = l.origin().clone();
        let mut text = value_to_concat_string(&l);
        text.push_str(gap);
        text.push_str(&value_to_concat_string(&r));
        self.consume_budget(text.len() as u64, 0)?;
        Ok(ConfigValue::String(text, origin))
      },
      | (ConcatDecision::AppendLists, ConfigValue::List(mut a, origin), ConfigValue::List(b, _)) => {
        a.extend(b);
        Ok(ConfigValue::List(a, origin))
      },
      | (ConcatDecision::AppendLists, ConfigValue::List(mut a, origin), ConfigValue::Object(b)) => {
        a.extend(indexed_values(b.entries().iter().map(|(k, v)| (k.as_str(), v.clone()))));
        Ok(ConfigValue::List(a, origin))
      },
      | (ConcatDecision::AppendLists, ConfigValue::Object(a), ConfigValue::List(b, _)) => {
        let mut items = indexed_values(a.entries().iter().map(|(k, v)| (k.as_str(), v.clone())));
        items.extend(b);
        Ok(ConfigValue::List(items, a.origin().clone()))
      },
      | (ConcatDecision::MergeObjects, ConfigValue::Object(a), ConfigValue::Object(b)) => {
        Ok(ConfigValue::Object(b.with_fallback(&a)))
      },
      | _ => Err(ConfigError::WrongType {
        path: current_path.render(),
        expected: concat_kind_label(left_kind),
        actual: concat_kind_label(right_kind),
      }),
    }
  }

  fn eval_delayed_merge(
    &mut self,
    current_path: &ConfigPath,
    layers: &[ConfigValue],
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut winner: Option<ConfigValue> = None;
    for (index, layer) in layers.iter().enumerate() {
      let visible = match (&winner, layer) {
        | (Some(ConfigValue::Object(above)), ConfigValue::Object(below)) => {
          Cow::Owned(ConfigValue::Object(below.without_hidden_by(above)))
        },
        | _ => Cow::Borrowed(layer),
      };
      let slot = match self.known_layer(current_path, layers, index) {
        | Some(known) => ResolvedSlot::Value(known),
        | None => self.with_omissions(self.omissions.enter_layer(), |resolver| {
          resolver.in_layer(current_path.segments(), layers, index, |resolver| {
            resolver.eval_value(current_path, &visible, false)
          })
        })?,
      };
      let ResolvedSlot::Value(value) = slot else {
        continue;
      };
      self.know_layer(current_path, layers, index, &value);
      if matches!(value, ConfigValue::Unresolved(_)) {
        let mut kept: Vec<ConfigValue> = winner.into_iter().collect();
        kept.push(value);
        kept.extend_from_slice(&layers[index + 1..]);
        return Ok(ResolvedSlot::Value(ConfigValue::Unresolved(Unresolved::DelayedMerge(kept, origin.clone()))));
      }
      let merged = match winner {
        | Some(top) => top.with_fallback(&value),
        | None => value,
      };
      if merged.value_kind() != ValueKind::Object {
        return Ok(ResolvedSlot::Value(merged));
      }
      winner = Some(merged);
    }
    Ok(winner.map_or(ResolvedSlot::Omitted, ResolvedSlot::Value))
  }

  fn intern(&mut self, path: &ConfigPath, layers_left: Option<LayersLeft>) -> u32 {
    let visit = Visit { path: path.clone(), layers_left };
    if let Some(&id) = self.visit_ids.get(&visit) {
      return id;
    }
    let id = u32::try_from(self.id_paths.len()).unwrap_or(u32::MAX);
    self.id_paths.push(path.clone());
    self.visit_ids.insert(visit, id);
    id
  }

  fn push_node(&mut self, node_id: u32) -> Result<(), ConfigError> {
    self.visit_stack.push(node_id).map_err(|err| match err {
      | VisitError::Cycle => ConfigError::Cycle { chain: self.build_cycle_chain(node_id) },
      | VisitError::DepthExceeded => ConfigError::ExpansionExceeded { limit: self.visit_stack.capacity() as u64 },
    })
  }

  fn cut(&mut self, node_id: u32) {
    if let Some(place) = self.place_of(node_id) {
      self.cycle_cut.cut(place);
    }
  }

  fn place_of(&self, node_id: u32) -> Option<usize> {
    self.visit_stack.as_slice().iter().position(|&id| id == node_id)
  }

  /// Ends the visit of a field. Returns whether an omission of it is final.
  fn pop_node(&mut self, node_id: u32) -> bool {
    let popped = self.visit_stack.pop();
    debug_assert_eq!(popped, Some(node_id));
    self.cycle_cut.end_visit(self.visit_stack.len())
  }

  fn build_cycle_chain(&self, repeated: u32) -> Vec<String> {
    let active = self.visit_stack.as_slice();
    let start = active.iter().position(|&id| id == repeated).unwrap_or(0);
    let mut chain: Vec<String> =
      active[start..].iter().filter_map(|&id| self.id_paths.get(id as usize).map(ConfigPath::render)).collect();
    if let Some(end_path) = self.id_paths.get(repeated as usize) {
      chain.push(end_path.render());
    }
    chain
  }

  /// Whether the cycle `chain` leaves out the optional reference that the caller stands for.
  fn is_omitted_in(&self, chain: &[String]) -> bool {
    !self.has_failed && self.caller_in_chain(chain)
  }

  fn caller_in_chain(&self, chain: &[String]) -> bool {
    let Some(&caller_id) = self.visit_stack.as_slice().last() else {
      return false;
    };
    let Some(caller_path) = self.id_paths.get(caller_id as usize) else {
      return false;
    };
    let rendered = caller_path.render();
    chain.iter().any(|item| item == &rendered)
  }

  fn consume_budget(&mut self, bytes: u64, steps: u64) -> Result<(), ConfigError> {
    self.budget.consume(bytes, steps).map_err(|err| match err {
      | ExpansionError::BytesExceeded | ExpansionError::Exhausted => {
        ConfigError::ExpansionExceeded { limit: self.budget.max_bytes() }
      },
      | ExpansionError::StepsExceeded => ConfigError::ExpansionExceeded { limit: self.budget.max_steps() },
    })
  }
}

fn unresolved_error(reference: Reference<'_>) -> ConfigError {
  let suffix = if reference.list_suffix { "[]" } else { "" };
  ConfigError::UnresolvedSubstitution {
    origin: reference.origin.clone(),
    path: [&reference.path.render(), suffix].concat(),
  }
}

/// Whether the operands of the field at `path`, some of which are not resolved, become one value now.
fn join_of(slots: &[(&ConcatPart, ResolvedSlot)], path: &ConfigPath) -> OperandJoin {
  let are_objects = slots.iter().all(|(_, slot)| matches!(slot, ResolvedSlot::Value(ConfigValue::Object(_))));
  let has_replaced = slots
    .iter()
    .any(|(_, slot)| matches!(slot, ResolvedSlot::Value(ConfigValue::Object(object)) if object.has_replaced_a_value()));
  let leads_back = slots.iter().any(|(_, slot)| matches!(slot, ResolvedSlot::Value(v) if v.leads_to(path.segments())));
  OperandJoin::decide(are_objects, has_replaced, leads_back)
}

fn value_to_concat_string(value: &ConfigValue) -> String {
  value.scalar_text().unwrap_or_default()
}

fn concat_kind_label(kind: ConcatKind) -> &'static str {
  match kind {
    | ConcatKind::Simple => "string",
    | ConcatKind::List => "list",
    | ConcatKind::Object | ConcatKind::IndexedObject => "object",
  }
}
